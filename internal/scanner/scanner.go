package scanner

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"mcap-time/internal/mcap"
)

const (
	// 层级类型常量
	LevelRoot  = "root"  // 合集根目录层（如 data_original）
	LevelBatch = "batch" // 任务分组层（如 293120_460675）
	LevelItem  = "item"  // 单条数据目录层

	// 单条数据扫描状态常量
	StatusOK           = "ok"             // 正常（单个 FIN.mcap 且含视频 topic）
	StatusMissingFin   = "missing_fin"    // 缺失 FIN.mcap
	StatusMultiFin     = "multi_fin"      // 存在多个 FIN.mcap（已累加并告警）
	StatusInvalidMcap  = "invalid_mcap"   // MCAP 文件损坏或缺少 Summary 索引
	StatusNoVideoTopic = "no_video_topic" // MCAP 有效但未找到视频 topic
)

// ScanOptions 定义扫描请求参数
type ScanOptions struct {
	Path    string // 目标根目录路径
	Workers int    // 解析工作协程数（<=1 时采用单线程顺序扫描）
}

// ItemResult 描述单条数据目录的扫描结果
type ItemResult struct {
	Name             string               `json:"name"`             // 目录名
	Path             string               `json:"path"`             // 目录完整路径
	Status           string               `json:"status"`           // 状态码
	ErrorMessage     string               `json:"errorMessage"`     // 异常或提示说明
	FinFiles         []string             `json:"finFiles"`         // 匹配到的 FIN.mcap 文件名列表
	FileSize         int64                `json:"fileSize"`         // FIN.mcap 总大小（字节）
	GlobalDurationNS uint64               `json:"globalDurationNs"` // 全局消息时长（纳秒）
	VideoTopics      []mcap.TopicDuration `json:"videoTopics"`      // 所有视频 topic 的精确时长
}

// GroupResult 描述任务分组层级的聚合结构
type GroupResult struct {
	Name     string       `json:"name"`     // 分组目录名
	Path     string       `json:"path"`     // 分组完整路径
	RootPath string       `json:"rootPath"` // 该分组所属扫描根目录
	Level    string       `json:"level"`    // 该分组所属扫描层级
	IsEmpty  bool         `json:"isEmpty"`  // 是否为空分组（无子数据目录）
	Items    []ItemResult `json:"items"`    // 该分组下的单条数据明细
}

// ScanResult 描述整次目录扫描的完整返回值
type ScanResult struct {
	RootPath        string        `json:"rootPath"`        // 规范化后的扫描根路径
	Level           string        `json:"level"`           // 自动识别的层级（root/batch/item）
	ElapsedMS       int64         `json:"elapsedMs"`       // 扫描总耗时（毫秒）
	Workers         int           `json:"workers"`         // 实际使用的扫描并发度
	AvailableTopics []string      `json:"availableTopics"` // 发现的全部视频 topic 列表
	DefaultTopic    string        `json:"defaultTopic"`    // 推荐默认主视频 topic
	Groups          []GroupResult `json:"groups"`          // 分组及明细列表
}

// scanTask 描述扁平化后的单条顺序扫描任务
type scanTask struct {
	groupIdx int // 所属分组索引
	itemIdx  int // 分组内条目索引
}

// IsFinMcap 判断文件名是否为目标 FIN.mcap 文件
func IsFinMcap(name string) bool {
	return name == "FIN.mcap" || strings.HasSuffix(name, ".FIN.mcap")
}

// Scan 扫描指定路径，自动识别层级并提取全部 *.FIN.mcap 的视频精确时长
func Scan(opts ScanOptions) (ScanResult, error) {
	startTime := time.Now()
	cleanPath := filepath.Clean(strings.TrimSpace(opts.Path))
	if cleanPath == "" || cleanPath == "." {
		return ScanResult{}, fmt.Errorf("请提供有效的目录路径")
	}

	info, err := os.Stat(cleanPath)
	if err != nil {
		return ScanResult{}, fmt.Errorf("访问路径失败: %w", err)
	}
	if !info.IsDir() {
		return ScanResult{}, fmt.Errorf("指定路径不是目录: %s", cleanPath)
	}

	workers := opts.Workers
	if workers <= 0 {
		workers = 1
	}

	level, groups, tasks, err := buildScanPlan(cleanPath, workers > 1)
	if err != nil {
		return ScanResult{}, err
	}
	for i := range groups {
		groups[i].RootPath = cleanPath
		groups[i].Level = level
	}

	if workers == 1 {
		// 默认顺序扫描：直接遍历结果槽位，不额外构建 task 列表。
		// 每个 Parser 只由当前 goroutine 使用，保持 SSD 顺序读取。
		parser := mcap.NewParser()
		for gi := range groups {
			for ii := range groups[gi].Items {
				item := groups[gi].Items[ii]
				groups[gi].Items[ii] = scanItemDir(parser, item.Name, item.Path)
			}
		}
	} else if len(tasks) > 0 {
		runWorkerPool(workers, tasks, groups)
	}

	// 汇总所有出现过的视频 topic 并挑选默认主视频 topic
	topicSet := make(map[string]struct{}, 16)
	for _, g := range groups {
		for _, item := range g.Items {
			for _, vt := range item.VideoTopics {
				topicSet[vt.Topic] = struct{}{}
			}
		}
	}
	topics := make([]string, 0, len(topicSet))
	for t := range topicSet {
		topics = append(topics, t)
	}
	sort.Strings(topics)

	return ScanResult{
		RootPath:        cleanPath,
		Level:           level,
		ElapsedMS:       time.Since(startTime).Milliseconds(),
		Workers:         workers,
		AvailableTopics: topics,
		DefaultTopic:    pickDefaultTopic(topics),
		Groups:          groups,
	}, nil
}

// runWorkerPool 启动固定数量协程并行处理扫描任务，每个协程独占一个 Parser
func runWorkerPool(workers int, tasks []scanTask, groups []GroupResult) {
	if workers > len(tasks) {
		workers = len(tasks)
	}
	if workers <= 0 {
		return
	}

	// 只保留少量待处理任务，避免再为整个任务列表分配一份大缓冲区。
	queueSize := workers * 2
	if queueSize > len(tasks) {
		queueSize = len(tasks)
	}
	taskCh := make(chan scanTask, queueSize)

	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			parser := mcap.NewParser()
			for task := range taskCh {
				item := groups[task.groupIdx].Items[task.itemIdx]
				groups[task.groupIdx].Items[task.itemIdx] = scanItemDir(parser, item.Name, item.Path)
			}
		}()
	}

	for _, task := range tasks {
		taskCh <- task
	}
	close(taskCh)
	wg.Wait()
}

// buildScanPlan 自动识别目录层级并构建按名称升序排列的顺序扫描计划
func buildScanPlan(rootPath string, includeTasks bool) (string, []GroupResult, []scanTask, error) {
	hasDirectFin, subDirs, err := inspectDir(rootPath)
	if err != nil {
		return "", nil, nil, err
	}

	// 情况 1：当前目录直接包含 *.FIN.mcap -> 单条数据层
	if hasDirectFin {
		name := filepath.Base(rootPath)
		groups := []GroupResult{
			{
				Name:  name,
				Path:  rootPath,
				Items: []ItemResult{{Name: name, Path: rootPath}},
			},
		}
		var tasks []scanTask
		if includeTasks {
			tasks = []scanTask{{groupIdx: 0, itemIdx: 0}}
		}
		return LevelItem, groups, tasks, nil
	}

	// 无子目录也无 FIN.mcap -> 按空任务层处理
	if len(subDirs) == 0 {
		groups := []GroupResult{
			{
				Name:    filepath.Base(rootPath),
				Path:    rootPath,
				IsEmpty: true,
				Items:   []ItemResult{},
			},
		}
		return LevelBatch, groups, nil, nil
	}

	// 检查直接子目录的结构以区分 batch 与 root 层级
	anyChildHasFin := false
	anyChildHasSubdir := false
	childSubDirs := make([][]string, len(subDirs))

	for i, childName := range subDirs {
		childPath := filepath.Join(rootPath, childName)
		childFin, grandChildren, err := inspectDir(childPath)
		if err != nil {
			continue
		}
		childSubDirs[i] = grandChildren
		if childFin {
			anyChildHasFin = true
		}
		if len(grandChildren) > 0 {
			anyChildHasSubdir = true
		}
	}

	// 情况 2：直接子目录包含 FIN.mcap 或全部都没有更深层子目录 -> 任务分组层
	if anyChildHasFin || !anyChildHasSubdir {
		items := make([]ItemResult, len(subDirs))
		var tasks []scanTask
		if includeTasks {
			tasks = make([]scanTask, 0, len(subDirs))
		}
		for i, childName := range subDirs {
			itemPath := filepath.Join(rootPath, childName)
			items[i] = ItemResult{Name: childName, Path: itemPath}
			if includeTasks {
				tasks = append(tasks, scanTask{groupIdx: 0, itemIdx: i})
			}
		}
		groups := []GroupResult{
			{
				Name:  filepath.Base(rootPath),
				Path:  rootPath,
				Items: items,
			},
		}
		return LevelBatch, groups, tasks, nil
	}

	// 情况 3：存在二级子目录 -> 合集根目录层（如 data_original）
	groups := make([]GroupResult, len(subDirs))
	var tasks []scanTask
	if includeTasks {
		taskCount := 0
		for _, children := range childSubDirs {
			taskCount += len(children)
		}
		tasks = make([]scanTask, 0, taskCount)
	}
	for gIdx, groupName := range subDirs {
		groupPath := filepath.Join(rootPath, groupName)
		grandChildren := childSubDirs[gIdx]
		if len(grandChildren) == 0 {
			groups[gIdx] = GroupResult{
				Name:    groupName,
				Path:    groupPath,
				IsEmpty: true,
				Items:   []ItemResult{},
			}
			continue
		}
		items := make([]ItemResult, len(grandChildren))
		for iIdx, itemName := range grandChildren {
			itemPath := filepath.Join(groupPath, itemName)
			items[iIdx] = ItemResult{Name: itemName, Path: itemPath}
			if includeTasks {
				tasks = append(tasks, scanTask{groupIdx: gIdx, itemIdx: iIdx})
			}
		}
		groups[gIdx] = GroupResult{
			Name:  groupName,
			Path:  groupPath,
			Items: items,
		}
	}
	return LevelRoot, groups, tasks, nil
}

// inspectDir 探测目录是否直接包含 FIN.mcap，并返回按名称升序排序的直接子目录名列表
func inspectDir(dirPath string) (bool, []string, error) {
	hasFin := false
	subDirs := make([]string, 0, 32)
	err := readDirBatches(dirPath, func(entry os.DirEntry) {
		name := entry.Name()
		if entry.IsDir() {
			subDirs = append(subDirs, name)
			return
		}
		if IsFinMcap(name) {
			hasFin = true
		}
	})
	if err != nil {
		return false, nil, fmt.Errorf("读取目录 %s 失败: %w", dirPath, err)
	}
	// ReadDir(n) 按文件系统返回顺序读取；显式排序以保持原有扫描顺序。
	sort.Strings(subDirs)
	return hasFin, subDirs, nil
}

// readDirBatches 分批读取目录项，避免 os.ReadDir 一次性分配完整的 DirEntry 切片。
// visit 只在当前批次内同步调用；调用方如需保留名称，应自行复制到结果集合。
func readDirBatches(dirPath string, visit func(os.DirEntry)) error {
	dir, err := os.Open(dirPath)
	if err != nil {
		return err
	}
	defer dir.Close()

	const batchSize = 256
	for {
		entries, readErr := dir.ReadDir(batchSize)
		for _, entry := range entries {
			visit(entry)
		}
		if readErr != nil {
			if readErr == io.EOF {
				return nil
			}
			return readErr
		}
	}
}

// scanItemDir 解析单条数据目录下的 *.FIN.mcap 文件
func scanItemDir(parser *mcap.Parser, dirName string, dirPath string) ItemResult {
	finFiles := make([]string, 0, 2)
	otherMcap := make([]string, 0, 2)
	fileCount := 0

	err := readDirBatches(dirPath, func(entry os.DirEntry) {
		if entry.IsDir() {
			return
		}
		fileCount++
		name := entry.Name()
		if IsFinMcap(name) {
			finFiles = append(finFiles, name)
		} else if strings.HasSuffix(name, ".mcap") {
			otherMcap = append(otherMcap, name)
		}
	})
	if err != nil {
		return ItemResult{
			Name:         dirName,
			Path:         dirPath,
			Status:       StatusInvalidMcap,
			ErrorMessage: fmt.Sprintf("读取目录失败: %v", err),
		}
	}
	sort.Strings(finFiles)
	sort.Strings(otherMcap)

	if len(finFiles) == 0 {
		msg := "未找到 *.FIN.mcap"
		if fileCount == 0 {
			msg = "空目录，未找到 *.FIN.mcap"
		} else if len(otherMcap) > 0 {
			msg = fmt.Sprintf("缺失 *.FIN.mcap（仅存在: %s）", strings.Join(otherMcap, ", "))
		}
		return ItemResult{
			Name:         dirName,
			Path:         dirPath,
			Status:       StatusMissingFin,
			ErrorMessage: msg,
		}
	}

	if len(finFiles) == 1 {
		fullPath := filepath.Join(dirPath, finFiles[0])
		parsed, err := parser.ParseVideoDurations(fullPath)
		if err != nil {
			return ItemResult{
				Name:         dirName,
				Path:         dirPath,
				Status:       StatusInvalidMcap,
				ErrorMessage: err.Error(),
				FinFiles:     finFiles,
			}
		}
		if len(parsed.VideoTopics) == 0 {
			return ItemResult{
				Name:             dirName,
				Path:             dirPath,
				Status:           StatusNoVideoTopic,
				ErrorMessage:     "MCAP 中未识别到视频 topic",
				FinFiles:         finFiles,
				FileSize:         parsed.FileSize,
				GlobalDurationNS: parsed.GlobalDurationNS,
			}
		}
		return ItemResult{
			Name:             dirName,
			Path:             dirPath,
			Status:           StatusOK,
			FinFiles:         finFiles,
			FileSize:         parsed.FileSize,
			GlobalDurationNS: parsed.GlobalDurationNS,
			VideoTopics:      parsed.VideoTopics,
		}
	}

	// 多个 FIN.mcap：顺序解析并按 topic 累加时长和帧数，同时标注 multi_fin 告警
	return scanMultipleFinFiles(parser, dirName, dirPath, finFiles)
}

// scanMultipleFinFiles 处理同一目录下存在多个 *.FIN.mcap 的情况
func scanMultipleFinFiles(parser *mcap.Parser, dirName string, dirPath string, finFiles []string) ItemResult {
	mergedTopics := make(map[string]mcap.TopicDuration, 8)
	var totalSize int64
	var totalGlobalNS uint64
	var failedMsgs []string
	parsedCount := 0

	for _, name := range finFiles {
		parsed, err := parser.ParseVideoDurations(filepath.Join(dirPath, name))
		if err != nil {
			failedMsgs = append(failedMsgs, fmt.Sprintf("%s: %v", name, err))
			continue
		}
		parsedCount++
		totalSize += parsed.FileSize
		totalGlobalNS += parsed.GlobalDurationNS

		for _, vt := range parsed.VideoTopics {
			cur, exists := mergedTopics[vt.Topic]
			if !exists {
				mergedTopics[vt.Topic] = vt
				continue
			}
			if cur.FirstFrameNS == 0 || (vt.FirstFrameNS > 0 && vt.FirstFrameNS < cur.FirstFrameNS) {
				cur.FirstFrameNS = vt.FirstFrameNS
			}
			if vt.EndFrameNS > cur.EndFrameNS {
				cur.EndFrameNS = vt.EndFrameNS
			}
			cur.DurationNS += vt.DurationNS
			cur.FrameCount += vt.FrameCount
			mergedTopics[vt.Topic] = cur
		}
	}

	if parsedCount == 0 {
		return ItemResult{
			Name:         dirName,
			Path:         dirPath,
			Status:       StatusInvalidMcap,
			ErrorMessage: fmt.Sprintf("全部 %d 个 FIN.mcap 解析失败（%s）", len(finFiles), strings.Join(failedMsgs, "; ")),
			FinFiles:     finFiles,
		}
	}

	topics := make([]mcap.TopicDuration, 0, len(mergedTopics))
	for _, vt := range mergedTopics {
		topics = append(topics, vt)
	}
	sort.Slice(topics, func(i, j int) bool {
		return topics[i].Topic < topics[j].Topic
	})

	msg := fmt.Sprintf("存在 %d 个 FIN.mcap 文件，已累加时长", len(finFiles))
	if len(failedMsgs) > 0 {
		msg = fmt.Sprintf("%s（部分失败: %s）", msg, strings.Join(failedMsgs, "; "))
	}

	return ItemResult{
		Name:             dirName,
		Path:             dirPath,
		Status:           StatusMultiFin,
		ErrorMessage:     msg,
		FinFiles:         finFiles,
		FileSize:         totalSize,
		GlobalDurationNS: totalGlobalNS,
		VideoTopics:      topics,
	}
}

// pickDefaultTopic 按优先级挑选默认主视频 topic
func pickDefaultTopic(topics []string) string {
	if len(topics) == 0 {
		return ""
	}
	for _, t := range topics {
		lt := strings.ToLower(t)
		if strings.Contains(lt, "/cam_head_f/") && strings.Contains(lt, "/video") {
			return t
		}
	}
	for _, t := range topics {
		if strings.Contains(strings.ToLower(t), "/video") {
			return t
		}
	}
	for _, t := range topics {
		if strings.Contains(strings.ToLower(t), "video") {
			return t
		}
	}
	return topics[0]
}
