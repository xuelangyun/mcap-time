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
	"mcap-time/internal/qcmeta"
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

// McapCacheLookup 描述单条数据查询已缓存 MCAP 解析结果的请求参数
type McapCacheLookup struct {
	EpisodeID      string // 单条数据文件夹名
	PrimaryFinFile string // 主 FIN.mcap 文件名
	FinFileSize    int64  // 主 FIN.mcap 文件大小（字节）
	FinMtimeNS     int64  // 主 FIN.mcap 修改时间（Unix 纳秒）
}

// McapCacheEntry 描述命中缓存时返回的 MCAP 解析结果
type McapCacheEntry struct {
	GlobalStartNS    uint64               // 全局起始纳秒时间戳
	GlobalEndNS      uint64               // 全局结束纳秒时间戳
	GlobalDurationNS uint64               // 全局时长（纳秒）
	TotalMessages    uint64               // 总消息数
	VideoTopics      []mcap.TopicDuration // 视频 topic 列表
}

// ScanProgress 描述单次目录扫描过程中的实时进度快照
type ScanProgress struct {
	Phase        string `json:"phase"`                  // discovering | scanning
	Total        int    `json:"total"`                  // 当前目标待扫描条目总数
	Scanned      int    `json:"scanned"`                // 当前目标已扫描条数
	CacheHits    int    `json:"cacheHits"`              // 当前目标命中缓存条数
	CurrentGroup string `json:"currentGroup,omitempty"` // 当前扫描的任务分组名
	CurrentItem  string `json:"currentItem,omitempty"`  // 当前扫描的单条目录名
}

// ScanOptions 定义扫描请求参数
type ScanOptions struct {
	Path         string                                        // 目标根目录路径
	Workers      int                                           // 解析工作协程数（<=1 时采用单线程顺序扫描）
	SourceBucket string                                        // 来源桶（data_original/fail_data/custom）
	CacheLookup  func(req McapCacheLookup) (McapCacheEntry, bool) // 可选 MCAP 解析结果缓存查询回调
	OnProgress   func(progress ScanProgress)                   // 可选实时进度回调（可能由工作协程并发调用）
}

// ItemResult 描述单条数据目录的扫描结果
type ItemResult struct {
	Name                string                `json:"name"`                          // 目录名
	Path                string                `json:"path"`                          // 目录完整路径
	Status              string                `json:"status"`                        // 状态码
	ErrorMessage        string                `json:"errorMessage"`                  // 异常或提示说明
	FinFiles            []string              `json:"finFiles"`                      // 匹配到的 FIN.mcap 文件名列表
	FileSize            int64                 `json:"fileSize"`                      // FIN.mcap 总大小（字节）
	FinMtimeNS          int64                 `json:"finMtimeNs,omitempty"`          // 主 FIN.mcap 修改时间（Unix 纳秒）
	GlobalStartNS       uint64                `json:"globalStartNs,omitempty"`       // MCAP 全局开始纳秒时间戳
	GlobalEndNS         uint64                `json:"globalEndNs,omitempty"`         // MCAP 全局结束纳秒时间戳
	GlobalDurationNS    uint64                `json:"globalDurationNs"`              // 全局消息时长（纳秒）
	TotalMessages       uint64                `json:"totalMessages,omitempty"`       // MCAP 总消息数
	VideoTopics         []mcap.TopicDuration  `json:"videoTopics"`                   // 所有视频 topic 的精确时长
	PrimaryTopic        string                `json:"primaryTopic,omitempty"`        // 本条数据选定的主视频 topic
	PrimaryDurationNS   uint64                `json:"primaryDurationNs,omitempty"`   // 主视频 topic 精确时长（纳秒）
	PrimaryFrameCount   uint64                `json:"primaryFrameCount,omitempty"`   // 主视频 topic 帧数
	CacheHit            bool                  `json:"cacheHit,omitempty"`            // 是否命中数据库缓存
	SourceBucket        string                `json:"sourceBucket,omitempty"`        // 来源桶（data_original/fail_data/custom）
	TaskDir             string                `json:"taskDir,omitempty"`             // 所属任务目录名
	TaskCode            string                `json:"taskCode,omitempty"`            // 提取的标准任务号
	SiteCode            string                `json:"siteCode,omitempty"`            // 提取的站点编号
	DirOperatorSuffix   string                `json:"dirOperatorSuffix,omitempty"`   // 任务目录名末尾人员编号
	OperateTime         string                `json:"operateTime,omitempty"`         // 操作时间（本地时间字符串）
	OperateUnixNS       int64                 `json:"operateUnixNs,omitempty"`       // 操作时间 Unix 纳秒
	OperateDate         string                `json:"operateDate,omitempty"`         // 操作日期（YYYY-MM-DD）
	OperateTimeSource   string                `json:"operateTimeSource,omitempty"`   // 操作时间来源
	OperatorCode        string                `json:"operatorCode,omitempty"`        // 归属采集人员编号
	OperatorSource      string                `json:"operatorSource,omitempty"`      // 归属来源
	MatchedScheduleRule string                `json:"matchedScheduleRule,omitempty"` // 命中的排班规则快照
	ScheduleUncovered   bool                  `json:"scheduleUncovered,omitempty"`   // 排班时段未覆盖标记
	ScheduleWarning     string                `json:"scheduleWarning,omitempty"`     // 排班时段未覆盖提示
	QCInfo              *qcmeta.EpisodeQCInfo `json:"qcInfo,omitempty"`              // 质检状态、元数据与上传回执
}

// GroupResult 描述任务分组层级的聚合结构
type GroupResult struct {
	Name         string       `json:"name"`                   // 分组目录名
	Path         string       `json:"path"`                   // 分组完整路径
	RootPath     string       `json:"rootPath"`               // 该分组所属扫描根目录
	Level        string       `json:"level"`                  // 该分组所属扫描层级
	SourceBucket string       `json:"sourceBucket,omitempty"` // 来源桶（data_original/fail_data/custom）
	IsEmpty      bool         `json:"isEmpty"`                // 是否为空分组（无子数据目录）
	Items        []ItemResult `json:"items"`                  // 该分组下的单条数据明细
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

	if hasIgnoredPathSegment(cleanPath) {
		return ScanResult{
			RootPath:  cleanPath,
			Level:     LevelBatch,
			ElapsedMS: time.Since(startTime).Milliseconds(),
			Workers:   workers,
			Groups:    []GroupResult{},
		}, nil
	}

	sourceBucket := strings.TrimSpace(opts.SourceBucket)
	if sourceBucket == "" {
		sourceBucket = inferBucketFromPath(cleanPath)
	}

	if opts.OnProgress != nil {
		opts.OnProgress(ScanProgress{Phase: "discovering"})
	}

	level, groups, tasks, preScanned, err := buildScanPlan(cleanPath, workers, workers > 1)
	if err != nil {
		return ScanResult{}, err
	}
	totalItems := 0
	for i := range groups {
		groups[i].RootPath = cleanPath
		groups[i].Level = level
		groups[i].SourceBucket = sourceBucket
		totalItems += len(groups[i].Items)
	}
	if opts.OnProgress != nil {
		opts.OnProgress(ScanProgress{
			Phase: "scanning",
			Total: totalItems,
		})
	}

	if workers == 1 {
		// 默认顺序扫描：直接遍历结果槽位，不额外构建 task 列表。
		// 每个 Parser 只由当前 goroutine 使用，保持 SSD 顺序读取。
		parser := mcap.NewParser()
		scanned := 0
		cacheHits := 0
		for gi := range groups {
			groupName := groups[gi].Name
			for ii := range groups[gi].Items {
				item := groups[gi].Items[ii]
				var pre *dirListing
				if gi < len(preScanned) && ii < len(preScanned[gi]) {
					pre = preScanned[gi][ii]
				}
				res := scanItemDir(parser, item.Name, item.Path, sourceBucket, opts.CacheLookup, pre)
				groups[gi].Items[ii] = res
				scanned++
				if res.CacheHit {
					cacheHits++
				}
				if opts.OnProgress != nil {
					opts.OnProgress(ScanProgress{
						Phase:        "scanning",
						Total:        totalItems,
						Scanned:      scanned,
						CacheHits:    cacheHits,
						CurrentGroup: groupName,
						CurrentItem:  item.Name,
					})
				}
			}
		}
	} else if len(tasks) > 0 {
		runWorkerPool(workers, tasks, groups, preScanned, sourceBucket, opts.CacheLookup, totalItems, opts.OnProgress)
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
func runWorkerPool(workers int, tasks []scanTask, groups []GroupResult, preScanned [][]*dirListing, sourceBucket string, cacheLookup func(McapCacheLookup) (McapCacheEntry, bool), totalItems int, onProgress func(ScanProgress)) {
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

	var progressMu sync.Mutex
	scanned := 0
	cacheHits := 0

	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			parser := mcap.NewParser()
			for task := range taskCh {
				item := groups[task.groupIdx].Items[task.itemIdx]
				var pre *dirListing
				if task.groupIdx < len(preScanned) && task.itemIdx < len(preScanned[task.groupIdx]) {
					pre = preScanned[task.groupIdx][task.itemIdx]
				}
				res := scanItemDir(parser, item.Name, item.Path, sourceBucket, cacheLookup, pre)
				groups[task.groupIdx].Items[task.itemIdx] = res
				if onProgress != nil {
					progressMu.Lock()
					scanned++
					if res.CacheHit {
						cacheHits++
					}
					snap := ScanProgress{
						Phase:        "scanning",
						Total:        totalItems,
						Scanned:      scanned,
						CacheHits:    cacheHits,
						CurrentGroup: groups[task.groupIdx].Name,
						CurrentItem:  item.Name,
					}
					progressMu.Unlock()
					onProgress(snap)
				}
			}
		}()
	}

	for _, task := range tasks {
		taskCh <- task
	}
	close(taskCh)
	wg.Wait()
}

// dirListing 缓存单次目录探测收集到的子目录、MCAP 文件列表与质检元数据存在性，避免后续扫描阶段重复遍历或盲查 Stat
type dirListing struct {
	finFiles  []string
	otherMcap []string
	fileCount int
	subDirs   []string
	finInfo   os.FileInfo
	qcFiles   qcmeta.DirFilePresence
}

func recordQCFilePresence(p *qcmeta.DirFilePresence, entry os.DirEntry) {
	switch entry.Name() {
	case qcmeta.PassMarkerFile:
		p.HasPassMarker = true
		if info, err := entry.Info(); err == nil {
			p.PassMarkerInfo = info
		}
	case qcmeta.FailMarkerFile:
		p.HasFailMarker = true
		if info, err := entry.Info(); err == nil {
			p.FailMarkerInfo = info
		}
	case qcmeta.MetaBeforeQCFile:
		p.HasMetaBeforeQC = true
	case qcmeta.MetadataYAMLFile:
		p.HasMetadataYAML = true
	case qcmeta.QCRecordFile:
		p.HasQCRecord = true
	case qcmeta.MetaJSONFile:
		p.HasMetaJSON = true
	case qcmeta.UploadReceiptFile:
		p.HasUploadReceipt = true
	}
}

// buildScanPlan 自动识别目录层级并构建按名称升序排列的顺序扫描计划
func buildScanPlan(rootPath string, workers int, includeTasks bool) (string, []GroupResult, []scanTask, [][]*dirListing, error) {
	rootRes, err := inspectDir(rootPath)
	if err != nil {
		return "", nil, nil, nil, err
	}

	// 情况 1：当前目录直接包含 *.FIN.mcap -> 单条数据层（直接复用探测结果，避免重复遍历）
	if len(rootRes.finFiles) > 0 {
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
		preScanned := [][]*dirListing{{rootRes}}
		return LevelItem, groups, tasks, preScanned, nil
	}

	subDirs := rootRes.subDirs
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
		return LevelBatch, groups, nil, nil, nil
	}

	// 检查直接子目录的结构以区分 batch 与 root 层级
	anyChildHasFin := false
	anyChildHasSubdir := false
	childResults := make([]*dirListing, len(subDirs))

	if workers > 1 && len(subDirs) > 1 {
		poolSize := workers
		if poolSize > len(subDirs) {
			poolSize = len(subDirs)
		}
		idxCh := make(chan int, len(subDirs))
		for i := range subDirs {
			idxCh <- i
		}
		close(idxCh)

		var wg sync.WaitGroup
		wg.Add(poolSize)
		for w := 0; w < poolSize; w++ {
			go func() {
				defer wg.Done()
				for i := range idxCh {
					res, err := inspectDir(filepath.Join(rootPath, subDirs[i]))
					if err == nil {
						childResults[i] = res
					}
				}
			}()
		}
		wg.Wait()
		for _, res := range childResults {
			if res == nil {
				continue
			}
			if len(res.finFiles) > 0 {
				anyChildHasFin = true
			}
			if len(res.subDirs) > 0 {
				anyChildHasSubdir = true
			}
		}
	} else {
		for i, childName := range subDirs {
			childPath := filepath.Join(rootPath, childName)
			res, err := inspectDir(childPath)
			if err != nil {
				continue
			}
			childResults[i] = res
			if len(res.finFiles) > 0 {
				anyChildHasFin = true
			}
			if len(res.subDirs) > 0 {
				anyChildHasSubdir = true
			}
		}
	}

	// 情况 2：直接子目录包含 FIN.mcap 或全部都没有更深层子目录 -> 任务分组层（复用已探测目录项，避免二次遍历）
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
		preScanned := [][]*dirListing{childResults}
		return LevelBatch, groups, tasks, preScanned, nil
	}

	// 情况 3：存在二级子目录 -> 合集根目录层（如 data_original）
	groups := make([]GroupResult, len(subDirs))
	var tasks []scanTask
	if includeTasks {
		taskCount := 0
		for _, res := range childResults {
			if res != nil {
				taskCount += len(res.subDirs)
			}
		}
		tasks = make([]scanTask, 0, taskCount)
	}
	for gIdx, groupName := range subDirs {
		groupPath := filepath.Join(rootPath, groupName)
		var grandChildren []string
		if childResults[gIdx] != nil {
			grandChildren = childResults[gIdx].subDirs
		}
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
	return LevelRoot, groups, tasks, nil, nil
}

// inspectDir 单次遍历目录，收集直接子目录、FIN.mcap 与其他 .mcap 列表（供层级识别与扫描阶段复用）
func inspectDir(dirPath string) (*dirListing, error) {
	res := &dirListing{
		subDirs: make([]string, 0, 16),
	}
	err := readDirBatches(dirPath, func(entry os.DirEntry) {
		name := entry.Name()
		if entry.IsDir() {
			if !isIgnoredDirName(name) {
				res.subDirs = append(res.subDirs, name)
			}
			return
		}
		res.fileCount++
		recordQCFilePresence(&res.qcFiles, entry)
		if IsFinMcap(name) {
			res.finFiles = append(res.finFiles, name)
			if len(res.finFiles) == 1 {
				if info, ierr := entry.Info(); ierr == nil {
					res.finInfo = info
				}
			} else {
				res.finInfo = nil
			}
		} else if strings.HasSuffix(name, ".mcap") {
			res.otherMcap = append(res.otherMcap, name)
		}
	})
	if err != nil {
		return nil, fmt.Errorf("读取目录 %s 失败: %w", dirPath, err)
	}
	// ReadDir(n) 按文件系统返回顺序读取；显式排序以保持原有扫描顺序。
	sort.Strings(res.subDirs)
	sort.Strings(res.finFiles)
	sort.Strings(res.otherMcap)
	return res, nil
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

// scanItemDir 解析单条数据目录下的 *.FIN.mcap 文件及质检元数据
func scanItemDir(parser *mcap.Parser, dirName string, dirPath string, sourceBucket string, cacheLookup func(McapCacheLookup) (McapCacheEntry, bool), pre *dirListing) ItemResult {
	var finFiles []string
	var otherMcap []string
	var fileCount int
	var finInfo os.FileInfo
	var qcFiles qcmeta.DirFilePresence
	var qcFilesPtr *qcmeta.DirFilePresence

	if pre != nil {
		finFiles = pre.finFiles
		otherMcap = pre.otherMcap
		fileCount = pre.fileCount
		finInfo = pre.finInfo
		qcFiles = pre.qcFiles
		qcFilesPtr = &qcFiles
	} else {
		finFiles = make([]string, 0, 2)
		otherMcap = make([]string, 0, 2)
		err := readDirBatches(dirPath, func(entry os.DirEntry) {
			if entry.IsDir() {
				return
			}
			fileCount++
			name := entry.Name()
			recordQCFilePresence(&qcFiles, entry)
			if IsFinMcap(name) {
				finFiles = append(finFiles, name)
				if len(finFiles) == 1 {
					if info, ierr := entry.Info(); ierr == nil {
						finInfo = info
					}
				} else {
					finInfo = nil
				}
			} else if strings.HasSuffix(name, ".mcap") {
				otherMcap = append(otherMcap, name)
			}
		})
		if err != nil {
			return enrichItemResult(ItemResult{
				Name:         dirName,
				Path:         dirPath,
				Status:       StatusInvalidMcap,
				ErrorMessage: fmt.Sprintf("读取目录失败: %v", err),
			}, sourceBucket, nil)
		}
		qcFilesPtr = &qcFiles
		sort.Strings(finFiles)
		sort.Strings(otherMcap)
	}

	if len(finFiles) == 0 {
		msg := "未找到 *.FIN.mcap"
		if fileCount == 0 {
			msg = "空目录，未找到 *.FIN.mcap"
		} else if len(otherMcap) > 0 {
			msg = fmt.Sprintf("缺失 *.FIN.mcap（仅存在: %s）", strings.Join(otherMcap, ", "))
		}
		return enrichItemResult(ItemResult{
			Name:         dirName,
			Path:         dirPath,
			Status:       StatusMissingFin,
			ErrorMessage: msg,
		}, sourceBucket, qcFilesPtr)
	}

	if len(finFiles) == 1 {
		fullPath := filepath.Join(dirPath, finFiles[0])
		var finSize int64
		var finMtimeNS int64
		if finInfo != nil {
			finSize = finInfo.Size()
			finMtimeNS = finInfo.ModTime().UnixNano()
		} else if statInfo, statErr := os.Stat(fullPath); statErr == nil {
			finSize = statInfo.Size()
			finMtimeNS = statInfo.ModTime().UnixNano()
		}

		var parsed mcap.FileResult
		var cacheHit bool
		if cacheLookup != nil && finSize > 0 {
			if cached, ok := cacheLookup(McapCacheLookup{
				EpisodeID:      dirName,
				PrimaryFinFile: finFiles[0],
				FinFileSize:    finSize,
				FinMtimeNS:     finMtimeNS,
			}); ok {
				cacheHit = true
				parsed = mcap.FileResult{
					FileName:         finFiles[0],
					FileSize:         finSize,
					GlobalStartNS:    cached.GlobalStartNS,
					GlobalEndNS:      cached.GlobalEndNS,
					GlobalDurationNS: cached.GlobalDurationNS,
					TotalMessages:    cached.TotalMessages,
					VideoTopics:      cached.VideoTopics,
				}
			}
		}
		if !cacheHit {
			var err error
			parsed, err = parser.ParseVideoDurations(fullPath)
			if err != nil {
				return enrichItemResult(ItemResult{
					Name:         dirName,
					Path:         dirPath,
					Status:       StatusInvalidMcap,
					ErrorMessage: err.Error(),
					FinFiles:     finFiles,
					FileSize:     finSize,
					FinMtimeNS:   finMtimeNS,
				}, sourceBucket, qcFilesPtr)
			}
		}

		if len(parsed.VideoTopics) == 0 {
			return enrichItemResult(ItemResult{
				Name:             dirName,
				Path:             dirPath,
				Status:           StatusNoVideoTopic,
				ErrorMessage:     "MCAP 中未识别到视频 topic",
				FinFiles:         finFiles,
				FileSize:         parsed.FileSize,
				FinMtimeNS:       finMtimeNS,
				GlobalStartNS:    parsed.GlobalStartNS,
				GlobalEndNS:      parsed.GlobalEndNS,
				GlobalDurationNS: parsed.GlobalDurationNS,
				TotalMessages:    parsed.TotalMessages,
				CacheHit:         cacheHit,
			}, sourceBucket, qcFilesPtr)
		}
		return enrichItemResult(ItemResult{
			Name:             dirName,
			Path:             dirPath,
			Status:           StatusOK,
			FinFiles:         finFiles,
			FileSize:         parsed.FileSize,
			FinMtimeNS:       finMtimeNS,
			GlobalStartNS:    parsed.GlobalStartNS,
			GlobalEndNS:      parsed.GlobalEndNS,
			GlobalDurationNS: parsed.GlobalDurationNS,
			TotalMessages:    parsed.TotalMessages,
			VideoTopics:      parsed.VideoTopics,
			CacheHit:         cacheHit,
		}, sourceBucket, qcFilesPtr)
	}

	// 多个 FIN.mcap：顺序解析并按 topic 累加时长和帧数，同时标注 multi_fin 告警
	return enrichItemResult(scanMultipleFinFiles(parser, dirName, dirPath, finFiles), sourceBucket, qcFilesPtr)
}

// enrichItemResult 补充单条数据的质检标记、元数据、主视频 Topic 时长与操作时间
func enrichItemResult(item ItemResult, sourceBucket string, qcFiles *qcmeta.DirFilePresence) ItemResult {
	bucket := strings.TrimSpace(sourceBucket)
	if bucket == "" {
		bucket = inferBucketFromPath(item.Path)
	}
	isInFailDir := bucket == BucketFailData || inferBucketFromPath(item.Path) == BucketFailData
	item.SourceBucket = bucket

	taskDir := filepath.Base(filepath.Dir(item.Path))
	if taskDir == "." || taskDir == string(filepath.Separator) {
		taskDir = ""
	}
	taskInfo := qcmeta.ParseTaskDir(taskDir)
	item.TaskDir = taskDir
	item.TaskCode = taskInfo.TaskCode
	item.SiteCode = taskInfo.SiteCode
	item.DirOperatorSuffix = taskInfo.OperatorSuffix

	// 为该条目挑选唯一主视频 Topic 并记录精确时长与帧数
	var primaryFirstFrameNS uint64
	if len(item.VideoTopics) > 0 {
		topicNames := make([]string, len(item.VideoTopics))
		for i, vt := range item.VideoTopics {
			topicNames[i] = vt.Topic
		}
		primaryTopic := pickDefaultTopic(topicNames)
		item.PrimaryTopic = primaryTopic
		for _, vt := range item.VideoTopics {
			if vt.Topic == primaryTopic {
				item.PrimaryDurationNS = vt.DurationNS
				item.PrimaryFrameCount = vt.FrameCount
				primaryFirstFrameNS = vt.FirstFrameNS
				break
			}
		}
	}

	qcInfo := qcmeta.InspectEpisodeDirWithPresence(item.Path, isInFailDir, qcFiles)
	if item.TaskCode == "" && qcInfo.TaskID != "" {
		item.TaskCode = qcInfo.TaskID
	}
	item.QCInfo = &qcInfo

	opTime := qcmeta.ParseOperateTime(item.Name, primaryFirstFrameNS, item.GlobalStartNS, qcInfo.QCStartTimeNS)
	item.OperateTime = opTime.OperateTime
	item.OperateUnixNS = opTime.OperateUnixNS
	item.OperateDate = opTime.OperateDate
	item.OperateTimeSource = opTime.TimeSource
	return item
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
