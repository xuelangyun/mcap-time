package uploader

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
)

// ScanProgressFunc 接收目录扫描实时进度回调（phase: "discovering" | "reading"）
type ScanProgressFunc func(phase string, scanned, total int, currentTask string)

type timingCacheEntry struct {
	identity string
	timing   RecordingTiming
	err      error
}

type uploadRootState struct {
	path       string
	failRoot   string
	errMsg     string
	episodes   map[string]EpisodeRow
	orderedIDs []string
	warnings   []string
}

// UploadLibrary 管理多个上传采集根目录的扫描、防重叠校验、跨盘去重、路径安全定位与本地回执状态更新
type UploadLibrary struct {
	mu          sync.Mutex
	roots       []*uploadRootState
	episodes    map[string]EpisodeRow
	orderedIDs  []string
	warnings    []string
	directories []UploadDirectorySummary
	timingCache map[string]timingCacheEntry
}

// NewUploadLibrary 创建上传目录库管理器
func NewUploadLibrary() *UploadLibrary {
	return &UploadLibrary{
		episodes:    make(map[string]EpisodeRow),
		timingCache: make(map[string]timingCacheEntry),
	}
}

func pathCompareKey(p string) string {
	clean := filepath.Clean(strings.TrimSpace(p))
	if runtime.GOOS == "windows" {
		return strings.ToLower(clean)
	}
	return clean
}

func isIgnoredUploadDir(name string) bool {
	return strings.HasPrefix(name, ".") || strings.EqualFold(name, "yujian")
}

func enumerateFinals(directory string, out []string) ([]string, error) {
	entries, err := os.ReadDir(directory)
	if err != nil {
		return out, err
	}
	for _, entry := range entries {
		name := entry.Name()
		if isIgnoredUploadDir(name) {
			continue
		}
		full := filepath.Join(directory, name)
		info, lerr := os.Lstat(full)
		if lerr != nil || info.Mode()&os.ModeSymlink != 0 {
			continue
		}
		if info.IsDir() {
			out, err = enumerateFinals(full, out)
			if err != nil {
				return out, err
			}
		} else if info.Mode().IsRegular() && strings.HasSuffix(strings.ToLower(name), "fin.mcap") {
			out = append(out, full)
		}
	}
	return out, nil
}

func isDirInside(root, target string) bool {
	rel, err := filepath.Rel(root, target)
	if err != nil {
		return false
	}
	return rel != "" && rel != "." && rel != ".." && !strings.HasPrefix(rel, ".."+string(os.PathSeparator)) && !filepath.IsAbs(rel)
}

func isOverlappingDir(a, b string) bool {
	ka := pathCompareKey(a)
	kb := pathCompareKey(b)
	if ka == kb {
		return true
	}
	return isDirInside(ka, kb) || isDirInside(kb, ka)
}

func resolveUploadRootPath(rawRoot string) (string, error) {
	clean := filepath.Clean(strings.TrimSpace(rawRoot))
	if clean == "" || clean == "." {
		return "", fmt.Errorf("请选择采集数据根目录")
	}
	realRoot, err := filepath.EvalSymlinks(clean)
	if err != nil {
		return "", fmt.Errorf("访问目录失败: %w", err)
	}
	info, err := os.Stat(realRoot)
	if err != nil || !info.IsDir() {
		return "", fmt.Errorf("请选择有效的采集数据根目录")
	}
	if strings.EqualFold(filepath.Base(realRoot), "fail_data") {
		return "", fmt.Errorf("请选择原始数据根目录，fail_data 是不合格归档目录")
	}
	// 若用户选中了包含 data_original 的外层父目录（如 E:\rosbagdata），自动进入 data_original
	dataOrig := filepath.Join(realRoot, "data_original")
	if st, err := os.Stat(dataOrig); err == nil && st.IsDir() {
		if realOrig, rerr := filepath.EvalSymlinks(dataOrig); rerr == nil {
			return realOrig, nil
		}
		return dataOrig, nil
	}
	return realRoot, nil
}

func formatRootAccessError(err error) string {
	if err == nil {
		return ""
	}
	if errors.Is(err, os.ErrNotExist) {
		return "目录不可用，请检查硬盘连接"
	}
	return err.Error()
}

// Open 以单目录模式替换当前已挂载的根目录并立即全量扫描
func (l *UploadLibrary) Open(rawRoot string) (LibrarySnapshot, error) {
	return l.OpenWithProgress(rawRoot, nil)
}

// OpenWithProgress 以单目录模式打开根目录并回调扫描进度
func (l *UploadLibrary) OpenWithProgress(rawRoot string, onProgress ScanProgressFunc) (LibrarySnapshot, error) {
	realRoot, err := resolveUploadRootPath(rawRoot)
	if err != nil {
		return LibrarySnapshot{}, err
	}
	state := &uploadRootState{
		path:     realRoot,
		failRoot: filepath.Join(filepath.Dir(realRoot), "fail_data"),
		episodes: make(map[string]EpisodeRow),
	}
	l.scanRootState(state, onProgress)

	l.mu.Lock()
	l.roots = []*uploadRootState{state}
	l.rebuildLocked()
	l.mu.Unlock()
	return l.Snapshot(), nil
}

// AddRoot 追加挂载一个新的采集根目录（拒绝 fail_data 及与已有目录重叠的路径）；返回快照与是否为新增目录
func (l *UploadLibrary) AddRoot(rawRoot string) (LibrarySnapshot, bool, error) {
	return l.AddRootWithProgress(rawRoot, nil)
}

// AddRootWithProgress 追加挂载采集根目录并回调扫描进度
func (l *UploadLibrary) AddRootWithProgress(rawRoot string, onProgress ScanProgressFunc) (LibrarySnapshot, bool, error) {
	realRoot, err := resolveUploadRootPath(rawRoot)
	if err != nil {
		return LibrarySnapshot{}, false, err
	}
	key := pathCompareKey(realRoot)

	l.mu.Lock()
	var existing *uploadRootState
	for _, r := range l.roots {
		if pathCompareKey(r.path) == key {
			existing = r
			break
		}
		if isOverlappingDir(r.path, realRoot) {
			l.mu.Unlock()
			return LibrarySnapshot{}, false, fmt.Errorf("与已添加目录重叠，请选择不同的采集根目录")
		}
	}
	l.mu.Unlock()

	if existing != nil {
		l.scanRootState(existing, onProgress)
		l.mu.Lock()
		l.rebuildLocked()
		l.mu.Unlock()
		return l.Snapshot(), false, nil
	}

	state := &uploadRootState{
		path:     realRoot,
		failRoot: filepath.Join(filepath.Dir(realRoot), "fail_data"),
		episodes: make(map[string]EpisodeRow),
	}
	l.scanRootState(state, onProgress)

	l.mu.Lock()
	// 并发双检防重叠
	for _, r := range l.roots {
		if pathCompareKey(r.path) == key {
			l.mu.Unlock()
			return l.Snapshot(), false, nil
		}
		if isOverlappingDir(r.path, realRoot) {
			l.mu.Unlock()
			return LibrarySnapshot{}, false, fmt.Errorf("与已添加目录重叠，请选择不同的采集根目录")
		}
	}
	l.roots = append(l.roots, state)
	l.rebuildLocked()
	l.mu.Unlock()
	return l.Snapshot(), true, nil
}

// RemoveRoot 移除指定的已挂载采集根目录并重新汇总条目
func (l *UploadLibrary) RemoveRoot(rawRoot string) (LibrarySnapshot, bool) {
	key := pathCompareKey(rawRoot)
	l.mu.Lock()
	next := make([]*uploadRootState, 0, len(l.roots))
	removed := false
	for _, r := range l.roots {
		if pathCompareKey(r.path) == key {
			removed = true
			continue
		}
		next = append(next, r)
	}
	if removed {
		l.roots = next
		l.rebuildLocked()
	}
	l.mu.Unlock()
	return l.Snapshot(), removed
}

// RestoreRoots 启动时恢复持久化的多目录列表（单个硬盘未连接时保留占位并标错，不影响其他目录）
func (l *UploadLibrary) RestoreRoots(rawRoots []string) LibrarySnapshot {
	var states []*uploadRootState
	seen := make(map[string]bool, len(rawRoots))
	for _, raw := range rawRoots {
		clean := filepath.Clean(strings.TrimSpace(raw))
		if clean == "" || clean == "." {
			continue
		}
		key := pathCompareKey(clean)
		if seen[key] {
			continue
		}
		seen[key] = true
		st := &uploadRootState{
			path:     clean,
			failRoot: filepath.Join(filepath.Dir(clean), "fail_data"),
			episodes: make(map[string]EpisodeRow),
		}
		l.scanRootState(st, nil)
		states = append(states, st)
	}

	l.mu.Lock()
	l.roots = states
	l.rebuildLocked()
	l.mu.Unlock()
	return l.Snapshot()
}

// Roots 返回当前按挂载顺序排列的采集根目录路径列表
func (l *UploadLibrary) Roots() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]string, 0, len(l.roots))
	for _, r := range l.roots {
		out = append(out, r.path)
	}
	return out
}

// Snapshot 返回当前已扫描结果的线程安全副本
func (l *UploadLibrary) Snapshot() LibrarySnapshot {
	l.mu.Lock()
	defer l.mu.Unlock()
	eps := make([]EpisodeRow, 0, len(l.orderedIDs))
	for _, id := range l.orderedIDs {
		if ep, ok := l.episodes[id]; ok {
			eps = append(eps, ep)
		}
	}
	root := ""
	failRoot := ""
	if len(l.roots) > 0 {
		root = l.roots[0].path
		failRoot = l.roots[0].failRoot
	}
	return LibrarySnapshot{
		Root:        root,
		FailRoot:    failRoot,
		Directories: append([]UploadDirectorySummary(nil), l.directories...),
		Warnings:    append([]string(nil), l.warnings...),
		Episodes:    eps,
	}
}

func (l *UploadLibrary) cachedTiming(filePath string, info os.FileInfo) (RecordingTiming, error) {
	id := fileIdentityString(info)
	l.mu.Lock()
	cached, ok := l.timingCache[filePath]
	l.mu.Unlock()
	if ok && cached.identity == id {
		return cached.timing, cached.err
	}
	timing, err := ReadRecordingTiming(filePath)
	l.mu.Lock()
	if len(l.timingCache) > 2048 {
		l.timingCache = make(map[string]timingCacheEntry)
	}
	l.timingCache[filePath] = timingCacheEntry{identity: id, timing: timing, err: err}
	l.mu.Unlock()
	return timing, err
}

// Scan 重新扫描所有已挂载的上传根目录与各自同级 fail_data，提取质检状态、上传回执与采集时长
func (l *UploadLibrary) Scan() (LibrarySnapshot, error) {
	return l.ScanWithProgress(nil)
}

// ScanWithProgress 重新扫描所有已挂载上传根目录并回调扫描进度
func (l *UploadLibrary) ScanWithProgress(onProgress ScanProgressFunc) (LibrarySnapshot, error) {
	l.mu.Lock()
	roots := append([]*uploadRootState(nil), l.roots...)
	l.mu.Unlock()
	if len(roots) == 0 {
		return LibrarySnapshot{}, fmt.Errorf("请先选择数据根目录")
	}

	for _, r := range roots {
		l.scanRootState(r, onProgress)
	}

	l.mu.Lock()
	l.rebuildLocked()
	l.mu.Unlock()
	return l.Snapshot(), nil
}

type scanEpisodeWork struct {
	relID    string
	taskName string
	uuid     string
	dir      string
	files    []string
	isFail   bool
}

// scanRootState 扫描单个挂载目录及其同级 fail_data，将结果写入该目录状态（单盘异常不影响其他盘）
func (l *UploadLibrary) scanRootState(state *uploadRootState, onProgress ScanProgressFunc) {
	root := state.path
	failRoot := state.failRoot

	realRoot, err := filepath.EvalSymlinks(root)
	if err != nil {
		l.mu.Lock()
		state.errMsg = formatRootAccessError(err)
		state.episodes = make(map[string]EpisodeRow)
		state.orderedIDs = nil
		state.warnings = nil
		l.mu.Unlock()
		return
	}
	info, err := os.Stat(realRoot)
	if err != nil || !info.IsDir() {
		l.mu.Lock()
		state.errMsg = "目录不可用，请检查硬盘连接"
		state.episodes = make(map[string]EpisodeRow)
		state.orderedIDs = nil
		state.warnings = nil
		l.mu.Unlock()
		return
	}

	taskEntries, err := os.ReadDir(root)
	if err != nil {
		l.mu.Lock()
		state.errMsg = formatRootAccessError(err)
		state.episodes = make(map[string]EpisodeRow)
		state.orderedIDs = nil
		state.warnings = nil
		l.mu.Unlock()
		return
	}
	sort.Slice(taskEntries, func(i, j int) bool {
		return taskEntries[i].Name() < taskEntries[j].Name()
	})

	episodes := make(map[string]EpisodeRow)
	var warnings []string
	var work []scanEpisodeWork
	seenWork := make(map[string]bool)

	// 阶段 1：枚举任务目录与 FIN.mcap，先得出总条数
	for _, taskEntry := range taskEntries {
		taskName := taskEntry.Name()
		if isIgnoredUploadDir(taskName) {
			continue
		}
		taskDir := filepath.Join(root, taskName)
		tInfo, lerr := os.Lstat(taskDir)
		if lerr != nil || tInfo.Mode()&os.ModeSymlink != 0 || !tInfo.IsDir() {
			continue
		}

		finals, ferr := enumerateFinals(taskDir, nil)
		if ferr != nil {
			warnings = append(warnings, fmt.Sprintf("扫描任务目录 %s 失败: %v", taskName, ferr))
			continue
		}

		grouped := make(map[string][]string)
		for _, fPath := range finals {
			rel, rerr := filepath.Rel(taskDir, fPath)
			if rerr != nil {
				continue
			}
			parts := strings.Split(filepath.ToSlash(rel), "/")
			if len(parts) <= 1 {
				warnings = append(warnings, fmt.Sprintf("%s 下的 %s 未位于 UUID 子目录，已跳过。", taskName, filepath.Base(fPath)))
				continue
			}
			epDir := filepath.Join(taskDir, parts[0])
			epRel, _ := filepath.Rel(root, epDir)
			key := filepath.ToSlash(epRel)
			grouped[key] = append(grouped[key], fPath)
		}

		groupKeys := make([]string, 0, len(grouped))
		for relID := range grouped {
			groupKeys = append(groupKeys, relID)
		}
		sort.Strings(groupKeys)
		for _, relID := range groupKeys {
			files := grouped[relID]
			sort.Strings(files)
			dir := filepath.Join(root, filepath.FromSlash(relID))
			seenWork[relID] = true
			work = append(work, scanEpisodeWork{
				relID:    relID,
				taskName: taskName,
				uuid:     filepath.Base(dir),
				dir:      dir,
				files:    files,
				isFail:   false,
			})
		}
		if onProgress != nil {
			onProgress("discovering", 0, len(work), taskName)
		}
	}

	// 扫描同级 fail_data 中的不合格归档目录，保持统计与界面完整展示
	if failInfo, err := os.Stat(failRoot); err == nil && failInfo.IsDir() {
		if failTasks, rerr := os.ReadDir(failRoot); rerr == nil {
			for _, ft := range failTasks {
				ftName := ft.Name()
				if isIgnoredUploadDir(ftName) {
					continue
				}
				ftDir := filepath.Join(failRoot, ftName)
				ftInfo, lerr := os.Lstat(ftDir)
				if lerr != nil || ftInfo.Mode()&os.ModeSymlink != 0 || !ftInfo.IsDir() {
					continue
				}
				epEntries, _ := os.ReadDir(ftDir)
				for _, ep := range epEntries {
					epName := ep.Name()
					if isIgnoredUploadDir(epName) {
						continue
					}
					epDir := filepath.Join(ftDir, epName)
					epInfo, elerr := os.Lstat(epDir)
					if elerr != nil || epInfo.Mode()&os.ModeSymlink != 0 || !epInfo.IsDir() {
						continue
					}
					relID := ftName + "/" + epName
					if seenWork[relID] {
						warnings = append(warnings, fmt.Sprintf("原目录与 fail_data 同时存在 %s，请核对，归档未合并。", relID))
						continue
					}
					files, _ := enumerateFinals(epDir, nil)
					if len(files) == 0 {
						continue
					}
					sort.Strings(files)
					seenWork[relID] = true
					work = append(work, scanEpisodeWork{
						relID:    relID,
						taskName: ftName,
						uuid:     epName,
						dir:      epDir,
						files:    files,
						isFail:   true,
					})
				}
				if onProgress != nil {
					onProgress("discovering", 0, len(work), ftName)
				}
			}
		}
	}

	// 阶段 2：有限并发（最多 4 路）读取质检标记、回执与 MCAP 时长，同时汇报进度
	totalWork := len(work)
	if onProgress != nil {
		onProgress("reading", 0, totalWork, "")
	}

	results := make([]EpisodeRow, totalWork)
	valid := make([]bool, totalWork)
	if totalWork > 0 {
		workers := runtime.NumCPU()
		if workers < 2 {
			workers = 2
		}
		if workers > 4 {
			workers = 4
		}
		if workers > totalWork {
			workers = totalWork
		}

		var nextIdx atomic.Int64
		var doneCount atomic.Int64
		var wg sync.WaitGroup
		wg.Add(workers)
		for w := 0; w < workers; w++ {
			go func() {
				defer wg.Done()
				for {
					idx := int(nextIdx.Add(1) - 1)
					if idx >= totalWork {
						return
					}
					item := work[idx]
					file := item.files[0]
					fInfo, serr := os.Stat(file)
					if serr != nil {
						done := int(doneCount.Add(1))
						if onProgress != nil {
							onProgress("reading", done, totalWork, item.taskName)
						}
						continue
					}

					var status, stateErr, relFile string
					var uploaded bool
					if item.isFail {
						status = "fail"
						if len(item.files) != 1 {
							stateErr = "归档目录有多个 FIN.mcap。"
						}
						relFile, _ = filepath.Rel(failRoot, file)
					} else {
						status = "pending"
						if st, rerr := ReadEpisodeStatus(item.dir, "pending"); rerr != nil {
							stateErr = fmt.Sprintf("质检标记读取失败：%v", rerr)
						} else {
							status = st
							if status == "pass" {
								if rec, recErr := ReadUploadReceipt(item.dir, file); recErr == nil && rec != nil {
									uploaded = true
								}
							}
						}
						if len(item.files) != 1 {
							stateErr = fmt.Sprintf("此 UUID 目录内有 %d 个 FIN.mcap，请先整理为唯一文件。", len(item.files))
						}
						relFile, _ = filepath.Rel(root, file)
					}

					timing, tErr := l.cachedTiming(file, fInfo)
					var durSec float64
					var startUnix, endUnix string
					if tErr == nil {
						durSec = timing.DurationSeconds
						startUnix = timing.StartTimeUnix
						endUnix = timing.EndTimeUnix
					}
					results[idx] = EpisodeRow{
						ID:                item.relID,
						Root:              root,
						Task:              item.taskName,
						UUID:              item.uuid,
						RelativeDirectory: item.relID,
						Directory:         item.dir,
						FileName:          filepath.Base(file),
						RelativeFile:      filepath.ToSlash(relFile),
						File:              file,
						Size:              fInfo.Size(),
						MtimeMs:           float64(fInfo.ModTime().UnixNano()) / 1e6,
						Status:            status,
						Uploaded:          uploaded,
						DurationSeconds:   durSec,
						StartTimeUnix:     startUnix,
						EndTimeUnix:       endUnix,
						Error:             stateErr,
					}
					valid[idx] = true
					done := int(doneCount.Add(1))
					if onProgress != nil {
						onProgress("reading", done, totalWork, item.taskName)
					}
				}
			}()
		}
		wg.Wait()
	}

	for i, ok := range valid {
		if ok {
			episodes[results[i].ID] = results[i]
		}
	}

	orderedIDs := make([]string, 0, len(episodes))
	for id := range episodes {
		orderedIDs = append(orderedIDs, id)
	}
	sort.Strings(orderedIDs)

	l.mu.Lock()
	state.errMsg = ""
	state.episodes = episodes
	state.orderedIDs = orderedIDs
	state.warnings = warnings
	l.mu.Unlock()
}

// rebuildLocked 按目录挂载顺序合并所有目录条目，对跨盘重复 task/uuid 去重（先挂载目录优先）
func (l *UploadLibrary) rebuildLocked() {
	merged := make(map[string]EpisodeRow)
	var warnings []string
	dirs := make([]UploadDirectorySummary, 0, len(l.roots))

	for _, r := range l.roots {
		name := filepath.Base(r.path)
		if name == "" || name == "." || name == string(os.PathSeparator) {
			name = r.path
		}
		summary := UploadDirectorySummary{
			Path:  r.path,
			Name:  name,
			Error: r.errMsg,
		}
		if r.errMsg == "" {
			warnings = append(warnings, r.warnings...)
			for _, id := range r.orderedIDs {
				ep, ok := r.episodes[id]
				if !ok {
					continue
				}
				if _, exists := merged[id]; exists {
					summary.Duplicates++
					continue
				}
				ep.Root = r.path
				merged[id] = ep
				summary.Count++
			}
		}
		dirs = append(dirs, summary)
	}

	orderedIDs := make([]string, 0, len(merged))
	for id := range merged {
		orderedIDs = append(orderedIDs, id)
	}
	sort.Strings(orderedIDs)

	l.episodes = merged
	l.orderedIDs = orderedIDs
	l.warnings = warnings
	l.directories = dirs
}

func (l *UploadLibrary) findRootLocked(rootPath string) *uploadRootState {
	key := pathCompareKey(rootPath)
	for _, r := range l.roots {
		if pathCompareKey(r.path) == key {
			return r
		}
	}
	return nil
}

// Locate 校验并返回指定条目在磁盘上的真实规范路径与最新信息
func (l *UploadLibrary) Locate(id string) (EpisodeRow, error) {
	normID := strings.ReplaceAll(strings.TrimSpace(id), "\\", "/")
	l.mu.Lock()
	row, ok := l.episodes[normID]
	var root, failRoot, rootErr string
	if ok {
		if r := l.findRootLocked(row.Root); r != nil {
			root = r.path
			failRoot = r.failRoot
			rootErr = r.errMsg
		} else if len(l.roots) > 0 {
			root = l.roots[0].path
			failRoot = l.roots[0].failRoot
			rootErr = l.roots[0].errMsg
		}
	}
	l.mu.Unlock()
	if !ok {
		return EpisodeRow{}, fmt.Errorf("数据已改变，请刷新列表")
	}
	if root == "" || rootErr != "" {
		return EpisodeRow{}, fmt.Errorf("数据目录不可用，请检查硬盘连接或刷新目录")
	}
	if row.Error != "" {
		return EpisodeRow{}, fmt.Errorf("%s", row.Error)
	}

	baseRoot := root
	if failRoot != "" && isDirInside(failRoot, row.File) {
		baseRoot = failRoot
	}
	realBase, err := filepath.EvalSymlinks(baseRoot)
	if err != nil {
		return EpisodeRow{}, err
	}
	dir := filepath.Join(baseRoot, filepath.FromSlash(row.RelativeDirectory))
	realDir, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return EpisodeRow{}, fmt.Errorf("数据目录或文件已改变，已拒绝操作")
	}
	realFile, err := filepath.EvalSymlinks(row.File)
	if err != nil {
		return EpisodeRow{}, fmt.Errorf("数据目录或文件已改变，已拒绝操作")
	}
	info, err := os.Stat(realFile)
	if err != nil || !info.Mode().IsRegular() || !isDirInside(realBase, realDir) || !isDirInside(realDir, realFile) {
		return EpisodeRow{}, fmt.Errorf("数据目录或文件已改变，已拒绝操作")
	}
	row.Directory = realDir
	row.File = realFile
	return row, nil
}

// UploadCandidate 描述待向云端核对/上传的候选条目
type UploadCandidate struct {
	Row      EpisodeRow
	Identity RecordingIdentity
	Error    string
}

// UploadCandidates 筛选符合上传条件的候选列表（合格且未上传；自动模式下包含待质检），并在多目录间轮询交错排布
func (l *UploadLibrary) UploadCandidates(automatic bool) []UploadCandidate {
	return l.ReconcileCandidates(automatic, false)
}

// ReconcileCandidates 筛选参与云端状态核对的候选列表；当 includeUploaded 为 true 时，额外包含本地已标已上传的条目用于复核
func (l *UploadLibrary) ReconcileCandidates(automatic, includeUploaded bool) []UploadCandidate {
	snap := l.Snapshot()
	// 按目录顺序分组，随后轮询交错挑选，均衡多块硬盘的读写吞吐（对齐 1.2.18 candidateBatches）
	rootOrder := make([]string, 0, len(snap.Directories))
	groups := make(map[string][]EpisodeRow, len(snap.Directories))
	for _, d := range snap.Directories {
		rootOrder = append(rootOrder, d.Path)
	}
	for _, ep := range snap.Episodes {
		if ep.Error != "" || (!includeUploaded && ep.Uploaded) {
			continue
		}
		if ep.Status != "pass" && !(automatic && ep.Status == "pending") {
			continue
		}
		r := ep.Root
		if _, exists := groups[r]; !exists {
			found := slices.Contains(rootOrder, r)
			if !found {
				rootOrder = append(rootOrder, r)
			}
		}
		groups[r] = append(groups[r], ep)
	}

	var interleaved []EpisodeRow
	idx := make(map[string]int, len(rootOrder))
	for {
		progressed := false
		for _, r := range rootOrder {
			list := groups[r]
			pos := idx[r]
			if pos < len(list) {
				interleaved = append(interleaved, list[pos])
				idx[r] = pos + 1
				progressed = true
			}
		}
		if !progressed {
			break
		}
	}

	out := make([]UploadCandidate, 0, len(interleaved))
	for _, ep := range interleaved {
		located, err := l.Locate(ep.ID)
		if err != nil {
			out = append(out, UploadCandidate{Row: ep, Error: err.Error()})
			continue
		}
		ident, err := ComputeRecordingIdentity(located.Directory, located.File)
		if err != nil {
			out = append(out, UploadCandidate{Row: located, Error: err.Error()})
			continue
		}
		out = append(out, UploadCandidate{Row: located, Identity: ident})
	}
	return out
}

// ConfirmUploaded 核对录制指纹后原子写入回执并更新内存已上传标记
func (l *UploadLibrary) ConfirmUploaded(id string, conf UploadConfirmation) (*UploadReceipt, error) {
	row, err := l.Locate(id)
	if err != nil {
		return nil, err
	}
	if row.Status != "pass" {
		return nil, nil
	}
	var receipt UploadReceipt
	if conf.Persisted {
		r, rerr := ReadUploadReceipt(row.Directory, row.File)
		if rerr != nil {
			return nil, rerr
		}
		if r != nil {
			receipt = *r
		} else {
			receipt, err = WriteUploadReceipt(row.Directory, row.File, conf)
			if err != nil {
				return nil, err
			}
		}
	} else {
		receipt, err = WriteUploadReceipt(row.Directory, row.File, conf)
		if err != nil {
			return nil, err
		}
	}

	l.mu.Lock()
	if cur, ok := l.episodes[row.ID]; ok {
		cur.Uploaded = true
		l.episodes[row.ID] = cur
		if r := l.findRootLocked(cur.Root); r != nil {
			if rep, rok := r.episodes[row.ID]; rok {
				rep.Uploaded = true
				r.episodes[row.ID] = rep
			}
		}
	}
	l.mu.Unlock()
	return &receipt, nil
}

// MarkAccepted 将指定条目的内存与磁盘质检标记更新为合格
func (l *UploadLibrary) MarkAccepted(id string) error {
	row, err := l.Locate(id)
	if err != nil {
		return err
	}
	if row.Status == "fail" {
		return nil
	}
	if err := WriteEpisodeStatus(row.Directory, "pass"); err != nil {
		return err
	}
	l.mu.Lock()
	if cur, ok := l.episodes[row.ID]; ok {
		cur.Status = "pass"
		l.episodes[row.ID] = cur
		if r := l.findRootLocked(cur.Root); r != nil {
			if rep, rok := r.episodes[row.ID]; rok {
				rep.Status = "pass"
				r.episodes[row.ID] = rep
			}
		}
	}
	l.mu.Unlock()
	return nil
}

// ApplyCloudStatus 按云端恢复记录同步更新内存中的质检状态
func (l *UploadLibrary) ApplyCloudStatus(id, status string) {
	if status != "pass" && status != "fail" && status != "pending" {
		return
	}
	l.mu.Lock()
	if cur, ok := l.episodes[id]; ok {
		cur.Status = status
		if status != "pass" {
			cur.Uploaded = false
		}
		l.episodes[id] = cur
		if r := l.findRootLocked(cur.Root); r != nil {
			if rep, rok := r.episodes[id]; rok {
				rep.Status = status
				if status != "pass" {
					rep.Uploaded = false
				}
				r.episodes[id] = rep
			}
		}
	}
	l.mu.Unlock()
}
