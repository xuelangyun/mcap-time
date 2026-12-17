package uploader

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
)

type timingCacheEntry struct {
	identity string
	timing   RecordingTiming
	err      error
}

// UploadLibrary 管理上传采集根目录的扫描、路径安全定位与本地回执状态更新
type UploadLibrary struct {
	mu          sync.Mutex
	root        string
	failRoot    string
	episodes    map[string]EpisodeRow
	orderedIDs  []string
	warnings    []string
	timingCache map[string]timingCacheEntry
}

// NewUploadLibrary 创建上传目录库管理器
func NewUploadLibrary() *UploadLibrary {
	return &UploadLibrary{
		episodes:    make(map[string]EpisodeRow),
		timingCache: make(map[string]timingCacheEntry),
	}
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

// Open 打开采集根目录并立即执行一次全量扫描
func (l *UploadLibrary) Open(rawRoot string) (LibrarySnapshot, error) {
	realRoot, err := resolveUploadRootPath(rawRoot)
	if err != nil {
		return LibrarySnapshot{}, err
	}
	l.mu.Lock()
	l.root = realRoot
	l.failRoot = filepath.Join(filepath.Dir(realRoot), "fail_data")
	l.mu.Unlock()
	return l.Scan()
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
	return LibrarySnapshot{
		Root:     l.root,
		FailRoot: l.failRoot,
		Warnings: append([]string(nil), l.warnings...),
		Episodes: eps,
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

// Scan 重新扫描当前根目录与同级 fail_data，提取质检状态、上传回执与采集时长
func (l *UploadLibrary) Scan() (LibrarySnapshot, error) {
	l.mu.Lock()
	root := l.root
	failRoot := l.failRoot
	l.mu.Unlock()
	if root == "" {
		return LibrarySnapshot{}, fmt.Errorf("请先选择数据根目录")
	}

	taskEntries, err := os.ReadDir(root)
	if err != nil {
		return LibrarySnapshot{}, err
	}
	sort.Slice(taskEntries, func(i, j int) bool {
		return taskEntries[i].Name() < taskEntries[j].Name()
	})

	episodes := make(map[string]EpisodeRow)
	var warnings []string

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

		for relID, files := range grouped {
			sort.Strings(files)
			file := files[0]
			fInfo, serr := os.Stat(file)
			if serr != nil {
				continue
			}
			dir := filepath.Join(root, filepath.FromSlash(relID))
			status := "pending"
			var stateErr string
			uploaded := false

			if st, rerr := ReadEpisodeStatus(dir, "pending"); rerr != nil {
				stateErr = fmt.Sprintf("质检标记读取失败：%v", rerr)
			} else {
				status = st
				if status == "pass" {
					if rec, recErr := ReadUploadReceipt(dir, file); recErr == nil && rec != nil {
						uploaded = true
					}
				}
			}
			if len(files) != 1 {
				stateErr = fmt.Sprintf("此 UUID 目录内有 %d 个 FIN.mcap，请先整理为唯一文件。", len(files))
			}

			timing, tErr := l.cachedTiming(file, fInfo)
			var durSec float64
			var startUnix, endUnix string
			if tErr == nil {
				durSec = timing.DurationSeconds
				startUnix = timing.StartTimeUnix
				endUnix = timing.EndTimeUnix
			}
			relFile, _ := filepath.Rel(root, file)
			episodes[relID] = EpisodeRow{
				ID:                relID,
				Task:              taskName,
				UUID:              filepath.Base(dir),
				RelativeDirectory: relID,
				Directory:         dir,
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
					if _, dup := episodes[relID]; dup {
						warnings = append(warnings, fmt.Sprintf("原目录与 fail_data 同时存在 %s，请核对，归档未合并。", relID))
						continue
					}
					files, _ := enumerateFinals(epDir, nil)
					if len(files) == 0 {
						continue
					}
					sort.Strings(files)
					file := files[0]
					fInfo, serr := os.Stat(file)
					if serr != nil {
						continue
					}
					timing, tErr := l.cachedTiming(file, fInfo)
					var durSec float64
					var startUnix, endUnix string
					if tErr == nil {
						durSec = timing.DurationSeconds
						startUnix = timing.StartTimeUnix
						endUnix = timing.EndTimeUnix
					}
					var rowErr string
					if len(files) != 1 {
						rowErr = "归档目录有多个 FIN.mcap。"
					}
					relFile, _ := filepath.Rel(failRoot, file)
					episodes[relID] = EpisodeRow{
						ID:                relID,
						Task:              ftName,
						UUID:              epName,
						RelativeDirectory: relID,
						Directory:         epDir,
						FileName:          filepath.Base(file),
						RelativeFile:      filepath.ToSlash(relFile),
						File:              file,
						Size:              fInfo.Size(),
						MtimeMs:           float64(fInfo.ModTime().UnixNano()) / 1e6,
						Status:            "fail",
						Uploaded:          false,
						DurationSeconds:   durSec,
						StartTimeUnix:     startUnix,
						EndTimeUnix:       endUnix,
						Error:             rowErr,
					}
				}
			}
		}
	}

	orderedIDs := make([]string, 0, len(episodes))
	for id := range episodes {
		orderedIDs = append(orderedIDs, id)
	}
	sort.Strings(orderedIDs)

	l.mu.Lock()
	l.episodes = episodes
	l.orderedIDs = orderedIDs
	l.warnings = warnings
	l.mu.Unlock()

	return l.Snapshot(), nil
}

// Locate 校验并返回指定条目在磁盘上的真实规范路径与最新信息
func (l *UploadLibrary) Locate(id string) (EpisodeRow, error) {
	normID := strings.ReplaceAll(strings.TrimSpace(id), "\\", "/")
	l.mu.Lock()
	row, ok := l.episodes[normID]
	root := l.root
	failRoot := l.failRoot
	l.mu.Unlock()
	if !ok {
		return EpisodeRow{}, fmt.Errorf("数据已改变，请刷新列表")
	}
	if row.Error != "" {
		return EpisodeRow{}, fmt.Errorf("%s", row.Error)
	}

	baseRoot := root
	if isDirInside(failRoot, row.File) {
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

// UploadCandidates 筛选符合上传条件的候选列表（合格且未上传；自动模式下包含待质检）
func (l *UploadLibrary) UploadCandidates(automatic bool) []UploadCandidate {
	snap := l.Snapshot()
	var out []UploadCandidate
	for _, ep := range snap.Episodes {
		if ep.Error != "" || ep.Uploaded {
			continue
		}
		if ep.Status != "pass" && !(automatic && ep.Status == "pending") {
			continue
		}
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
	}
	l.mu.Unlock()
}
