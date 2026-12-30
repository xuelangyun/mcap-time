package uploader

import (
	"context"
	"encoding/json"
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
	"time"

	"mcap-time/internal/statsdb"
)

const timingCacheMaxEntries = 16384

// ScanProgressFunc 接收目录扫描实时进度回调（含按挂载磁盘拆分的进度与总汇总）
type ScanProgressFunc func(progress UploadScanProgress)

type timingCacheEntry struct {
	identity string
	timing   RecordingTiming
	err      error
}

type uploadRootState struct {
	path       string
	failRoot   string
	diskKey    string
	diskLabel  string
	scanning   bool
	errMsg     string
	episodes   map[string]EpisodeRow
	orderedIDs []string
	warnings   []string
}

// UploadLibrary 管理多个上传采集根目录的扫描、防重叠校验、跨盘去重、路径安全定位与本地回执状态更新
type UploadLibrary struct {
	mu               sync.Mutex
	store            *statsdb.Store
	roots            []*uploadRootState
	episodes         map[string]EpisodeRow
	orderedIDs       []string
	warnings         []string
	directories      []UploadDirectorySummary
	timingCache      map[string]timingCacheEntry
	version          uint64
	onEpisodeMutated func(id string)
}

// NewUploadLibrary 创建上传目录库管理器（仅内存缓存）
func NewUploadLibrary() *UploadLibrary {
	return NewUploadLibraryWithStore(nil)
}

// NewUploadLibraryWithStore 创建接入 SQLite 持久化时长缓存的上传目录库管理器
func NewUploadLibraryWithStore(store *statsdb.Store) *UploadLibrary {
	return &UploadLibrary{
		store:       store,
		episodes:    make(map[string]EpisodeRow),
		timingCache: make(map[string]timingCacheEntry),
	}
}

// Version 返回目录库结构版本号（仅在目录增删、扫描完成等列表结构变更时递增）
func (l *UploadLibrary) Version() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.version
}

// SetOnEpisodeMutated 注册单条条目原地变更回调（用于增量 SSE event: patch，避免重发全量 episodes）
func (l *UploadLibrary) SetOnEpisodeMutated(fn func(id string)) {
	l.mu.Lock()
	l.onEpisodeMutated = fn
	l.mu.Unlock()
}

// EpisodeByID 按两级 ID 读取单条目录条目快照
func (l *UploadLibrary) EpisodeByID(id string) (EpisodeRow, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	ep, ok := l.episodes[id]
	return ep, ok
}

// EpisodeIDsByUUIDs 将 SQLite 的 episode_id（UUID）映射为当前上传列表中的两级 ID（task/uuid）
func (l *UploadLibrary) EpisodeIDsByUUIDs(uuids []string) []string {
	if l == nil || len(uuids) == 0 {
		return nil
	}
	want := make(map[string]struct{}, len(uuids))
	for _, raw := range uuids {
		if u := strings.TrimSpace(raw); u != "" {
			want[u] = struct{}{}
		}
	}
	if len(want) == 0 {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	matched := make([]string, 0, len(want))
	for _, id := range l.orderedIDs {
		if ep, ok := l.episodes[id]; ok {
			if _, hit := want[ep.UUID]; hit {
				matched = append(matched, id)
			}
		}
	}
	return matched
}

// mutateEpisode 统一收口所有单条条目原地修改，同步更新主索引与所属根目录并触发增量回调
func (l *UploadLibrary) mutateEpisode(id string, mutator func(ep *EpisodeRow) bool) bool {
	l.mu.Lock()
	cur, ok := l.episodes[id]
	if !ok {
		l.mu.Unlock()
		return false
	}
	changed := mutator(&cur)
	if changed {
		l.episodes[id] = cur
		if r := l.findRootLocked(cur.Root); r != nil {
			if _, rok := r.episodes[id]; rok {
				r.episodes[id] = cur
			}
		}
	}
	cb := l.onEpisodeMutated
	l.mu.Unlock()
	if changed && cb != nil {
		cb(id)
	}
	return changed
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

func entryModeType(entry os.DirEntry, fullPath string) (os.FileMode, bool) {
	typ := entry.Type()
	if typ != 0 {
		return typ, true
	}
	info, err := os.Lstat(fullPath)
	if err != nil {
		return 0, false
	}
	return info.Mode(), true
}

type episodeScanAssets struct {
	finals           []string
	finInfos         map[string]os.FileInfo
	totalSize        int64
	hasPassMarker    bool
	passMarkerInfo   os.FileInfo
	hasFailMarker    bool
	failMarkerInfo   os.FileInfo
	hasUploadReceipt bool
	hasQCRecord      bool
}

// enumerateEpisodeAssetsCtx 递归遍历目录（不限制嵌套深度），在单次遍历中收集 *FIN.mcap（含 FileInfo）、
// 根目录质检标记/回执存在性，以及全部待上传普通文件（按 isIgnoredUploadEntry 与 isExcludedUploadMcap 过滤，排除 SYNC.mcap 等非 FIN.mcap）的总字节数。
func enumerateEpisodeAssetsCtx(ctx context.Context, directory string, out *episodeScanAssets) error {
	return enumerateEpisodeAssetsDepthCtx(ctx, directory, 0, out)
}

func enumerateEpisodeAssetsDepthCtx(ctx context.Context, directory string, depth int, out *episodeScanAssets) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	entries, err := os.ReadDir(directory)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if ctx != nil && ctx.Err() != nil {
			return ctx.Err()
		}
		name := entry.Name()
		if depth == 0 {
			switch name {
			case passMarkerFile:
				out.hasPassMarker = true
				if info, ierr := entry.Info(); ierr == nil {
					out.passMarkerInfo = info
				}
			case failMarkerFile:
				out.hasFailMarker = true
				if info, ierr := entry.Info(); ierr == nil {
					out.failMarkerInfo = info
				}
			case uploadReceiptFile:
				out.hasUploadReceipt = true
			case qcRecordFile:
				out.hasQCRecord = true
			}
		}
		if isIgnoredUploadDir(name) {
			continue
		}
		full := filepath.Join(directory, name)
		mode, ok := entryModeType(entry, full)
		if !ok || mode&os.ModeSymlink != 0 {
			continue
		}
		if mode.IsDir() {
			if isIgnoredUploadEntry(name) {
				continue
			}
			if err := enumerateEpisodeAssetsDepthCtx(ctx, full, depth+1, out); err != nil {
				return err
			}
			continue
		}
		if !mode.IsRegular() {
			continue
		}
		ignored := isIgnoredUploadEntry(name)
		isFin := isFinMcapName(name)
		excludedMcap := isExcludedUploadMcap(name)
		if (ignored && !isFin) || excludedMcap {
			continue
		}
		info, ierr := entry.Info()
		if ierr == nil && !ignored {
			out.totalSize += info.Size()
		}
		if isFin {
			out.finals = append(out.finals, full)
			if ierr == nil {
				if out.finInfos == nil {
					out.finInfos = make(map[string]os.FileInfo, 2)
				}
				out.finInfos[full] = info
			}
		}
	}
	return nil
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
	return l.OpenWithContext(context.Background(), rawRoot, onProgress)
}

// OpenWithContext 以单目录模式打开根目录并支持上下文取消与分盘进度回调
func (l *UploadLibrary) OpenWithContext(ctx context.Context, rawRoot string, onProgress ScanProgressFunc) (LibrarySnapshot, error) {
	realRoot, err := resolveUploadRootPath(rawRoot)
	if err != nil {
		return LibrarySnapshot{}, err
	}
	diskKey, diskLabel := resolveDiskIdentity(realRoot)
	state := &uploadRootState{
		path:      realRoot,
		failRoot:  filepath.Join(filepath.Dir(realRoot), "fail_data"),
		diskKey:   diskKey,
		diskLabel: diskLabel,
		scanning:  true,
		episodes:  make(map[string]EpisodeRow),
	}
	agg := newScanProgressAggregator([]*uploadRootState{state}, onProgress)
	if !l.scanRootState(ctx, state, agg, false) {
		if ctx != nil && ctx.Err() != nil {
			return LibrarySnapshot{}, ctx.Err()
		}
	}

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
	return l.AddRootWithContext(context.Background(), rawRoot, onProgress)
}

// AddRootWithContext 追加挂载采集根目录并支持上下文取消与分盘进度回调
func (l *UploadLibrary) AddRootWithContext(ctx context.Context, rawRoot string, onProgress ScanProgressFunc) (LibrarySnapshot, bool, error) {
	realRoot, err := resolveUploadRootPath(rawRoot)
	if err != nil {
		return LibrarySnapshot{}, false, err
	}
	key := pathCompareKey(realRoot)
	diskKey, diskLabel := resolveDiskIdentity(realRoot)

	l.mu.Lock()
	var existing *uploadRootState
	for _, r := range l.roots {
		if pathCompareKey(r.path) == key {
			existing = r
			existing.diskKey = diskKey
			existing.diskLabel = diskLabel
			existing.scanning = true
			break
		}
		if isOverlappingDir(r.path, realRoot) {
			l.mu.Unlock()
			return LibrarySnapshot{}, false, fmt.Errorf("与已添加目录重叠，请选择不同的采集根目录")
		}
	}
	l.mu.Unlock()

	if existing != nil {
		agg := newScanProgressAggregator([]*uploadRootState{existing}, onProgress)
		if !l.scanRootState(ctx, existing, agg, false) {
			l.mu.Lock()
			existing.scanning = false
			l.rebuildLocked()
			l.mu.Unlock()
			if ctx != nil && ctx.Err() != nil {
				return LibrarySnapshot{}, false, ctx.Err()
			}
		}
		l.mu.Lock()
		l.rebuildLocked()
		l.mu.Unlock()
		return l.Snapshot(), false, nil
	}

	state := &uploadRootState{
		path:      realRoot,
		failRoot:  filepath.Join(filepath.Dir(realRoot), "fail_data"),
		diskKey:   diskKey,
		diskLabel: diskLabel,
		scanning:  true,
		episodes:  make(map[string]EpisodeRow),
	}
	agg := newScanProgressAggregator([]*uploadRootState{state}, onProgress)
	if !l.scanRootState(ctx, state, agg, false) {
		if ctx != nil && ctx.Err() != nil {
			return LibrarySnapshot{}, false, ctx.Err()
		}
	}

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

// RegisterRootPlaceholders 仅登记持久化目录占位（不做磁盘扫描，跳过重叠路径），用于启动秒开后由后台异步分盘扫描
func (l *UploadLibrary) RegisterRootPlaceholders(rawRoots []string) LibrarySnapshot {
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
		overlaps := false
		for _, prev := range states {
			if isOverlappingDir(prev.path, clean) {
				overlaps = true
				break
			}
		}
		if overlaps {
			continue
		}
		seen[key] = true
		diskKey, diskLabel := resolveDiskIdentity(clean)
		states = append(states, &uploadRootState{
			path:      clean,
			failRoot:  filepath.Join(filepath.Dir(clean), "fail_data"),
			diskKey:   diskKey,
			diskLabel: diskLabel,
			scanning:  true,
			episodes:  make(map[string]EpisodeRow),
		})
	}

	l.mu.Lock()
	l.roots = states
	l.rebuildLocked()
	l.mu.Unlock()
	return l.Snapshot()
}

// RestoreRoots 启动时恢复持久化的多目录列表（单个硬盘未连接时保留占位并标错，不影响其他目录）
func (l *UploadLibrary) RestoreRoots(rawRoots []string) LibrarySnapshot {
	l.RegisterRootPlaceholders(rawRoots)
	snap, err := l.ScanWithContext(context.Background(), nil)
	if err != nil {
		return l.Snapshot()
	}
	return snap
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
		Version:       l.version,
		Root:          root,
		FailRoot:      failRoot,
		Directories:   append([]UploadDirectorySummary(nil), l.directories...),
		Warnings:      append([]string(nil), l.warnings...),
		TaskDirIssues: collectTaskDirIssues(eps),
		Episodes:      eps,
	}
}

// VisitEpisodes 在持锁状态下顺序遍历全部已扫描条目，供轻量进度汇总避免整表切片拷贝
func (l *UploadLibrary) VisitEpisodes(fn func(ep EpisodeRow)) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, id := range l.orderedIDs {
		if ep, ok := l.episodes[id]; ok {
			fn(ep)
		}
	}
}

// TimingForRow 优先复用内存与 SQLite 缓存读取条目采集时间，避免手动质检提交时重复打开 .mcap 文件
func (l *UploadLibrary) TimingForRow(row EpisodeRow) (RecordingTiming, error) {
	if row.File == "" {
		return RecordingTiming{}, fmt.Errorf("缺少 MCAP 文件路径")
	}
	info, err := os.Stat(row.File)
	if err != nil {
		return RecordingTiming{}, err
	}
	return l.cachedTiming(row.UUID, row.File, info)
}

func uploadScanWorkers() int {
	n := runtime.NumCPU()
	if n < 4 {
		return 4
	}
	if n > 8 {
		return 8
	}
	return n
}

func (l *UploadLibrary) cachedTiming(episodeUUID, filePath string, info os.FileInfo) (RecordingTiming, error) {
	return l.cachedTimingWithIndex(episodeUUID, filePath, info, nil)
}

func (l *UploadLibrary) cachedTimingWithIndex(episodeUUID, filePath string, info os.FileInfo, timingIdx *statsdb.UploadTimingCacheIndex) (RecordingTiming, error) {
	id := fileIdentityString(info)
	l.mu.Lock()
	cached, ok := l.timingCache[filePath]
	l.mu.Unlock()
	if ok && cached.identity == id {
		return cached.timing, cached.err
	}

	if episodeUUID != "" {
		lookupReq := statsdb.UploadTimingLookupRequest{
			EpisodeID:   episodeUUID,
			FileName:    filepath.Base(filePath),
			FileSize:    info.Size(),
			FileMtimeNS: info.ModTime().UnixNano(),
		}
		var dbEntry statsdb.UploadTimingCacheEntry
		var found bool
		if timingIdx != nil {
			dbEntry, found = timingIdx.Lookup(lookupReq)
		} else if l.store != nil {
			dbEntry, found = l.store.LoadUploadTimingCache(lookupReq)
		}
		if found {
			timing := RecordingTiming{
				StartTimeNs:     dbEntry.StartTimeNs,
				EndTimeNs:       dbEntry.EndTimeNs,
				StartTimeUnix:   dbEntry.StartTimeUnix,
				EndTimeUnix:     dbEntry.EndTimeUnix,
				DurationSeconds: dbEntry.DurationSeconds,
				Source:          dbEntry.TimingSource,
			}
			l.putTimingCache(filePath, timingCacheEntry{identity: id, timing: timing})
			return timing, nil
		}
	}

	timing, err := ReadRecordingTiming(filePath)
	l.putTimingCache(filePath, timingCacheEntry{identity: id, timing: timing, err: err})
	return timing, err
}

func (l *UploadLibrary) putTimingCache(filePath string, entry timingCacheEntry) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.timingCache) >= timingCacheMaxEntries {
		// 仅淘汰约一半旧键，避免多盘大目录超过阈值时整表清空导致反复重读
		targetRemove := len(l.timingCache) / 2
		removed := 0
		for k := range l.timingCache {
			delete(l.timingCache, k)
			removed++
			if removed >= targetRemove {
				break
			}
		}
	}
	l.timingCache[filePath] = entry
}

// Scan 重新扫描所有已挂载的上传根目录与各自同级 fail_data，提取质检状态、上传回执与采集时长
func (l *UploadLibrary) Scan() (LibrarySnapshot, error) {
	return l.ScanWithProgress(nil)
}

// ScanWithProgress 重新扫描所有已挂载上传根目录并回调扫描进度
func (l *UploadLibrary) ScanWithProgress(onProgress ScanProgressFunc) (LibrarySnapshot, error) {
	return l.ScanWithContext(context.Background(), onProgress)
}

// ScanWithContext 按挂载磁盘分组扫描所有已挂载根目录：同一块物理磁盘内严格单线程顺序扫描，不同磁盘独立并行互不阻塞，单个目录扫完立即刷新快照
func (l *UploadLibrary) ScanWithContext(ctx context.Context, onProgress ScanProgressFunc) (LibrarySnapshot, error) {
	l.mu.Lock()
	roots := append([]*uploadRootState(nil), l.roots...)
	if len(roots) == 0 {
		l.mu.Unlock()
		return LibrarySnapshot{}, fmt.Errorf("请先选择数据根目录")
	}
	for _, r := range roots {
		r.diskKey, r.diskLabel = resolveDiskIdentity(r.path)
		r.scanning = true
	}
	l.rebuildLocked()
	l.mu.Unlock()

	// 按物理磁盘/盘符分组：同盘内多个目录严格串行顺序扫描，不同盘各自运行单条顺序扫描协程
	diskOrder := make([]string, 0, len(roots))
	diskGroups := make(map[string][]*uploadRootState, len(roots))
	for _, r := range roots {
		dk := r.diskKey
		if dk == "" {
			dk = "local"
		}
		if _, exists := diskGroups[dk]; !exists {
			diskOrder = append(diskOrder, dk)
		}
		diskGroups[dk] = append(diskGroups[dk], r)
	}

	agg := newScanProgressAggregator(roots, onProgress)
	agg.emitInitial()

	var wg sync.WaitGroup
	for _, dk := range diskOrder {
		group := diskGroups[dk]
		wg.Go(func() {
			for _, st := range group {
				if ctx != nil && ctx.Err() != nil {
					return
				}
				l.scanRootState(ctx, st, agg, true)
			}
		})
	}
	wg.Wait()

	if ctx != nil && ctx.Err() != nil {
		l.mu.Lock()
		for _, r := range roots {
			r.scanning = false
		}
		l.rebuildLocked()
		l.mu.Unlock()
		return l.Snapshot(), ctx.Err()
	}

	l.mu.Lock()
	l.rebuildLocked()
	l.mu.Unlock()
	return l.Snapshot(), nil
}

type rootScanTrack struct {
	diskKey  string
	scanned  int
	total    int
	phase    string
	done     bool
	errMsg   string
	lastTask string
}

const scanProgressEmitInterval = 120 * time.Millisecond

type scanProgressAggregator struct {
	mu             sync.Mutex
	onProgress     ScanProgressFunc
	totalRoots     int
	completedRoots int
	diskOrder      []string
	diskLabels     map[string]string
	diskRoots      map[string][]string
	diskActiveRoot map[string]string
	roots          map[string]*rootScanTrack
	lastTask       string
	lastEmit       time.Time
}

func newScanProgressAggregator(roots []*uploadRootState, onProgress ScanProgressFunc) *scanProgressAggregator {
	agg := &scanProgressAggregator{
		onProgress:     onProgress,
		totalRoots:     len(roots),
		diskOrder:      make([]string, 0, len(roots)),
		diskLabels:     make(map[string]string, len(roots)),
		diskRoots:      make(map[string][]string, len(roots)),
		diskActiveRoot: make(map[string]string, len(roots)),
		roots:          make(map[string]*rootScanTrack, len(roots)),
	}
	for _, r := range roots {
		dk := r.diskKey
		if dk == "" {
			dk = "local"
		}
		dl := r.diskLabel
		if dl == "" {
			dl = dk
		}
		if _, exists := agg.diskRoots[dk]; !exists {
			agg.diskOrder = append(agg.diskOrder, dk)
			agg.diskLabels[dk] = dl
			agg.diskActiveRoot[dk] = r.path
		}
		agg.diskRoots[dk] = append(agg.diskRoots[dk], r.path)
		agg.roots[r.path] = &rootScanTrack{
			diskKey: dk,
			phase:   "discovering",
		}
	}
	return agg
}

func (a *scanProgressAggregator) emitInitial() {
	if a == nil || a.onProgress == nil {
		return
	}
	a.mu.Lock()
	a.lastEmit = time.Now()
	snap := a.snapshotLocked()
	a.mu.Unlock()
	a.onProgress(snap)
}

func (a *scanProgressAggregator) updateRoot(rootPath, phase string, scanned, total int, currentTask string) {
	if a == nil || a.onProgress == nil {
		return
	}
	a.mu.Lock()
	tr, ok := a.roots[rootPath]
	phaseChanged := false
	if ok {
		phaseChanged = tr.phase != phase
		tr.phase = phase
		if scanned >= tr.scanned {
			tr.scanned = scanned
		}
		if total >= tr.total {
			tr.total = total
		}
		if currentTask != "" {
			tr.lastTask = currentTask
			a.lastTask = currentTask
		}
		a.diskActiveRoot[tr.diskKey] = rootPath
	}
	now := time.Now()
	forceEmit := phaseChanged || scanned <= 1 || (total > 0 && scanned >= total) || now.Sub(a.lastEmit) >= scanProgressEmitInterval
	if !forceEmit {
		a.mu.Unlock()
		return
	}
	a.lastEmit = now
	snap := a.snapshotLocked()
	a.mu.Unlock()
	a.onProgress(snap)
}

func (a *scanProgressAggregator) finishRoot(rootPath string, scanned, total int, errMsg string) {
	if a == nil || a.onProgress == nil {
		return
	}
	a.mu.Lock()
	tr, ok := a.roots[rootPath]
	if ok && !tr.done {
		tr.done = true
		tr.errMsg = errMsg
		if scanned >= tr.scanned {
			tr.scanned = scanned
		}
		if total >= tr.total {
			tr.total = total
		}
		if errMsg != "" {
			tr.phase = "error"
		} else {
			tr.phase = "done"
		}
		a.completedRoots++
	}
	a.lastEmit = time.Now()
	snap := a.snapshotLocked()
	a.mu.Unlock()
	a.onProgress(snap)
}

func (a *scanProgressAggregator) snapshotLocked() UploadScanProgress {
	var totalScanned, totalFound int
	anyReading := false
	disks := make([]UploadDiskScanProgress, 0, len(a.diskOrder))

	for _, dk := range a.diskOrder {
		rPaths := a.diskRoots[dk]
		var dScanned, dTotal int
		allDone := true
		anyErr := false
		diskPhase := "discovering"
		diskTask := ""
		activeRoot := a.diskActiveRoot[dk]

		for _, rp := range rPaths {
			tr := a.roots[rp]
			if tr == nil {
				continue
			}
			dScanned += tr.scanned
			dTotal += tr.total
			if !tr.done {
				allDone = false
				activeRoot = rp
				if tr.phase == "reading" {
					diskPhase = "reading"
					anyReading = true
				}
				if tr.lastTask != "" {
					diskTask = tr.lastTask
				}
			} else if tr.errMsg != "" {
				anyErr = true
			}
		}
		if allDone {
			if anyErr && dTotal == 0 {
				diskPhase = "error"
			} else {
				diskPhase = "done"
			}
		}

		totalScanned += dScanned
		totalFound += dTotal
		disks = append(disks, UploadDiskScanProgress{
			DiskKey:      dk,
			DiskLabel:    a.diskLabels[dk],
			Root:         activeRoot,
			Phase:        diskPhase,
			ScannedCount: dScanned,
			TotalCount:   dTotal,
			CurrentTask:  diskTask,
			Done:         allDone,
		})
	}

	phase := "discovering"
	if anyReading || (a.completedRoots > 0 && totalFound > 0) {
		phase = "reading"
	}
	return UploadScanProgress{
		Active:         true,
		Phase:          phase,
		ScannedCount:   totalScanned,
		TotalCount:     totalFound,
		CurrentTask:    a.lastTask,
		CompletedRoots: a.completedRoots,
		TotalRoots:     a.totalRoots,
		Disks:          disks,
	}
}

type scanEpisodeWork struct {
	relID            string
	taskName         string
	uuid             string
	dir              string
	files            []string
	finInfo          os.FileInfo
	totalSize        int64
	isFail           bool
	hasPassMarker    bool
	passMarkerInfo   os.FileInfo
	hasFailMarker    bool
	failMarkerInfo   os.FileInfo
	hasUploadReceipt bool
	hasQCRecord      bool
}

func validateMarkerFromScan(dir, name string, info os.FileInfo) (bool, error) {
	if info == nil {
		return markerExistsEmpty(dir, name)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return false, fmt.Errorf("%s 不是普通文件，不能覆盖", name)
	}
	if info.Size() != 0 {
		return false, fmt.Errorf("质检标记 %s 必须为空文件，请检查数据目录", name)
	}
	return true, nil
}

func readEpisodeStatusFromScan(item scanEpisodeWork) (string, error) {
	if item.hasFailMarker {
		if ok, err := validateMarkerFromScan(item.dir, failMarkerFile, item.failMarkerInfo); err != nil {
			return "", err
		} else if ok {
			return "fail", nil
		}
	}
	if item.hasPassMarker {
		if ok, err := validateMarkerFromScan(item.dir, passMarkerFile, item.passMarkerInfo); err != nil {
			return "", err
		} else if ok {
			return "pass", nil
		}
	}
	if !item.hasQCRecord {
		return "pending", nil
	}
	return ReadEpisodeStatus(item.dir, "pending")
}

func readQCRecordInspectionTimes(dir string) (startedAt, endedAt string) {
	raw, err := os.ReadFile(filepath.Join(dir, qcRecordFile))
	if err != nil || len(raw) == 0 {
		return "", ""
	}
	var doc struct {
		InspectionStartedAt string  `json:"inspection_started_at"`
		InspectionEndedAt   *string `json:"inspection_ended_at"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return "", ""
	}
	startedAt = strings.TrimSpace(doc.InspectionStartedAt)
	if doc.InspectionEndedAt != nil {
		endedAt = strings.TrimSpace(*doc.InspectionEndedAt)
	}
	return startedAt, endedAt
}

// scanRootState 单协程顺序扫描单个挂载目录及其同级 fail_data，将结果写入该目录状态（单盘异常不影响其他盘）；返回是否完整扫完（未取消）
func (l *UploadLibrary) scanRootState(ctx context.Context, state *uploadRootState, agg *scanProgressAggregator, rebuildOnDone bool) bool {
	root := state.path
	failRoot := state.failRoot

	commitError := func(msg string) bool {
		l.mu.Lock()
		state.errMsg = msg
		state.scanning = false
		state.episodes = make(map[string]EpisodeRow)
		state.orderedIDs = nil
		state.warnings = nil
		if rebuildOnDone {
			l.rebuildLocked()
		}
		l.mu.Unlock()
		if agg != nil {
			agg.finishRoot(root, 0, 0, msg)
		}
		return true
	}

	if ctx != nil && ctx.Err() != nil {
		return false
	}

	realRoot, err := filepath.EvalSymlinks(root)
	if err != nil {
		return commitError(formatRootAccessError(err))
	}
	info, err := os.Stat(realRoot)
	if err != nil || !info.IsDir() {
		return commitError("目录不可用，请检查硬盘连接")
	}

	taskEntries, err := os.ReadDir(root)
	if err != nil {
		return commitError(formatRootAccessError(err))
	}
	sort.Slice(taskEntries, func(i, j int) bool {
		return taskEntries[i].Name() < taskEntries[j].Name()
	})

	episodes := make(map[string]EpisodeRow)
	var warnings []string
	var work []scanEpisodeWork
	seenWork := make(map[string]bool)

	// 阶段 1：并发枚举各任务目录下的 UUID 资产目录（保留任意嵌套深度与确定性顺序，充分利用 SSD 并发队列）
	type discoverCandidate struct {
		name string
		dir  string
	}
	type discoverResult struct {
		assets episodeScanAssets
		err    error
	}
	enumerateCandidates := func(cands []discoverCandidate) ([]discoverResult, bool) {
		res := make([]discoverResult, len(cands))
		if len(cands) == 0 {
			return res, true
		}
		wCount := uploadScanWorkers()
		if wCount > len(cands) {
			wCount = len(cands)
		}
		if wCount <= 1 {
			for i, c := range cands {
				if ctx != nil && ctx.Err() != nil {
					return nil, false
				}
				res[i].err = enumerateEpisodeAssetsCtx(ctx, c.dir, &res[i].assets)
			}
		} else {
			var nextIdx atomic.Int64
			var wg sync.WaitGroup
			wg.Add(wCount)
			for w := 0; w < wCount; w++ {
				go func() {
					defer wg.Done()
					for {
						if ctx != nil && ctx.Err() != nil {
							return
						}
						i := int(nextIdx.Add(1) - 1)
						if i >= len(cands) {
							return
						}
						res[i].err = enumerateEpisodeAssetsCtx(ctx, cands[i].dir, &res[i].assets)
					}
				}()
			}
			wg.Wait()
		}
		if ctx != nil && ctx.Err() != nil {
			return nil, false
		}
		return res, true
	}

	for _, taskEntry := range taskEntries {
		if ctx != nil && ctx.Err() != nil {
			return false
		}
		taskName := taskEntry.Name()
		if isIgnoredUploadDir(taskName) {
			continue
		}
		taskDir := filepath.Join(root, taskName)
		tMode, ok := entryModeType(taskEntry, taskDir)
		if !ok || tMode&os.ModeSymlink != 0 || !tMode.IsDir() {
			continue
		}

		epEntries, rerr := os.ReadDir(taskDir)
		if rerr != nil {
			warnings = append(warnings, fmt.Sprintf("扫描任务目录 %s 失败: %v", taskName, rerr))
			continue
		}
		sort.Slice(epEntries, func(i, j int) bool {
			return epEntries[i].Name() < epEntries[j].Name()
		})

		cands := make([]discoverCandidate, 0, len(epEntries))
		for _, epEntry := range epEntries {
			if ctx != nil && ctx.Err() != nil {
				return false
			}
			epName := epEntry.Name()
			if isIgnoredUploadDir(epName) {
				continue
			}
			epFull := filepath.Join(taskDir, epName)
			eMode, eok := entryModeType(epEntry, epFull)
			if !eok || eMode&os.ModeSymlink != 0 {
				continue
			}
			if !eMode.IsDir() {
				if eMode.IsRegular() && isFinMcapName(epName) {
					warnings = append(warnings, fmt.Sprintf("%s 下的 %s 未位于 UUID 子目录，已跳过。", taskName, epName))
				}
				continue
			}
			cands = append(cands, discoverCandidate{name: epName, dir: epFull})
		}

		assetResults, ok := enumerateCandidates(cands)
		if !ok {
			return false
		}
		for i, c := range cands {
			if assetResults[i].err != nil {
				warnings = append(warnings, fmt.Sprintf("扫描任务目录 %s/%s 失败: %v", taskName, c.name, assetResults[i].err))
				continue
			}
			assets := assetResults[i].assets
			if len(assets.finals) == 0 {
				continue
			}
			sort.Strings(assets.finals)
			relID := taskName + "/" + c.name
			seenWork[relID] = true
			work = append(work, scanEpisodeWork{
				relID:            relID,
				taskName:         taskName,
				uuid:             c.name,
				dir:              c.dir,
				files:            assets.finals,
				finInfo:          assets.finInfos[assets.finals[0]],
				totalSize:        assets.totalSize,
				isFail:           false,
				hasPassMarker:    assets.hasPassMarker,
				passMarkerInfo:   assets.passMarkerInfo,
				hasFailMarker:    assets.hasFailMarker,
				failMarkerInfo:   assets.failMarkerInfo,
				hasUploadReceipt: assets.hasUploadReceipt,
				hasQCRecord:      assets.hasQCRecord,
			})
		}
		if agg != nil {
			agg.updateRoot(root, "discovering", 0, len(work), taskName)
		}
	}

	// 扫描同级 fail_data 中的不合格归档目录，保持统计与界面完整展示
	if failInfo, err := os.Stat(failRoot); err == nil && failInfo.IsDir() {
		if failTasks, rerr := os.ReadDir(failRoot); rerr == nil {
			sort.Slice(failTasks, func(i, j int) bool {
				return failTasks[i].Name() < failTasks[j].Name()
			})
			for _, ft := range failTasks {
				if ctx != nil && ctx.Err() != nil {
					return false
				}
				ftName := ft.Name()
				if isIgnoredUploadDir(ftName) {
					continue
				}
				ftDir := filepath.Join(failRoot, ftName)
				ftMode, ftOK := entryModeType(ft, ftDir)
				if !ftOK || ftMode&os.ModeSymlink != 0 || !ftMode.IsDir() {
					continue
				}
				epEntries, _ := os.ReadDir(ftDir)
				sort.Slice(epEntries, func(i, j int) bool {
					return epEntries[i].Name() < epEntries[j].Name()
				})
				failCands := make([]discoverCandidate, 0, len(epEntries))
				for _, ep := range epEntries {
					if ctx != nil && ctx.Err() != nil {
						return false
					}
					epName := ep.Name()
					if isIgnoredUploadDir(epName) {
						continue
					}
					epDir := filepath.Join(ftDir, epName)
					epMode, epOK := entryModeType(ep, epDir)
					if !epOK || epMode&os.ModeSymlink != 0 || !epMode.IsDir() {
						continue
					}
					relID := ftName + "/" + epName
					if seenWork[relID] {
						warnings = append(warnings, fmt.Sprintf("原目录与 fail_data 同时存在 %s，请核对，归档未合并。", relID))
						continue
					}
					failCands = append(failCands, discoverCandidate{name: epName, dir: epDir})
				}
				failResults, ok := enumerateCandidates(failCands)
				if !ok {
					return false
				}
				for i, c := range failCands {
					assets := failResults[i].assets
					if len(assets.finals) == 0 {
						continue
					}
					sort.Strings(assets.finals)
					relID := ftName + "/" + c.name
					seenWork[relID] = true
					work = append(work, scanEpisodeWork{
						relID:       relID,
						taskName:    ftName,
						uuid:        c.name,
						dir:         c.dir,
						files:       assets.finals,
						finInfo:     assets.finInfos[assets.finals[0]],
						totalSize:   assets.totalSize,
						isFail:      true,
						hasQCRecord: assets.hasQCRecord,
					})
				}
				if agg != nil {
					agg.updateRoot(root, "discovering", 0, len(work), ftName)
				}
			}
		}
	}

	// 阶段 2：批量预加载 SQLite 时长缓存并按 SSD 适度并发读取质检标记、回执与 MCAP 时长，保持结果有序与进度实时更新
	totalWork := len(work)
	if agg != nil {
		agg.updateRoot(root, "reading", 0, totalWork, "")
	}

	var timingIdx *statsdb.UploadTimingCacheIndex
	if l.store != nil && totalWork > 0 {
		if idxLoaded, idxErr := l.store.LoadUploadTimingCacheIndex(); idxErr == nil {
			timingIdx = idxLoaded
		}
	}

	rows := make([]EpisodeRow, totalWork)
	rowValid := make([]bool, totalWork)
	scanOne := func(idx int) {
		item := work[idx]
		file := item.files[0]
		fInfo := item.finInfo
		if fInfo == nil {
			var serr error
			fInfo, serr = os.Stat(file)
			if serr != nil {
				return
			}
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
			if st, rerr := readEpisodeStatusFromScan(item); rerr != nil {
				stateErr = fmt.Sprintf("质检标记读取失败：%v", rerr)
			} else {
				status = st
				if status == "pass" && item.hasUploadReceipt {
					if rec, recErr := readUploadReceiptWithInfo(item.dir, file, fInfo); recErr == nil && rec != nil {
						uploaded = true
					}
				}
			}
			if len(item.files) != 1 {
				stateErr = fmt.Sprintf("此 UUID 目录内有 %d 个 FIN.mcap，请先整理为唯一文件。", len(item.files))
			}
			relFile, _ = filepath.Rel(root, file)
		}

		var inspectionStartedAt, inspectionEndedAt string
		if item.hasQCRecord {
			inspectionStartedAt, inspectionEndedAt = readQCRecordInspectionTimes(item.dir)
		}

		timing, tErr := l.cachedTimingWithIndex(item.uuid, file, fInfo, timingIdx)
		var durSec float64
		var startUnix, endUnix string
		if tErr == nil {
			durSec = timing.DurationSeconds
			startUnix = timing.StartTimeUnix
			endUnix = timing.EndTimeUnix
		}
		displaySize := item.totalSize
		if displaySize <= 0 {
			displaySize = fInfo.Size()
		}
		rows[idx] = EpisodeRow{
			ID:                  item.relID,
			Root:                root,
			Task:                item.taskName,
			UUID:                item.uuid,
			RelativeDirectory:   item.relID,
			Directory:           item.dir,
			FileName:            filepath.Base(file),
			RelativeFile:        filepath.ToSlash(relFile),
			File:                file,
			Size:                displaySize,
			MtimeMs:             float64(fInfo.ModTime().UnixNano()) / 1e6,
			Status:              status,
			Uploaded:            uploaded,
			DurationSeconds:     durSec,
			InspectionStartedAt: inspectionStartedAt,
			InspectionEndedAt:   inspectionEndedAt,
			StartTimeUnix:       startUnix,
			EndTimeUnix:         endUnix,
			Error:               stateErr,
		}
		rowValid[idx] = true
	}

	workers := uploadScanWorkers()
	if workers > totalWork {
		workers = totalWork
	}
	if workers <= 1 {
		for idx := range work {
			if ctx != nil && ctx.Err() != nil {
				return false
			}
			scanOne(idx)
			if agg != nil {
				agg.updateRoot(root, "reading", idx+1, totalWork, work[idx].taskName)
			}
		}
	} else {
		var nextIdx atomic.Int64
		var doneCount atomic.Int64
		var wg sync.WaitGroup
		wg.Add(workers)
		for w := 0; w < workers; w++ {
			go func() {
				defer wg.Done()
				for {
					if ctx != nil && ctx.Err() != nil {
						return
					}
					idx := int(nextIdx.Add(1) - 1)
					if idx >= totalWork {
						return
					}
					scanOne(idx)
					done := int(doneCount.Add(1))
					if agg != nil {
						agg.updateRoot(root, "reading", done, totalWork, work[idx].taskName)
					}
				}
			}()
		}
		wg.Wait()
	}

	if ctx != nil && ctx.Err() != nil {
		return false
	}
	for idx := range rows {
		if rowValid[idx] {
			episodes[rows[idx].ID] = rows[idx]
		}
	}

	orderedIDs := make([]string, 0, len(episodes))
	for id := range episodes {
		orderedIDs = append(orderedIDs, id)
	}
	sort.Strings(orderedIDs)

	l.mu.Lock()
	state.errMsg = ""
	state.scanning = false
	state.episodes = episodes
	state.orderedIDs = orderedIDs
	state.warnings = warnings
	if rebuildOnDone {
		l.rebuildLocked()
	}
	l.mu.Unlock()
	if agg != nil {
		agg.finishRoot(root, totalWork, totalWork, "")
	}
	return true
}

func rootBaseName(rootPath string) string {
	name := filepath.Base(rootPath)
	if name == "" || name == "." || name == string(os.PathSeparator) {
		return rootPath
	}
	return name
}

// rebuildLocked 按目录挂载顺序合并所有目录条目，对跨盘重复 task/uuid 去重（先挂载目录优先），并为同名多盘目录生成带盘符区分的名称
func (l *UploadLibrary) rebuildLocked() {
	merged := make(map[string]EpisodeRow)
	var warnings []string
	dirs := make([]UploadDirectorySummary, 0, len(l.roots))

	baseCount := make(map[string]int, len(l.roots))
	diskBaseCount := make(map[string]int, len(l.roots))
	for _, r := range l.roots {
		if r.diskKey == "" {
			r.diskKey, r.diskLabel = resolveDiskIdentity(r.path)
		}
		base := rootBaseName(r.path)
		baseCount[strings.ToLower(base)]++
		if r.diskLabel != "" {
			diskBaseCount[strings.ToLower(r.diskLabel+"/"+base)]++
		}
	}

	for _, r := range l.roots {
		base := rootBaseName(r.path)
		name := base
		if baseCount[strings.ToLower(base)] > 1 {
			if r.diskLabel != "" && !strings.EqualFold(r.diskLabel, base) {
				cand := r.diskLabel + "/" + base
				if diskBaseCount[strings.ToLower(cand)] > 1 {
					parent := filepath.Base(filepath.Dir(r.path))
					if parent != "" && parent != "." && parent != string(os.PathSeparator) && !strings.EqualFold(parent, r.diskLabel) {
						name = r.diskLabel + "/" + parent + "/" + base
					} else {
						name = r.path
					}
				} else {
					name = cand
				}
			} else {
				name = r.path
			}
		}
		summary := UploadDirectorySummary{
			Path:      r.path,
			Name:      name,
			DiskKey:   r.diskKey,
			DiskLabel: r.diskLabel,
			Scanning:  r.scanning,
			Error:     r.errMsg,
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
	l.version++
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

	l.mutateEpisode(row.ID, func(cur *EpisodeRow) bool {
		if cur.Uploaded {
			return false
		}
		cur.Uploaded = true
		return true
	})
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
	l.mutateEpisode(row.ID, func(cur *EpisodeRow) bool {
		if cur.Status == "pass" {
			return false
		}
		cur.Status = "pass"
		return true
	})
	return nil
}

// ApplyCloudStatus 按云端恢复记录同步更新内存中的质检状态
func (l *UploadLibrary) ApplyCloudStatus(id, status string) {
	if status != "pass" && status != "fail" && status != "pending" {
		return
	}
	l.mutateEpisode(id, func(cur *EpisodeRow) bool {
		nextUploaded := cur.Uploaded
		if status != "pass" {
			nextUploaded = false
		}
		if cur.Status == status && cur.Uploaded == nextUploaded {
			return false
		}
		cur.Status = status
		cur.Uploaded = nextUploaded
		return true
	})
}

// Review 执行手动质检标记（pass / fail），不合格时对齐 exe 原子归档至同级 fail_data，从 fail_data 改为合格时自动移回原目录
func (l *UploadLibrary) Review(id, status string) (EpisodeRow, error) {
	if status != "pass" && status != "fail" {
		return EpisodeRow{}, fmt.Errorf("无效的质检结果：%s", status)
	}
	row, err := l.Locate(id)
	if err != nil {
		return EpisodeRow{}, err
	}
	root, failRoot, err := l.rootsForRow(row)
	if err != nil {
		return EpisodeRow{}, err
	}
	inFail := failRoot != "" && isDirInside(failRoot, row.Directory)
	prevStatus := row.Status
	targetDir := row.Directory
	targetBase := root
	if inFail {
		targetBase = failRoot
	}

	if status == "fail" {
		if !inFail {
			dest := filepath.Join(failRoot, filepath.FromSlash(row.RelativeDirectory))
			if !isDirInside(failRoot, dest) {
				return EpisodeRow{}, fmt.Errorf("归档目标目录不合法")
			}
			if _, statErr := os.Lstat(dest); statErr == nil {
				return EpisodeRow{}, fmt.Errorf("归档目标已存在，未覆盖任何数据：%s", dest)
			}
			if mkErr := os.MkdirAll(filepath.Dir(dest), 0o755); mkErr != nil {
				return EpisodeRow{}, fmt.Errorf("创建不合格归档目录失败：%w", mkErr)
			}
			lockPath := dest + ".qc-moving"
			lockFile, lockErr := os.OpenFile(lockPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
			if lockErr != nil {
				return EpisodeRow{}, fmt.Errorf("目标目录正在被操作或存在中断锁：%s", lockPath)
			}
			_ = lockFile.Close()
			defer os.Remove(lockPath)

			if err := WriteEpisodeStatus(row.Directory, "fail"); err != nil {
				return EpisodeRow{}, err
			}
			if renErr := os.Rename(row.Directory, dest); renErr != nil {
				_ = RestoreEpisodeStatus(row.Directory, prevStatus)
				return EpisodeRow{}, fmt.Errorf("移动至 fail_data 失败，数据仍保留在原处：%w", renErr)
			}
			targetDir = dest
			targetBase = failRoot
		} else {
			if err := WriteEpisodeStatus(row.Directory, "fail"); err != nil {
				return EpisodeRow{}, err
			}
		}
	} else {
		if inFail {
			dest := filepath.Join(root, filepath.FromSlash(row.RelativeDirectory))
			if !isDirInside(root, dest) {
				return EpisodeRow{}, fmt.Errorf("原目录路径不合法")
			}
			if _, statErr := os.Lstat(dest); statErr == nil {
				return EpisodeRow{}, fmt.Errorf("原目录已存在同名数据，未覆盖：%s", dest)
			}
			if mkErr := os.MkdirAll(filepath.Dir(dest), 0o755); mkErr != nil {
				return EpisodeRow{}, fmt.Errorf("创建原任务目录失败：%w", mkErr)
			}
			if renErr := os.Rename(row.Directory, dest); renErr != nil {
				return EpisodeRow{}, fmt.Errorf("从 fail_data 移回原目录失败：%w", renErr)
			}
			targetDir = dest
			targetBase = root
		}
		if err := WriteEpisodeStatus(targetDir, "pass"); err != nil {
			return EpisodeRow{}, err
		}
	}

	relInEp, relErr := filepath.Rel(row.Directory, row.File)
	if relErr != nil || relInEp == "" || strings.HasPrefix(relInEp, "..") {
		relInEp = row.FileName
	}
	newFile := filepath.Join(targetDir, relInEp)
	newRelFile := row.RelativeFile
	if rf, err := filepath.Rel(targetBase, newFile); err == nil {
		newRelFile = filepath.ToSlash(rf)
	}

	if newFile != row.File {
		l.migrateTimingCacheKey(row.File, newFile)
	}

	var updated EpisodeRow
	l.mutateEpisode(row.ID, func(cur *EpisodeRow) bool {
		cur.Status = status
		cur.Directory = targetDir
		cur.File = newFile
		cur.RelativeFile = newRelFile
		if status != "pass" {
			cur.Uploaded = false
		}
		updated = *cur
		return true
	})
	if updated.ID == "" {
		row.Status = status
		row.Directory = targetDir
		row.File = newFile
		row.RelativeFile = newRelFile
		if status != "pass" {
			row.Uploaded = false
		}
		updated = row
	}
	return updated, nil
}

// ReopenToPending 将未上传条目的质检状态重置为 pending（若位于 fail_data 则移回原目录）
func (l *UploadLibrary) ReopenToPending(id string) (EpisodeRow, error) {
	row, err := l.Locate(id)
	if err != nil {
		return EpisodeRow{}, err
	}
	root, failRoot, err := l.rootsForRow(row)
	if err != nil {
		return EpisodeRow{}, err
	}
	targetDir := row.Directory
	if failRoot != "" && isDirInside(failRoot, row.Directory) {
		dest := filepath.Join(root, filepath.FromSlash(row.RelativeDirectory))
		if !isDirInside(root, dest) {
			return EpisodeRow{}, fmt.Errorf("原目录路径不合法")
		}
		if _, statErr := os.Lstat(dest); statErr == nil {
			return EpisodeRow{}, fmt.Errorf("原目录已存在同名数据，已保留两份数据，请先核对：%s", dest)
		}
		if mkErr := os.MkdirAll(filepath.Dir(dest), 0o755); mkErr != nil {
			return EpisodeRow{}, fmt.Errorf("创建原任务目录失败：%w", mkErr)
		}
		if renErr := os.Rename(row.Directory, dest); renErr != nil {
			return EpisodeRow{}, fmt.Errorf("从 fail_data 移回原目录失败：%w", renErr)
		}
		targetDir = dest
	}
	if err := RestoreEpisodeStatus(targetDir, "pending"); err != nil {
		return EpisodeRow{}, err
	}

	relInEp, relErr := filepath.Rel(row.Directory, row.File)
	if relErr != nil || relInEp == "" || strings.HasPrefix(relInEp, "..") {
		relInEp = row.FileName
	}
	newFile := filepath.Join(targetDir, relInEp)
	newRelFile := row.RelativeFile
	if rf, err := filepath.Rel(root, newFile); err == nil {
		newRelFile = filepath.ToSlash(rf)
	}

	if newFile != row.File {
		l.migrateTimingCacheKey(row.File, newFile)
	}

	var updated EpisodeRow
	l.mutateEpisode(row.ID, func(cur *EpisodeRow) bool {
		cur.Status = "pending"
		cur.Uploaded = false
		cur.Directory = targetDir
		cur.File = newFile
		cur.RelativeFile = newRelFile
		updated = *cur
		return true
	})
	if updated.ID == "" {
		row.Status = "pending"
		row.Uploaded = false
		row.Directory = targetDir
		row.File = newFile
		row.RelativeFile = newRelFile
		updated = row
	}
	return updated, nil
}

func (l *UploadLibrary) migrateTimingCacheKey(oldPath, newPath string) {
	if oldPath == "" || newPath == "" || oldPath == newPath {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if cached, ok := l.timingCache[oldPath]; ok {
		l.timingCache[newPath] = cached
		delete(l.timingCache, oldPath)
	}
}

func (l *UploadLibrary) rootsForRow(row EpisodeRow) (string, string, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if r := l.findRootLocked(row.Root); r != nil {
		return r.path, r.failRoot, nil
	}
	if len(l.roots) > 0 {
		return l.roots[0].path, l.roots[0].failRoot, nil
	}
	return "", "", fmt.Errorf("尚未挂载采集根目录")
}
