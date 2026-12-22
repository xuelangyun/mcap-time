package qcmedia

import (
	"container/list"
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	defaultMP4MaxEntries   = 16         // 紧凑工作集：当前 4 路 + 预热 4 路 + 撤销/转码冗余 8 路，不囤积已检历史视频
	defaultMP4MaxBytes     = 384 << 20  // 无法识别物理内存或低内存机器的保底上限（384 MiB）
	maxAutoMP4CacheBytes   = 1536 << 20 // 自动缩放上限（1.5 GiB），避免常驻数 GB 已检历史数据挤压系统页缓存
	minManualMP4CacheBytes = 64 << 20   // 环境变量手动覆写下限（64 MiB）
	maxManualMP4CacheBytes = 4 << 30    // 环境变量手动覆写上限（4 GiB）
	cacheBytesEnvName      = "MCAP_QC_CACHE_MB"
	defaultProbeMaxEntries = 256 // 轻量探测元数据缓存上限
	defaultPrefetchWorkers = 2   // SSD 场景下 2 路后台预热兼顾吞吐与前台流畅度
	defaultSingleflightTTL = 3 * time.Minute
)

// Config 定义同时质检媒体 I/O 协调器的资源预算与并发参数
type Config struct {
	MP4MaxEntries   int   // MP4 内存缓存最大条目数
	MP4MaxBytes     int64 // MP4 内存缓存总字节上限
	ProbeMaxEntries int   // 探测元数据缓存最大条目数
	PrefetchWorkers int   // 后台预热最大并发数（SSD 默认 2）
}

// computeMP4Budget 根据物理总内存计算 MP4 缓存字节上限与条目上限：
// 按物理内存 1/16（6.25%）缩放并钳制在 [384 MiB, 1.5 GiB]（16 GiB 机 = 1 GiB），
// 同时固定紧凑条目上限（16 条），保证大体积/转码视频不互相挤出且不囤积已检完的历史视频。
func computeMP4Budget(totalPhysBytes uint64) (int64, int) {
	if totalPhysBytes == 0 {
		return defaultMP4MaxBytes, defaultMP4MaxEntries
	}
	maxBytes := int64(totalPhysBytes / 16)
	if maxBytes < defaultMP4MaxBytes {
		maxBytes = defaultMP4MaxBytes
	}
	if maxBytes > maxAutoMP4CacheBytes {
		maxBytes = maxAutoMP4CacheBytes
	}
	maxBytes = alignDownMiB(maxBytes)
	return maxBytes, defaultMP4MaxEntries
}

func alignDownMiB(bytes int64) int64 {
	const mib = 1 << 20
	if bytes < mib {
		return bytes
	}
	return (bytes / mib) * mib
}

func parseEnvCacheBytes(raw string) (int64, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return 0, false
	}
	mb, err := strconv.ParseInt(trimmed, 10, 64)
	if err != nil || mb <= 0 {
		return 0, false
	}
	bytes := mb << 20
	if bytes < minManualMP4CacheBytes {
		bytes = minManualMP4CacheBytes
	}
	if bytes > maxManualMP4CacheBytes {
		bytes = maxManualMP4CacheBytes
	}
	return bytes, true
}

// DefaultConfig 返回面向 SSD 多路同时质检的默认配置，按物理总内存适度调整缓存字节上限，
// 并支持通过环境变量 MCAP_QC_CACHE_MB 手动覆写（单位 MiB）。
func DefaultConfig() Config {
	maxBytes, maxEntries := computeMP4Budget(detectSystemMemoryBytes())
	if override, ok := parseEnvCacheBytes(os.Getenv(cacheBytesEnvName)); ok {
		maxBytes = override
	}
	return Config{
		MP4MaxEntries:   maxEntries,
		MP4MaxBytes:     maxBytes,
		ProbeMaxEntries: defaultProbeMaxEntries,
		PrefetchWorkers: defaultPrefetchWorkers,
	}
}

// ProbeKey 唯一标识一次 MCAP 视频探测请求
type ProbeKey struct {
	FilePath     string
	ModNano      int64
	FileSize     int64
	RequestTopic string
}

// ProbeMeta 为缓存的视频探测元数据，避免同文件二次开盘探测
type ProbeMeta struct {
	Mode            string
	Topic           string
	Schema          string
	Encoding        string
	Codec           string
	FFmpegAvailable bool
}

// MP4Key 唯一标识单个 MCAP Topic 的封装 MP4 缓存项
type MP4Key struct {
	FilePath  string
	ModNano   int64
	FileSize  int64
	Topic     string
	Transcode string
}

// PrefetchItem 描述单个待预热的左眼视频条目
type PrefetchItem struct {
	FilePath  string
	Topic     string
	Transcode string
}

type mp4Entry struct {
	key     MP4Key
	data    []byte
	modTime time.Time
}

type probeEntry struct {
	key  ProbeKey
	meta ProbeMeta
}

type inflightMP4 struct {
	done         chan struct{}
	cancel       context.CancelFunc
	prefetchOnly bool
	data         []byte
	modTime      time.Time
	err          error
}

// Coordinator 独立管理同时质检的媒体缓存、单飞去重（Singleflight）与下一批 SSD 后台预热。
// 不依赖 scanner / uploader / statsdb，保持低耦合。
type Coordinator struct {
	cfg Config

	mp4Mu    sync.Mutex
	mp4List  *list.List
	mp4Items map[MP4Key]*list.Element
	mp4Bytes int64

	probeMu    sync.Mutex
	probeList  *list.List
	probeItems map[ProbeKey]*list.Element

	sfMu       sync.Mutex
	sfInflight map[MP4Key]*inflightMP4

	fgMu     sync.Mutex
	fgActive int
	fgIdleCh chan struct{}

	prefetchMu     sync.Mutex
	prefetchCancel context.CancelFunc
	prefetchSeq    uint64
}

// NewCoordinator 创建独立的质检媒体 I/O 协调器
func NewCoordinator(cfg Config) *Coordinator {
	if cfg.MP4MaxEntries <= 0 {
		cfg.MP4MaxEntries = defaultMP4MaxEntries
	}
	if cfg.MP4MaxBytes <= 0 {
		cfg.MP4MaxBytes = defaultMP4MaxBytes
	}
	if cfg.ProbeMaxEntries <= 0 {
		cfg.ProbeMaxEntries = defaultProbeMaxEntries
	}
	if cfg.PrefetchWorkers <= 0 {
		cfg.PrefetchWorkers = defaultPrefetchWorkers
	}
	return &Coordinator{
		cfg:        cfg,
		mp4List:    list.New(),
		mp4Items:   make(map[MP4Key]*list.Element, cfg.MP4MaxEntries),
		probeList:  list.New(),
		probeItems: make(map[ProbeKey]*list.Element, cfg.ProbeMaxEntries),
		sfInflight: make(map[MP4Key]*inflightMP4),
	}
}

// Config 返回当前协调器生效的只读配置（便于日志输出或状态展示）
func (c *Coordinator) Config() Config {
	return c.cfg
}

// GetProbe 从内存查询探测元数据缓存（命中后零磁盘 I/O）
func (c *Coordinator) GetProbe(key ProbeKey) (ProbeMeta, bool) {
	c.probeMu.Lock()
	defer c.probeMu.Unlock()
	if elem, ok := c.probeItems[key]; ok {
		c.probeList.MoveToFront(elem)
		return elem.Value.(*probeEntry).meta, true
	}
	return ProbeMeta{}, false
}

// PutProbe 写入探测元数据缓存
func (c *Coordinator) PutProbe(key ProbeKey, meta ProbeMeta) {
	c.probeMu.Lock()
	defer c.probeMu.Unlock()
	if elem, ok := c.probeItems[key]; ok {
		c.probeList.MoveToFront(elem)
		elem.Value.(*probeEntry).meta = meta
		return
	}
	elem := c.probeList.PushFront(&probeEntry{key: key, meta: meta})
	c.probeItems[key] = elem
	for c.probeList.Len() > c.cfg.ProbeMaxEntries {
		tail := c.probeList.Back()
		if tail == nil {
			break
		}
		c.probeList.Remove(tail)
		delete(c.probeItems, tail.Value.(*probeEntry).key)
	}
}

// GetMP4 从内存查询 MP4 缓存并刷新 LRU 位置
func (c *Coordinator) GetMP4(key MP4Key) ([]byte, time.Time, bool) {
	c.mp4Mu.Lock()
	defer c.mp4Mu.Unlock()
	if elem, ok := c.mp4Items[key]; ok {
		c.mp4List.MoveToFront(elem)
		entry := elem.Value.(*mp4Entry)
		return entry.data, entry.modTime, true
	}
	return nil, time.Time{}, false
}

// PutMP4 写入 MP4 缓存并按条目数与字节上限淘汰最久未用项
func (c *Coordinator) PutMP4(key MP4Key, data []byte, modTime time.Time) {
	if int64(len(data)) > c.cfg.MP4MaxBytes {
		return
	}
	c.mp4Mu.Lock()
	defer c.mp4Mu.Unlock()
	if elem, ok := c.mp4Items[key]; ok {
		c.mp4List.MoveToFront(elem)
		entry := elem.Value.(*mp4Entry)
		c.mp4Bytes -= int64(len(entry.data))
		entry.data = data
		entry.modTime = modTime
		c.mp4Bytes += int64(len(data))
	} else {
		elem := c.mp4List.PushFront(&mp4Entry{key: key, data: data, modTime: modTime})
		c.mp4Items[key] = elem
		c.mp4Bytes += int64(len(data))
	}
	for c.mp4List.Len() > c.cfg.MP4MaxEntries || c.mp4Bytes > c.cfg.MP4MaxBytes {
		tail := c.mp4List.Back()
		if tail == nil {
			break
		}
		c.mp4List.Remove(tail)
		entry := tail.Value.(*mp4Entry)
		c.mp4Bytes -= int64(len(entry.data))
		entry.data = nil
		delete(c.mp4Items, entry.key)
	}
}

// DoMP4 对同一 MP4Key 执行前台单飞去重：
// 1. 优先命中内存缓存（零磁盘 I/O）；
// 2. 浏览器并发 Range 请求或后台预热与前台播放重叠时，仅执行一次 SSD 读取与封装，并自动将预热任务提升为前台保护；
// 3. 构建过程使用独立超时上下文，避免单个 Range 探测请求中断导致正在生成的 MP4 功亏一篑。
func (c *Coordinator) DoMP4(
	ctx context.Context,
	key MP4Key,
	buildFn func(context.Context) ([]byte, time.Time, error),
) ([]byte, time.Time, error) {
	return c.doMP4(ctx, key, false, buildFn)
}

// DoMP4Prefetch 与 DoMP4 共享同一单飞表，但标记为纯后台预热：
// 若期间有前台 DoMP4 接入则自动提升为前台保护；若无前台接入且调用 CancelPrefetch，则立即中止读盘并释放文件句柄。
func (c *Coordinator) DoMP4Prefetch(
	ctx context.Context,
	key MP4Key,
	buildFn func(context.Context) ([]byte, time.Time, error),
) ([]byte, time.Time, error) {
	return c.doMP4(ctx, key, true, buildFn)
}

func (c *Coordinator) doMP4(
	ctx context.Context,
	key MP4Key,
	prefetchOnly bool,
	buildFn func(context.Context) ([]byte, time.Time, error),
) ([]byte, time.Time, error) {
	if data, modTime, ok := c.GetMP4(key); ok {
		return data, modTime, nil
	}

	c.sfMu.Lock()
	if call, ok := c.sfInflight[key]; ok {
		if !prefetchOnly {
			call.prefetchOnly = false
		}
		c.sfMu.Unlock()
		select {
		case <-ctx.Done():
			return nil, time.Time{}, ctx.Err()
		case <-call.done:
			return call.data, call.modTime, call.err
		}
	}

	buildCtx, cancel := context.WithTimeout(context.Background(), defaultSingleflightTTL)
	call := &inflightMP4{
		done:         make(chan struct{}),
		cancel:       cancel,
		prefetchOnly: prefetchOnly,
	}
	c.sfInflight[key] = call
	c.sfMu.Unlock()

	go func() {
		defer cancel()

		data, modTime, err := buildFn(buildCtx)
		if err == nil && len(data) > 0 {
			c.PutMP4(key, data, modTime)
		}
		call.data = data
		call.modTime = modTime
		call.err = err

		c.sfMu.Lock()
		delete(c.sfInflight, key)
		c.sfMu.Unlock()
		close(call.done)
	}()

	select {
	case <-ctx.Done():
		return nil, time.Time{}, ctx.Err()
	case <-call.done:
		return call.data, call.modTime, call.err
	}
}

// EnterForeground 标记前台质检槽位正在读取视频，让后台预热自动让路
func (c *Coordinator) EnterForeground() {
	c.fgMu.Lock()
	if c.fgActive == 0 {
		c.fgIdleCh = make(chan struct{})
	}
	c.fgActive++
	c.fgMu.Unlock()
}

// LeaveForeground 结束一次前台视频读取并在全部空闲时唤醒后台预热
func (c *Coordinator) LeaveForeground() {
	c.fgMu.Lock()
	if c.fgActive > 0 {
		c.fgActive--
		if c.fgActive == 0 && c.fgIdleCh != nil {
			close(c.fgIdleCh)
			c.fgIdleCh = nil
		}
	}
	c.fgMu.Unlock()
}

func (c *Coordinator) waitForForegroundIdle(ctx context.Context) error {
	for {
		c.fgMu.Lock()
		if c.fgActive == 0 || c.fgIdleCh == nil {
			c.fgMu.Unlock()
			return nil
		}
		ch := c.fgIdleCh
		c.fgMu.Unlock()

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ch:
		}
	}
}

// Prefetch 异步预热下一批左眼视频到内存缓存（新批次到来时自动取消上一轮未完成的预热）
func (c *Coordinator) Prefetch(items []PrefetchItem, workerFn func(context.Context, PrefetchItem) error) {
	if workerFn == nil || len(items) == 0 {
		return
	}
	// 拷贝并过滤空路径，记录本轮需要保留预热的目标路径集合
	clean := make([]PrefetchItem, 0, len(items))
	keepPaths := make(map[string]struct{}, len(items))
	for _, it := range items {
		if it.FilePath == "" {
			continue
		}
		clean = append(clean, it)
		norm := filepath.Clean(it.FilePath)
		if runtime.GOOS == "windows" {
			norm = strings.ToLower(norm)
		}
		keepPaths[norm] = struct{}{}
	}
	if len(clean) == 0 {
		return
	}

	c.prefetchMu.Lock()
	if c.prefetchCancel != nil {
		c.prefetchCancel()
	}
	ctx, cancel := context.WithCancel(context.Background())
	c.prefetchCancel = cancel
	c.prefetchSeq++
	seq := c.prefetchSeq
	c.prefetchMu.Unlock()

	// 同步中止上一轮已进入 DoMP4Prefetch 但不在新批次里的纯后台读盘任务，避免连切批次时叠加读盘
	c.sfMu.Lock()
	for key, call := range c.sfInflight {
		if !call.prefetchOnly || call.cancel == nil {
			continue
		}
		norm := filepath.Clean(key.FilePath)
		if runtime.GOOS == "windows" {
			norm = strings.ToLower(norm)
		}
		if _, keep := keepPaths[norm]; !keep {
			call.cancel()
		}
	}
	c.sfMu.Unlock()

	workers := c.cfg.PrefetchWorkers
	if workers > len(clean) {
		workers = len(clean)
	}

	jobs := make(chan PrefetchItem, len(clean))
	for _, it := range clean {
		jobs <- it
	}
	close(jobs)

	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for item := range jobs {
				if err := c.waitForForegroundIdle(ctx); err != nil {
					return
				}
				if ctx.Err() != nil {
					return
				}
				_ = workerFn(ctx, item)
			}
		}()
	}

	go func() {
		wg.Wait()
		c.prefetchMu.Lock()
		if c.prefetchSeq == seq && c.prefetchCancel != nil {
			c.prefetchCancel()
			c.prefetchCancel = nil
		}
		c.prefetchMu.Unlock()
	}()
}

// CancelPrefetch 立即取消当前正在排队的后台预热任务及无前台等待的纯预热单飞读盘（切换筛选或退出预热时调用）
func (c *Coordinator) CancelPrefetch() {
	c.prefetchMu.Lock()
	if c.prefetchCancel != nil {
		c.prefetchCancel()
		c.prefetchCancel = nil
	}
	c.prefetchMu.Unlock()

	c.sfMu.Lock()
	for _, call := range c.sfInflight {
		if call.prefetchOnly && call.cancel != nil {
			call.cancel()
		}
	}
	c.sfMu.Unlock()
}

// CancelAllInflight 立即取消后台预热队列以及所有在途的 MP4 构建任务（含前台），
// 用于关闭批量质检弹窗、切换路数/筛选或页面卸载时快速止损 SSD 读盘并释放 Windows 文件句柄。
func (c *Coordinator) CancelAllInflight() {
	c.prefetchMu.Lock()
	if c.prefetchCancel != nil {
		c.prefetchCancel()
		c.prefetchCancel = nil
	}
	c.prefetchMu.Unlock()

	c.sfMu.Lock()
	for _, call := range c.sfInflight {
		if call.cancel != nil {
			call.cancel()
		}
	}
	c.sfMu.Unlock()
}

func pathMatchesTarget(filePath string, target string) bool {
	if filePath == "" || target == "" {
		return false
	}
	cleanFile := filepath.Clean(filePath)
	cleanTarget := filepath.Clean(target)
	if runtime.GOOS == "windows" {
		cleanFile = strings.ToLower(cleanFile)
		cleanTarget = strings.ToLower(cleanTarget)
	}
	if cleanFile == cleanTarget {
		return true
	}
	prefix := cleanTarget
	if !strings.HasSuffix(prefix, string(filepath.Separator)) {
		prefix += string(filepath.Separator)
	}
	return strings.HasPrefix(cleanFile, prefix)
}

// EvictPath 取消并等待指定文件或目录下正在进行的 DoMP4 释放文件句柄，同时清理对应内存缓存。
// 主要用于在 Windows 下将不合格条目移入 fail_data 前释放可能被预热或播放占用的 .mcap 句柄。
func (c *Coordinator) EvictPath(ctx context.Context, targetPath string) {
	target := strings.TrimSpace(targetPath)
	if target == "" {
		return
	}

	var waitChans []chan struct{}
	c.sfMu.Lock()
	for key, call := range c.sfInflight {
		if pathMatchesTarget(key.FilePath, target) {
			if call.cancel != nil {
				call.cancel()
			}
			waitChans = append(waitChans, call.done)
		}
	}
	c.sfMu.Unlock()

	for _, ch := range waitChans {
		if ctx != nil {
			select {
			case <-ctx.Done():
				return
			case <-ch:
			}
		} else {
			<-ch
		}
	}

	c.mp4Mu.Lock()
	for key, elem := range c.mp4Items {
		if pathMatchesTarget(key.FilePath, target) {
			entry := elem.Value.(*mp4Entry)
			c.mp4Bytes -= int64(len(entry.data))
			entry.data = nil
			c.mp4List.Remove(elem)
			delete(c.mp4Items, key)
		}
	}
	if c.mp4Bytes < 0 {
		c.mp4Bytes = 0
	}
	c.mp4Mu.Unlock()

	c.probeMu.Lock()
	for key, elem := range c.probeItems {
		if pathMatchesTarget(key.FilePath, target) {
			c.probeList.Remove(elem)
			delete(c.probeItems, key)
		}
	}
	c.probeMu.Unlock()
}
