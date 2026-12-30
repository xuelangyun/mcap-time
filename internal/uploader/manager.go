package uploader

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"mcap-time/internal/schedule"
	"mcap-time/internal/statsdb"
)

// ManagerOptions 描述上传总控管理器的初始化参数
type ManagerOptions struct {
	StateDir                string                                        // 状态持久化根目录
	Store                   *statsdb.Store                                // 可选 SQLite 持久化存储（设置、账号、STS、记录与备份）
	CloudHTTPClient         *http.Client                                  // 可选自定义云端 HTTP 客户端（测试用）
	OSSHTTPClient           *http.Client                                  // 可选自定义 OSS HTTP 客户端（测试用）
	OverrideOSSEndpoint     string                                        // 测试用：覆盖 OSS 上传地址
	ProbeInternalEndpoint   func(ctx context.Context) bool                // 测试用：自定义 OSS 内网可达性探测函数
	UseOSSPathStyle         bool                                          // 测试用：启用 OSS PathStyle
	OnUploaded              func(episodeID string, receipt UploadReceipt)             // 单条上传状态确认回调（更新已入库状态）
	OnActualUploadCompleted func(info ActualUploadCompletedInfo)                      // 仅本工具实际上传完成并触发 /complete 时回调（计入人员统计）
	OnBatchCompleted        func(info BatchCompletedInfo)                             // 当一批 OSS 上传队列全部结束（无在途、无等待）时回调
	OnLibrarySynced         func(snap LibrarySnapshot)                                // 当上传目录扫描/刷新/对账/单条上传完成更新条目集合时回调（供网盘自动分配队列同步）
	OnManualReviewed        func(info ManualReviewedInfo)                             // 手动质检（合格/不合格/撤销）完成时回调（实时同步人员统计表）
	SyncLibraryToStats      bool                                                      // 挂载/刷新上传目录时是否同步将条目批量落库到 episodes（生产入口 main.go 开启）
	EjectDiskFunc           func(ctx context.Context, rootPath string) (string, error) // 测试用：覆盖操作系统级磁盘卸载行为
}

type activeTaskHandle struct {
	cancel context.CancelFunc
	done   chan struct{}
	plan   UploadPartPlan
	root   string
	meter  atomic.Pointer[Meter] // 单包实时速率计量器，供云端心跳按需实时采样并在停滞超 5 秒后自动归零
}

// episodeFinalizeJob 描述已完成 OSS 传输、移交独立收尾队列执行二次校验、/complete 与回执落盘的上下文
type episodeFinalizeJob struct {
	row                EpisodeRow
	metaBundle         EpisodeMetadataBundle
	authResp           UploadAuthorizeResponse
	diskManifest       []ManifestEntry
	fullFolderManifest bool // 是否因云端已登记清单回退为单条数据文件夹全量清单上传
	totalBytes         int64
	startedAt          time.Time
	prepStart          time.Time
	transferDur        time.Duration
}

type lastOSSAuthSummary struct {
	UserID          string `json:"userId,omitempty"`          // 归属云端账号 ID
	EpisodeID       string `json:"episodeId,omitempty"`       // 对应数据条目 ID
	AuthorizedAt    string `json:"authorizedAt,omitempty"`    // 获取授权时间
	UploadID        string `json:"uploadId,omitempty"`        // 授权 uploadId
	Prefix          string `json:"prefix,omitempty"`          // 授权 OSS 前缀
	Bucket          string `json:"bucket,omitempty"`          // 目标 Bucket
	Region          string `json:"region,omitempty"`          // 目标 Region
	Endpoint        string `json:"endpoint,omitempty"`        // 授权生效 Endpoint
	AccessKeyID     string `json:"accessKeyId,omitempty"`     // STS 临时 AccessKeyId
	AccessKeySecret string `json:"accessKeySecret,omitempty"` // STS 临时 AccessKeySecret
	SecurityToken   string `json:"securityToken,omitempty"`   // STS 临时 SecurityToken
}

type episodeAuthResult struct {
	authResp           UploadAuthorizeResponse
	manifest           []ManifestEntry
	metaRaw            json.RawMessage
	completed          bool
	fullFolderManifest bool // 是否回退采用了单条数据文件夹全量清单
}

// Manager 协调云端认证、目录对账、并发传输、按需 STS 凭据获取与 SSE 推送
type Manager struct {
	ctx        context.Context
	cancel     context.CancelFunc
	opts       ManagerOptions
	store      *statsdb.Store
	stateDir   string
	settingsMu sync.RWMutex
	settings   UploadSettings

	cloud       *CloudClient
	library     *UploadLibrary
	hashCache   *HashCache
	meter       *Meter
	fileLimiter *DynamicLimiter
	logBuf      *logBuffer
	sse         *SSEHub

	mu                    sync.Mutex
	closeOnce             sync.Once
	queue                 map[string]EpisodeRow
	active                map[string]*activeTaskHandle
	finalizing            map[string]*activeTaskHandle
	queueEpoch            uint64
	cancelled             map[string]bool
	ejectingRoots         map[string]int
	batchDoneBytes        int64
	batchCompleted        map[string]EpisodeRow // 本批次实际上传完成的条目（用于整批完成时提取任务子目录）
	batchFailed           map[string]struct{}   // 本批次终态失败（不再自动重试）的条目集合
	onBatchCompleted      func(BatchCompletedInfo)
	onLibrarySynced       func(LibrarySnapshot)
	paused                bool
	pauseDraining         bool
	batchQCActive         bool
	batchQCEnqueueRunning atomic.Bool
	reconciling           bool
	summaryEpoch         atomic.Uint64
	summaryCacheMu       sync.Mutex
	summaryCache         summaryBaselineCache
	scanProgress         *UploadScanProgress
	scanGen              uint64
	scanMu               sync.Mutex
	scanCtrlMu           sync.Mutex
	scanCancel           context.CancelFunc
	scanActive           atomic.Bool
	lastReconcile        *ReconcileResult
	lastAuth             lastOSSAuthSummary
	netWaitNotices       map[string]string // 按活跃任务 ID 追踪断网等待提示，避免多任务覆盖或空闲残留
	cloudStateObserved   bool
	lastCloudLocked      bool
	lastCloudHardLock    bool
	reconcileMu          sync.Mutex
	bgWG                 sync.WaitGroup
	prehashRunning       atomic.Bool
	diskHashMu           sync.Mutex
	diskHashGates        map[string]chan struct{}
	activeHashWaiters    atomic.Int32
	bgSyncRunning        atomic.Bool
	bgSyncMu             sync.Mutex
	lastBgSyncKey        string
	lastBgSyncAt         time.Time
	internalMu           sync.Mutex
	internalHealthyUntil time.Time
	internalRetryAt      time.Time
	internalProbeCh      chan struct{}
	cloudRefreshCh       chan struct{}
}

const bgReconcileMinInterval = 2 * time.Minute

func defaultUploadSettings() UploadSettings {
	return UploadSettings{
		APIURL:              DefaultCloudAPIURL,
		ClientVersion:       ClientVersion,
		AutoFollowVersion:   true,
		UseInternalEndpoint: false,
		Concurrency:         DefaultUploadConcurrency,
		NetWaitMinutes:      30,
	}
}

func normalizeUploadSettings(in UploadSettings) UploadSettings {
	def := defaultUploadSettings()
	if strings.TrimSpace(in.APIURL) == "" {
		in.APIURL = def.APIURL
	}
	in.APIURL = strings.TrimRight(strings.TrimSpace(in.APIURL), "/")
	in.ClientVersion = strings.TrimSpace(in.ClientVersion)
	if in.ClientVersion == "" {
		in.ClientVersion = def.ClientVersion
	}
	if in.Concurrency < 1 || in.Concurrency > MaxUploadConcurrency {
		in.Concurrency = DefaultUploadConcurrency
	}
	if in.NetWaitMinutes < 0 {
		in.NetWaitMinutes = 0
	}
	return in
}

func fileConcurrencyForPackages(pkgConcurrency int) int {
	if pkgConcurrency < 1 {
		pkgConcurrency = DefaultUploadConcurrency
	}
	n := min(max(pkgConcurrency*2, 4), 12)
	return n
}

func finalizingLimitForPackages(pkgConcurrency int) int {
	if pkgConcurrency < 1 {
		pkgConcurrency = DefaultUploadConcurrency
	}
	return max(pkgConcurrency*2, 8)
}

// NewManager 创建并启动独立数据上传总控管理器
func NewManager(opts ManagerOptions) (*Manager, error) {
	dir := strings.TrimSpace(opts.StateDir)
	if dir == "" {
		return nil, fmt.Errorf("上传状态目录不能为空")
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("创建上传状态目录失败: %w", err)
	}
	cleanupCredentialDirs(dir)

	settings := loadUploadSettingsWithStore(opts.Store, filepath.Join(dir, "upload-settings.json"))
	ctx, cancel := context.WithCancel(context.Background())

	m := &Manager{
		ctx:       ctx,
		cancel:    cancel,
		opts:      opts,
		store:     opts.Store,
		stateDir:  dir,
		settings:  settings,
		library:   NewUploadLibraryWithStore(opts.Store),
		hashCache: NewHashCache(2048),
		meter:     NewMeterWithWindow(30.0),
		queue:          make(map[string]EpisodeRow),
		active:         make(map[string]*activeTaskHandle),
		finalizing:     make(map[string]*activeTaskHandle),
		cancelled:        make(map[string]bool),
		ejectingRoots:    make(map[string]int),
		batchCompleted:   make(map[string]EpisodeRow),
		batchFailed:      make(map[string]struct{}),
		onBatchCompleted: opts.OnBatchCompleted,
		onLibrarySynced:  opts.OnLibrarySynced,
		netWaitNotices:   make(map[string]string),
		cloudRefreshCh:   make(chan struct{}, 1),
	}
	m.fileLimiter = NewDynamicLimiter(fileConcurrencyForPackages(settings.Concurrency))
	m.logBuf = newLogBuffer(sseMaxLogHistory)
	m.sse = newSSEHub(m.captureSnapshotForSSE, m.captureProgressForSSE, m.capturePatchForSSE, m.logBuf)
	m.library.SetOnEpisodeMutated(func(id string) {
		m.summaryEpoch.Add(1)
		m.sse.NotifyEpisodePatch(id)
	})

	cloudCli, err := NewCloudClient(CloudClientOptions{
		Store:             opts.Store,
		StateDir:          filepath.Join(dir, "cloud"),
		APIURL:            settings.APIURL,
		AppVersion:        settings.ClientVersion,
		AutoFollowVersion: settings.AutoFollowVersion,
		HTTPClient:        opts.CloudHTTPClient,
		OnChange: func() {
			m.onCloudStateChanged()
		},
		OnTaskChange: func(id string) {
			m.summaryEpoch.Add(1)
			m.sse.NotifyTaskPatch(id)
			m.syncTaskStateToStore(id)
		},
		OnReviewSyncChange: func(sourceID, syncErr string) {
			m.syncReviewErrorToStore(sourceID, syncErr)
		},
		OnVersionFollow: func(oldVer, newVer string) {
			m.settingsMu.Lock()
			m.settings.ClientVersion = newVer
			cur := m.settings
			m.settingsMu.Unlock()
			_ = saveUploadSettingsWithStore(m.store, m.stateDir, cur)
			m.appendLog(fmt.Sprintf("已自动跟随云端版本要求：%s -> %s（若后续接口报协议错误，请对比新版客户端差异）", oldVer, newVer))
			m.sse.Notify()
		},
	})
	if err != nil {
		cancel()
		return nil, err
	}
	m.cloud = cloudCli
	if cSnap := m.cloud.Snapshot(); cSnap.Session != nil {
		m.lastAuth = loadLastOSSAuthWithStore(opts.Store, dir, cSnap.Session.ID)
	}

	// 将上次中断时的在途任务恢复为 paused，避免启动后未经确认自动续传
	for _, st := range m.cloud.UploadStateSnapshots() {
		switch st.Status {
		case "queued", "preparing", "uploading", "verifying":
			m.cloud.UpdateUploadState(st.ID, func(cur *UploadTaskState) {
				cur.Status = "paused"
				cur.SpeedBytesPerSecond = 0
				if strings.Contains(cur.Error, "context canceled") {
					cur.Error = ""
				}
			}, false)
		}
	}

	// 启动时仅先登记上次记住的目录占位（不做磁盘 IO，不阻塞 HTTP 服务与浏览器启动），由后台按挂载盘异步单线程顺序扫描并推送进度
	savedRoots := loadUploadDirectoriesWithStore(opts.Store, dir)
	if len(savedRoots) > 0 {
		m.library.RegisterRootPlaceholders(savedRoots)
	}
	registeredRoots := m.library.Roots()

	m.bgWG.Add(2)
	go m.leaseLoop()
	go m.backgroundLoop()

	m.triggerCloudRefresh()

	if len(registeredRoots) > 0 {
		m.bgWG.Go(func() {
			scanCtx, gen, finish := m.beginScan(m.ctx)
			defer finish()

			start := time.Now()
			rootLabel := formatScanRootLabel(registeredRoots)
			m.setScanProgress(gen, &UploadScanProgress{
				Active:     true,
				Action:     "refresh",
				Root:       rootLabel,
				Phase:      "discovering",
				TotalRoots: len(registeredRoots),
			})
			snap, err := m.library.ScanWithContext(scanCtx, m.makeScanProgressCallback(gen, "refresh", rootLabel))
			m.setScanProgress(gen, nil)
			if err != nil || scanCtx.Err() != nil || m.ctx.Err() != nil {
				m.sse.Notify()
				return
			}
			elapsed := time.Since(start)
			m.syncLibraryToStatsStore(snap)
			m.appendLog(fmt.Sprintf("已恢复 %d 个挂载目录（%d 条数据，耗时 %s）", len(snap.Directories), len(snap.Episodes), formatElapsed(elapsed)))
			m.sse.Notify()
			if cSnap := m.cloud.Snapshot(); !cSnap.Locked && cSnap.LoggedIn && hasReadyDirectories(snap) {
				m.triggerBackgroundReconcile(snap)
			}
		})
	}

	return m, nil
}

func cleanupCredentialDirs(baseDir string) {
	entries, err := os.ReadDir(baseDir)
	if err != nil {
		return
	}
	for _, e := range entries {
		if e.IsDir() && strings.HasPrefix(e.Name(), "credentials-") {
			_ = os.RemoveAll(filepath.Join(baseDir, e.Name()))
		}
	}
}

func (m *Manager) legacyRecoveryRoot() string {
	if m.store != nil {
		return ""
	}
	return filepath.Join(m.stateDir, "metadata-recovery")
}

func loadUploadSettingsWithStore(store *statsdb.Store, legacyPath string) UploadSettings {
	def := defaultUploadSettings()
	if store != nil {
		if rec, found, err := store.LoadUploadSettings(); err == nil && found {
			return normalizeUploadSettings(UploadSettings{
				APIURL:              rec.APIURL,
				ClientVersion:       rec.ClientVersion,
				AutoFollowVersion:   rec.AutoFollowVersion,
				UseInternalEndpoint: rec.UseInternalEndpoint,
				Concurrency:         rec.Concurrency,
				NetWaitMinutes:      rec.NetWaitMinutes,
			})
		}
	}
	raw, err := os.ReadFile(legacyPath)
	if err != nil {
		return def
	}
	var loaded UploadSettings
	if json.Unmarshal(raw, &loaded) != nil {
		return def
	}
	norm := normalizeUploadSettings(loaded)
	if store != nil {
		_ = store.SaveUploadSettings(statsdb.UploadSettingsRecord{
			APIURL:              norm.APIURL,
			ClientVersion:       norm.ClientVersion,
			AutoFollowVersion:   norm.AutoFollowVersion,
			UseInternalEndpoint: norm.UseInternalEndpoint,
			Concurrency:         norm.Concurrency,
			NetWaitMinutes:      norm.NetWaitMinutes,
		})
	}
	return norm
}

func saveUploadSettingsWithStore(store *statsdb.Store, stateDir string, norm UploadSettings) error {
	if store != nil {
		return store.SaveUploadSettings(statsdb.UploadSettingsRecord{
			APIURL:              norm.APIURL,
			ClientVersion:       norm.ClientVersion,
			AutoFollowVersion:   norm.AutoFollowVersion,
			UseInternalEndpoint: norm.UseInternalEndpoint,
			Concurrency:         norm.Concurrency,
			NetWaitMinutes:      norm.NetWaitMinutes,
		})
	}
	return AtomicWriteJSON(filepath.Join(stateDir, "upload-settings.json"), norm)
}

func uploadDirectoriesPath(stateDir string) string {
	return filepath.Join(stateDir, "upload-directories.json")
}

func loadUploadDirectoriesWithStore(store *statsdb.Store, stateDir string) []string {
	if store != nil {
		if roots, err := store.LoadUploadDirectories(); err == nil && len(roots) > 0 {
			return roots
		}
	}
	raw, err := os.ReadFile(uploadDirectoriesPath(stateDir))
	if err != nil {
		return nil
	}
	var loaded []string
	if json.Unmarshal(raw, &loaded) != nil {
		return nil
	}
	if store != nil && len(loaded) > 0 {
		_ = store.SaveUploadDirectories(loaded)
	}
	return loaded
}

func saveUploadDirectoriesWithStore(store *statsdb.Store, stateDir string, roots []string) {
	if store != nil {
		_ = store.SaveUploadDirectories(roots)
		return
	}
	_ = AtomicWriteJSON(uploadDirectoriesPath(stateDir), roots)
}

func (m *Manager) syncAllPackages(ctx context.Context, snap LibrarySnapshot) {
	if len(snap.Directories) == 0 {
		if snap.Root != "" {
			_ = m.cloud.SyncPackages(ctx, snap.Root, snap.Episodes)
		}
		return
	}
	grouped := make(map[string][]EpisodeRow, len(snap.Directories))
	for _, ep := range snap.Episodes {
		root := ep.Root
		if root == "" {
			root = snap.Root
		}
		grouped[root] = append(grouped[root], ep)
	}
	for _, dir := range snap.Directories {
		if dir.Error != "" || dir.Scanning {
			continue
		}
		_ = m.cloud.SyncPackages(ctx, dir.Path, grouped[dir.Path])
	}
}

func hasReadyDirectories(snap LibrarySnapshot) bool {
	if len(snap.Directories) == 0 {
		return snap.Root != ""
	}
	for _, dir := range snap.Directories {
		if !dir.Scanning && dir.Error == "" {
			return true
		}
	}
	return false
}

func formatScanRootLabel(roots []string) string {
	if len(roots) == 0 {
		return ""
	}
	if len(roots) == 1 {
		return roots[0]
	}
	return fmt.Sprintf("%s 等 %d 个目录", roots[0], len(roots))
}

func lastOSSAuthPath(stateDir string) string {
	return filepath.Join(stateDir, "last-oss-auth.json")
}

// loadLastOSSAuthWithStore 从 SQLite（或历史文件迁移）读取与当前账号匹配的最近一次 OSS 凭据
func loadLastOSSAuthWithStore(store *statsdb.Store, stateDir, expectedUserID string) lastOSSAuthSummary {
	expectedUserID = strings.TrimSpace(expectedUserID)
	if expectedUserID == "" {
		return lastOSSAuthSummary{}
	}
	if store != nil {
		if rec, found, err := store.LoadUploadSTSCredential(expectedUserID); err == nil && found && rec.AccessKeyID != "" && rec.AccessKeySecret != "" {
			return lastOSSAuthSummary{
				UserID:          rec.UserID,
				EpisodeID:       rec.EpisodeID,
				AuthorizedAt:    rec.AuthorizedAt,
				UploadID:        rec.UploadID,
				Prefix:          rec.Prefix,
				Bucket:          rec.Bucket,
				Region:          rec.Region,
				Endpoint:        rec.Endpoint,
				AccessKeyID:     rec.AccessKeyID,
				AccessKeySecret: rec.AccessKeySecret,
				SecurityToken:   rec.SecurityToken,
			}
		}
	}
	raw, err := os.ReadFile(lastOSSAuthPath(stateDir))
	if err != nil {
		return lastOSSAuthSummary{}
	}
	var loaded lastOSSAuthSummary
	if json.Unmarshal(raw, &loaded) != nil {
		return lastOSSAuthSummary{}
	}
	if loaded.UserID != expectedUserID || loaded.AccessKeyID == "" || loaded.AccessKeySecret == "" {
		return lastOSSAuthSummary{}
	}
	if store != nil {
		saveLastOSSAuthWithStore(store, stateDir, loaded)
	}
	return loaded
}

func saveLastOSSAuthWithStore(store *statsdb.Store, stateDir string, auth lastOSSAuthSummary) {
	if auth.UserID == "" || auth.AccessKeyID == "" || auth.AccessKeySecret == "" {
		return
	}
	if store != nil {
		_ = store.SaveUploadSTSCredential(statsdb.UploadSTSCredentialRecord{
			UserID:          auth.UserID,
			EpisodeID:       auth.EpisodeID,
			AuthorizedAt:    auth.AuthorizedAt,
			UploadID:        auth.UploadID,
			Prefix:          auth.Prefix,
			Bucket:          auth.Bucket,
			Region:          auth.Region,
			Endpoint:        auth.Endpoint,
			AccessKeyID:     auth.AccessKeyID,
			AccessKeySecret: auth.AccessKeySecret,
			SecurityToken:   auth.SecurityToken,
		})
		return
	}
	_ = AtomicWriteJSON(lastOSSAuthPath(stateDir), auth)
}

func clearLastOSSAuthWithStore(store *statsdb.Store, stateDir, userID string) {
	if store != nil {
		_ = store.DeleteUploadSTSCredential(userID)
		return
	}
	_ = os.Remove(lastOSSAuthPath(stateDir))
}

func (m *Manager) recordLastOSSAuth(episodeID string, authResp UploadAuthorizeResponse) {
	if authResp.Credentials == nil {
		return
	}
	userID := ""
	if sess, ok := m.cloud.CurrentSessionCopy(); ok {
		userID = sess.User.ID
	}
	summary := lastOSSAuthSummary{
		UserID:          userID,
		EpisodeID:       episodeID,
		AuthorizedAt:    time.Now().Format("2006-01-02 15:04:05"),
		UploadID:        authResp.UploadID,
		Prefix:          authResp.Prefix,
		Bucket:          authResp.Bucket,
		Region:          authResp.Region,
		Endpoint:        authResp.Endpoint,
		AccessKeyID:     authResp.Credentials.AccessKeyID,
		AccessKeySecret: authResp.Credentials.AccessKeySecret,
		SecurityToken:   authResp.Credentials.SecurityToken,
	}
	m.mu.Lock()
	m.lastAuth = summary
	m.mu.Unlock()
	saveLastOSSAuthWithStore(m.store, m.stateDir, summary)
	m.sse.Notify()
}

// Cancel 立即取消上传管理器上下文、断开 SSE 推送并中止在途扫描与传输（供 HTTP Shutdown 前调用，防止安全退出阻塞）
func (m *Manager) Cancel() {
	if m == nil {
		return
	}
	m.cancel()
	m.cancelActiveScan()
	m.cancelActiveTasks()
}

// Close 优雅停止上传管理器，取消在途扫描与传输并保留断点文件
func (m *Manager) Close() {
	if m == nil {
		return
	}
	m.Cancel()
	m.closeOnce.Do(func() {
		m.stopActiveTasks()
		m.bgWG.Wait()
		_ = m.cloud.persistAccountMeta()
	})
}

func (m *Manager) appendLog(msg string) {
	line := fmt.Sprintf("[%s] %s", time.Now().Format("15:04:05"), msg)
	m.logBuf.Append(line)
	m.sse.NotifyLog()
}

// AppendLog 向数据上传实时日志面板写入一行日志（供外部模块如网盘自动接力复用）
func (m *Manager) AppendLog(msg string) {
	m.appendLog(msg)
}

// BroadcastCustomEvent 通过 /api/upload/events 向在线前端广播自定义 SSE 事件
func (m *Manager) BroadcastCustomEvent(eventName string, payload any) {
	if m.sse != nil {
		m.sse.BroadcastCustomEvent(eventName, payload)
	}
}

// SetOnBatchCompleted 注册整批 OSS 上传队列结束时的异步回调（如自动接力网盘上传）
func (m *Manager) SetOnBatchCompleted(fn func(BatchCompletedInfo)) {
	m.mu.Lock()
	m.onBatchCompleted = fn
	m.mu.Unlock()
}

// HasActiveBatch 返回当前是否仍有在途、收尾、排队或待结算批次的 OSS 上传任务
func (m *Manager) HasActiveBatch() bool {
	if m == nil {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.active) > 0 || len(m.finalizing) > 0 || len(m.queue) > 0 || len(m.batchCompleted) > 0
}

// LibrarySnapshot 返回当前上传目录库快照（供外部按需组装增量排除名单）
func (m *Manager) LibrarySnapshot() LibrarySnapshot {
	if m == nil || m.library == nil {
		return LibrarySnapshot{}
	}
	return m.library.Snapshot()
}

// SetOnLibrarySynced 注册上传目录扫描/刷新/对账/完成后同步已上传条目的回调（如自动分配到网盘队列）
func (m *Manager) SetOnLibrarySynced(fn func(LibrarySnapshot)) {
	m.mu.Lock()
	m.onLibrarySynced = fn
	m.mu.Unlock()
	if fn != nil {
		snap := m.library.Snapshot()
		if len(snap.Episodes) > 0 {
			m.notifyLibrarySynced(snap)
		}
	}
}

func (m *Manager) notifyLibrarySynced(snap LibrarySnapshot) {
	m.mu.Lock()
	cb := m.onLibrarySynced
	m.mu.Unlock()
	if cb != nil {
		cb(snap)
	}
}

// ClearLogs 清空内存中的实时上传日志
func (m *Manager) ClearLogs() {
	m.logBuf.Clear()
	m.sse.NotifyLog()
}

// Settings 返回当前生效的上传配置
func (m *Manager) Settings() UploadSettings {
	m.settingsMu.RLock()
	defer m.settingsMu.RUnlock()
	return m.settings
}

// UpdateSettings 校验、持久化并热应用新的上传设置
func (m *Manager) UpdateSettings(next UploadSettings) (UploadSettings, error) {
	if next.Concurrency < 1 || next.Concurrency > MaxUploadConcurrency {
		return UploadSettings{}, fmt.Errorf("数据包并发数必须在 1 至 %d 之间", MaxUploadConcurrency)
	}
	if next.NetWaitMinutes < 0 {
		return UploadSettings{}, fmt.Errorf("断网等待分钟数不能为负数")
	}
	m.settingsMu.RLock()
	prev := m.settings
	m.settingsMu.RUnlock()

	norm := normalizeUploadSettings(next)
	if err := m.cloud.SetAPIURL(norm.APIURL); err != nil {
		return UploadSettings{}, err
	}
	m.cloud.SetAppVersion(norm.ClientVersion)
	m.cloud.SetAutoFollowVersion(norm.AutoFollowVersion)
	if err := saveUploadSettingsWithStore(m.store, m.stateDir, norm); err != nil {
		return UploadSettings{}, err
	}
	m.settingsMu.Lock()
	m.settings = norm
	m.settingsMu.Unlock()
	m.syncFileLimiter(norm.Concurrency)
	m.appendLog(fmt.Sprintf("已更新上传设置（版本=%s，自动跟随=%v，同时上传 %d 包，内网=%v，断网等待=%g 分钟）", norm.ClientVersion, norm.AutoFollowVersion, norm.Concurrency, norm.UseInternalEndpoint, norm.NetWaitMinutes))
	m.wake()
	m.sse.Notify()
	configChanged := prev.APIURL != norm.APIURL || prev.ClientVersion != norm.ClientVersion || (!prev.AutoFollowVersion && norm.AutoFollowVersion)
	if snap := m.cloud.Snapshot(); snap.Configured {
		if configChanged {
			m.triggerCloudRefresh()
		} else if !snap.Online || snap.Locked {
			m.cloud.RequestConfigRefresh()
			m.triggerCloudRefresh()
		}
	}
	return norm, nil
}

// Login 登录 MCAP Inspector 云端账号并仅同步核对已打开目录状态（不自动开传）
func (m *Manager) Login(ctx context.Context, req LoginRequest) (LiveStateSnapshot, error) {
	if err := m.cloud.Login(ctx, req); err != nil {
		return LiveStateSnapshot{}, err
	}
	if sess, ok := m.cloud.CurrentSessionCopy(); ok {
		restored := loadLastOSSAuthWithStore(m.store, m.stateDir, sess.User.ID)
		m.mu.Lock()
		m.lastAuth = restored
		m.mu.Unlock()
	}
	m.appendLog(fmt.Sprintf("已登录云端账号：%s", req.Username))
	if snap := m.library.Snapshot(); !m.scanActive.Load() && hasReadyDirectories(snap) {
		m.triggerBackgroundReconcile(snap)
	}
	return m.State(), nil
}

// Register 注册并登录 MCAP Inspector 云端账号
func (m *Manager) Register(ctx context.Context, req RegisterRequest) (LiveStateSnapshot, error) {
	if err := m.cloud.Register(ctx, req); err != nil {
		return LiveStateSnapshot{}, err
	}
	m.mu.Lock()
	m.lastAuth = lastOSSAuthSummary{}
	m.mu.Unlock()
	m.appendLog(fmt.Sprintf("已注册并登录云端账号：%s（%s）", req.Username, req.Supplier))
	if snap := m.library.Snapshot(); !m.scanActive.Load() && hasReadyDirectories(snap) {
		m.triggerBackgroundReconcile(snap)
	}
	return m.State(), nil
}

// Logout 安全退出当前云端账号（暂停并等待活跃上传释放，保留断点）
func (m *Manager) Logout(ctx context.Context) (LiveStateSnapshot, error) {
	m.stopActiveTasks()
	var currentUserID string
	if sess, ok := m.cloud.CurrentSessionCopy(); ok {
		currentUserID = sess.User.ID
	}
	m.mu.Lock()
	m.queue = make(map[string]EpisodeRow)
	m.queueEpoch++
	m.batchDoneBytes = 0
	m.pauseDraining = false
	m.batchQCActive = false
	m.lastAuth = lastOSSAuthSummary{}
	m.mu.Unlock()
	m.syncFileLimiter(m.Settings().Concurrency)
	m.meter.Reset()
	clearLastOSSAuthWithStore(m.store, m.stateDir, currentUserID)
	if err := m.cloud.Logout(ctx); err != nil {
		return LiveStateSnapshot{}, err
	}
	m.appendLog("已安全退出当前云端账号")
	return m.State(), nil
}

// RefreshCloud 主动刷新云端租约与策略
func (m *Manager) RefreshCloud(ctx context.Context) (LiveStateSnapshot, error) {
	err := m.cloud.Refresh(ctx)
	m.sse.Notify()
	return m.State(), err
}

func formatElapsed(d time.Duration) string {
	if d >= time.Second {
		return d.Round(10 * time.Millisecond).String()
	}
	return d.Round(time.Millisecond).String()
}

func (m *Manager) cancelActiveScan() {
	m.scanCtrlMu.Lock()
	cancel := m.scanCancel
	m.scanCtrlMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (m *Manager) beginScan(parent context.Context) (context.Context, uint64, func()) {
	// 先取消正在进行的旧扫描，待其退出后再串行接管，防止并发扫描互相覆盖进度
	m.cancelActiveScan()
	m.scanMu.Lock()

	scanCtx, cancel := context.WithCancel(m.ctx)
	var stopParent func() bool
	if parent != nil && parent != m.ctx {
		stopParent = context.AfterFunc(parent, cancel)
	}
	m.scanCtrlMu.Lock()
	m.scanCancel = cancel
	m.scanCtrlMu.Unlock()

	m.mu.Lock()
	m.scanGen++
	gen := m.scanGen
	m.mu.Unlock()
	m.scanActive.Store(true)

	finish := func() {
		if stopParent != nil {
			stopParent()
		}
		cancel()
		m.scanCtrlMu.Lock()
		m.scanCancel = nil
		m.scanCtrlMu.Unlock()
		m.setScanProgress(gen, nil)
		m.scanActive.Store(false)
		m.scanMu.Unlock()
	}
	return scanCtx, gen, finish
}

func (m *Manager) setScanProgress(gen uint64, p *UploadScanProgress) {
	m.setScanProgressWithMode(gen, p, p == nil)
}

func (m *Manager) setScanProgressWithMode(gen uint64, p *UploadScanProgress, notifyFullState bool) {
	m.mu.Lock()
	if m.scanGen != gen {
		m.mu.Unlock()
		return
	}
	if p == nil {
		m.scanProgress = nil
	} else {
		cp := *p
		if len(p.Disks) > 0 {
			cp.Disks = append([]UploadDiskScanProgress(nil), p.Disks...)
		}
		m.scanProgress = &cp
	}
	m.mu.Unlock()
	if notifyFullState {
		m.sse.Notify()
	} else {
		m.sse.NotifyProgress()
	}
}

func (m *Manager) makeScanProgressCallback(gen uint64, action, root string) ScanProgressFunc {
	var cbMu sync.Mutex
	var lastPhase string
	var lastCompletedRoots int
	var lastNotify time.Time
	return func(prog UploadScanProgress) {
		now := time.Now()
		cbMu.Lock()
		phaseChanged := prog.Phase != lastPhase
		rootFinished := prog.CompletedRoots != lastCompletedRoots
		isDone := prog.Phase == "reading" && prog.TotalCount > 0 && prog.ScannedCount >= prog.TotalCount
		if !phaseChanged && !rootFinished && !isDone && now.Sub(lastNotify) < 120*time.Millisecond {
			cbMu.Unlock()
			return
		}
		lastPhase = prog.Phase
		lastCompletedRoots = prog.CompletedRoots
		lastNotify = now
		cbMu.Unlock()

		prog.Active = true
		prog.Action = action
		if prog.Root == "" {
			prog.Root = root
		}
		m.setScanProgressWithMode(gen, &prog, rootFinished)
	}
}

func (m *Manager) bgSyncStateKey(cSnap CloudStateSnapshot) string {
	userID := ""
	if cSnap.Session != nil {
		userID = cSnap.Session.ID
	}
	return fmt.Sprintf("%s|%d", userID, m.library.Version())
}

func (m *Manager) recordBgSyncDone(key string) {
	m.bgSyncMu.Lock()
	m.lastBgSyncKey = key
	m.lastBgSyncAt = time.Now()
	m.bgSyncMu.Unlock()
}

func (m *Manager) shouldRunPeriodicBgSync(key string) bool {
	m.bgSyncMu.Lock()
	defer m.bgSyncMu.Unlock()
	if m.lastBgSyncKey != key {
		return true
	}
	return m.lastBgSyncAt.IsZero() || time.Since(m.lastBgSyncAt) >= bgReconcileMinInterval
}

func (m *Manager) triggerBackgroundReconcile(snap LibrarySnapshot) {
	if !hasReadyDirectories(snap) {
		return
	}
	m.bgWG.Go(func() {
		cSnap := m.cloud.Snapshot()
		if !cSnap.LoggedIn || cSnap.Locked || m.ctx.Err() != nil {
			return
		}
		key := m.bgSyncStateKey(cSnap)
		m.syncAllPackages(m.ctx, snap)
		if _, err := m.Reconcile(m.ctx, ReconcileOptions{Retry: false, Enqueue: false}); err == nil && m.ctx.Err() == nil {
			m.recordBgSyncDone(key)
		}
	})
}

// OpenRoot 以单目录模式打开并扫描上传根目录，仅只读核对云端状态，不自动开始上传
func (m *Manager) OpenRoot(ctx context.Context, rootPath string) (LiveStateSnapshot, error) {
	scanCtx, gen, finish := m.beginScan(ctx)
	defer finish()

	started := time.Now()
	m.appendLog(fmt.Sprintf("开始扫描上传目录：%s …", rootPath))
	m.setScanProgress(gen, &UploadScanProgress{
		Active:     true,
		Action:     "open",
		Root:       rootPath,
		Phase:      "discovering",
		TotalRoots: 1,
	})

	snap, err := m.library.OpenWithContext(scanCtx, rootPath, m.makeScanProgressCallback(gen, "open", rootPath))
	if err != nil {
		return LiveStateSnapshot{}, err
	}
	saveUploadDirectoriesWithStore(m.store, m.stateDir, m.library.Roots())
	m.mu.Lock()
	if len(m.active) == 0 && len(m.finalizing) == 0 && len(m.queue) == 0 {
		m.batchDoneBytes = 0
	}
	m.mu.Unlock()
	m.syncLibraryToStatsStore(snap)
	m.appendLog(fmt.Sprintf("已打开上传目录：%s（共 %d 条，耗时 %s，已就绪待手动上传）", snap.Root, len(snap.Episodes), formatElapsed(time.Since(started))))
	m.sse.Notify()
	if cSnap := m.cloud.Snapshot(); !cSnap.Locked && cSnap.LoggedIn {
		m.triggerBackgroundReconcile(snap)
	}
	return m.State(), nil
}

// AddRoot 追加挂载一个上传采集根目录（支持多目录并发上传与跨盘去重，仅核对云端状态不自动上传）
func (m *Manager) AddRoot(ctx context.Context, rootPath string) (LiveStateSnapshot, error) {
	scanCtx, gen, finish := m.beginScan(ctx)
	defer finish()

	started := time.Now()
	m.appendLog(fmt.Sprintf("开始扫描上传目录：%s …", rootPath))
	m.setScanProgress(gen, &UploadScanProgress{
		Active:     true,
		Action:     "add",
		Root:       rootPath,
		Phase:      "discovering",
		TotalRoots: 1,
	})

	snap, added, err := m.library.AddRootWithContext(scanCtx, rootPath, m.makeScanProgressCallback(gen, "add", rootPath))
	if err != nil {
		return LiveStateSnapshot{}, err
	}
	saveUploadDirectoriesWithStore(m.store, m.stateDir, m.library.Roots())
	m.syncLibraryToStatsStore(snap)
	elapsed := formatElapsed(time.Since(started))
	if added {
		m.appendLog(fmt.Sprintf("已添加上传目录：%s（当前共挂载 %d 个目录，汇总 %d 条数据，耗时 %s）", rootPath, len(snap.Directories), len(snap.Episodes), elapsed))
	} else {
		m.appendLog(fmt.Sprintf("目录已在列表中并完成刷新：%s（当前共 %d 条数据，耗时 %s）", rootPath, len(snap.Episodes), elapsed))
	}
	m.sse.Notify()
	if cSnap := m.cloud.Snapshot(); !cSnap.Locked && cSnap.LoggedIn {
		m.triggerBackgroundReconcile(snap)
	}
	return m.State(), nil
}

// MountedRoots 返回当前已挂载的上传目录路径列表（轻量只读，不构造全量快照）
func (m *Manager) MountedRoots() []string {
	return m.library.Roots()
}

// RemoveRoot 移除指定的已挂载上传目录，安全停止归属该目录的在途任务并从待传队列中清理
func (m *Manager) RemoveRoot(ctx context.Context, rootPath string) (LiveStateSnapshot, error) {
	trimmed := strings.TrimSpace(rootPath)
	if trimmed == "" {
		return LiveStateSnapshot{}, fmt.Errorf("缺少待移除的目录路径")
	}
	m.stopTasksForRoots([]string{trimmed})
	snap, removed := m.library.RemoveRoot(trimmed)
	if !removed {
		return m.State(), nil
	}
	saveUploadDirectoriesWithStore(m.store, m.stateDir, m.library.Roots())
	m.notifyLibrarySynced(snap)
	m.appendLog(fmt.Sprintf("已移除上传目录：%s（剩余 %d 个目录，%d 条数据）", trimmed, len(snap.Directories), len(snap.Episodes)))
	m.sse.Notify()
	return m.State(), nil
}

// RelatedRootsForDisk 返回与指定目录位于同一物理磁盘上的所有已挂载上传目录（用于安全卸载磁盘前统一释放占用）
func (m *Manager) RelatedRootsForDisk(rootPath string) []string {
	trimmed := strings.TrimSpace(rootPath)
	if trimmed == "" {
		return nil
	}
	targetKey := pathCompareKey(trimmed)
	targetDiskKey, _ := resolveDiskIdentity(trimmed)
	snap := m.library.Snapshot()
	var matchedDiskKey string
	for _, dir := range snap.Directories {
		if pathCompareKey(dir.Path) == targetKey {
			matchedDiskKey = dir.DiskKey
			break
		}
	}
	if matchedDiskKey == "" {
		matchedDiskKey = targetDiskKey
	}
	var out []string
	seen := make(map[string]bool)
	for _, dir := range snap.Directories {
		if pathCompareKey(dir.Path) == targetKey || (matchedDiskKey != "" && dir.DiskKey == matchedDiskKey) {
			k := pathCompareKey(dir.Path)
			if !seen[k] {
				seen[k] = true
				out = append(out, dir.Path)
			}
		}
	}
	if len(out) == 0 {
		out = append(out, trimmed)
	}
	return out
}

// stopTasksForRoots 清理指定挂载目录对应的队列条目，并中止等待其活跃与收尾上传任务彻底退出（保留断点、不误报失败也不重新入队）
func (m *Manager) stopTasksForRoots(roots []string) {
	if len(roots) == 0 {
		return
	}
	rootKeys := make(map[string]bool, len(roots))
	for _, r := range roots {
		if k := pathCompareKey(r); k != "" {
			rootKeys[k] = true
		}
	}
	if len(rootKeys) == 0 {
		return
	}

	m.mu.Lock()
	if m.ejectingRoots == nil {
		m.ejectingRoots = make(map[string]int, len(rootKeys))
	}
	for k := range rootKeys {
		m.ejectingRoots[k]++
	}
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		for k := range rootKeys {
			if m.ejectingRoots[k] <= 1 {
				delete(m.ejectingRoots, k)
			} else {
				m.ejectingRoots[k]--
			}
		}
		drainedNow := m.finishPauseDrainingIfIdleLocked()
		m.mu.Unlock()
		if drainedNow {
			m.meter.Reset()
			m.appendLog("当前在途上传已全部结束，已自动暂停后续上传")
		}
	}()

	for {
		m.mu.Lock()
		for id, row := range m.queue {
			if rootKeys[pathCompareKey(row.Root)] {
				delete(m.queue, id)
				m.queueEpoch++
			}
		}
		var handles []*activeTaskHandle
		for _, h := range m.active {
			if rootKeys[pathCompareKey(h.root)] {
				handles = append(handles, h)
			}
		}
		for _, h := range m.finalizing {
			if rootKeys[pathCompareKey(h.root)] {
				handles = append(handles, h)
			}
		}
		m.mu.Unlock()
		if len(handles) == 0 {
			return
		}
		for _, h := range handles {
			h.cancel()
		}
		for _, h := range handles {
			<-h.done
		}
	}
}

func (m *Manager) ejectDiskAndDetachRoots(ctx context.Context, targetPath string, affectedRoots []string) (diskLabel string, ejected []string, offline bool, err error) {
	ejectFn := m.opts.EjectDiskFunc
	var ejectErr error
	if ejectFn != nil {
		diskLabel, ejectErr = ejectFn(ctx, targetPath)
	} else {
		diskLabel, ejectErr = ejectDiskForPath(ctx, targetPath, m.stateDir)
	}

	offline = errors.Is(ejectErr, errDiskAlreadyOffline)
	if ejectErr != nil && !offline {
		m.appendLog(fmt.Sprintf("⚠ 安全退出磁盘失败（%s）：%v", targetPath, ejectErr))
		return diskLabel, nil, false, ejectErr
	}

	for _, r := range affectedRoots {
		if _, removed := m.library.RemoveRoot(r); removed {
			ejected = append(ejected, r)
		}
	}
	if diskLabel == "" {
		_, diskLabel = resolveDiskIdentity(targetPath)
	}
	if offline {
		m.appendLog(fmt.Sprintf("磁盘 %s 已离线，已从上传目录移除 %d 个挂载项", diskLabel, len(ejected)))
	} else {
		m.appendLog(fmt.Sprintf("磁盘 %s 已安全卸载，可放心拔出（已移除 %d 个挂载目录）", diskLabel, len(ejected)))
	}
	return diskLabel, ejected, offline, nil
}

// EjectDiskPath 对指定路径所在物理磁盘执行系统级安全卸载（供未启用上传管理器时的兜底调用）
func EjectDiskPath(ctx context.Context, rootPath, stateDir string) (diskLabel string, offline bool, err error) {
	label, e := ejectDiskForPath(ctx, rootPath, stateDir)
	if errors.Is(e, errDiskAlreadyOffline) {
		return label, true, nil
	}
	return label, false, e
}

// SafeEjectPaths 对任意一组目录路径按物理磁盘去重并执行系统级安全卸载：
// 若目标磁盘上有已挂载的上传目录，会自动中止扫描与在途上传（保留断点）并移除挂载项；
// 若目标磁盘未在上传列表中，仍直接执行系统级卸载。
func (m *Manager) SafeEjectPaths(ctx context.Context, rawPaths []string) (EjectDiskResult, error) {
	type diskGroup struct {
		target string
		roots  []string
	}
	groupIndex := make(map[string]int, len(rawPaths))
	groups := make([]diskGroup, 0, len(rawPaths))
	allAffectedRoots := make([]string, 0, len(rawPaths))
	seenAffected := make(map[string]bool)

	for _, raw := range rawPaths {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			continue
		}
		related := m.RelatedRootsForDisk(trimmed)
		diskKey, _ := resolveDiskIdentity(trimmed)
		if diskKey == "" {
			diskKey = pathCompareKey(trimmed)
		}
		if _, ok := groupIndex[diskKey]; !ok {
			groupIndex[diskKey] = len(groups)
			groups = append(groups, diskGroup{
				target: trimmed,
				roots:  related,
			})
		} else {
			idx := groupIndex[diskKey]
			groups[idx].roots = append(groups[idx].roots, related...)
		}
		for _, r := range related {
			k := pathCompareKey(r)
			if k != "" && !seenAffected[k] {
				seenAffected[k] = true
				allAffectedRoots = append(allAffectedRoots, r)
			}
		}
	}
	if len(groups) == 0 {
		return EjectDiskResult{}, fmt.Errorf("缺少待安全退出的目录路径")
	}

	m.cancelActiveScan()
	m.stopTasksForRoots(allAffectedRoots)

	var (
		ejectedRoots []string
		ejectedDisks []string
		errs         []string
		allOffline   = true
	)
	for _, g := range groups {
		diskLabel, ejected, offline, err := m.ejectDiskAndDetachRoots(ctx, g.target, g.roots)
		if err != nil {
			errs = append(errs, err.Error())
			allOffline = false
			continue
		}
		if !offline {
			allOffline = false
		}
		if diskLabel != "" {
			ejectedDisks = append(ejectedDisks, diskLabel)
		}
		ejectedRoots = append(ejectedRoots, ejected...)
	}

	if len(ejectedRoots) > 0 {
		saveUploadDirectoriesWithStore(m.store, m.stateDir, m.library.Roots())
	}
	m.sse.Notify()

	joinedDisks := strings.Join(ejectedDisks, "、")
	if len(errs) > 0 {
		return EjectDiskResult{
			DiskLabel:    joinedDisks,
			EjectedDisks: ejectedDisks,
			EjectedRoots: ejectedRoots,
		}, fmt.Errorf("%s", strings.Join(errs, "；"))
	}
	var msg string
	if allOffline {
		msg = fmt.Sprintf("磁盘 %s 已离线", joinedDisks)
	} else if len(ejectedDisks) > 1 {
		msg = fmt.Sprintf("已安全卸载全部磁盘（%s），可放心拔出", joinedDisks)
	} else {
		msg = fmt.Sprintf("磁盘 %s 已安全卸载，可放心拔出", joinedDisks)
	}
	return EjectDiskResult{
		DiskLabel:    joinedDisks,
		EjectedDisks: ejectedDisks,
		EjectedRoots: ejectedRoots,
		Offline:      allOffline,
		Message:      msg,
	}, nil
}

// SafeEjectRoot 对指定已挂载目录所在磁盘执行一键安全退出：
// 先中止扫描并安全停止该物理盘上所有挂载目录的在途上传（保留断点），再调用系统级磁盘卸载；
// 卸载成功（或磁盘已离线）后从已挂载目录列表移除该盘全部目录并持久化。
func (m *Manager) SafeEjectRoot(ctx context.Context, rootPath string) (EjectDiskResult, error) {
	trimmed := strings.TrimSpace(rootPath)
	if trimmed == "" {
		return EjectDiskResult{}, fmt.Errorf("缺少待安全退出的目录路径")
	}
	affectedRoots := m.RelatedRootsForDisk(trimmed)
	m.cancelActiveScan()
	m.stopTasksForRoots(affectedRoots)

	diskLabel, ejected, offline, err := m.ejectDiskAndDetachRoots(ctx, trimmed, affectedRoots)
	if err != nil {
		m.sse.Notify()
		return EjectDiskResult{}, err
	}
	saveUploadDirectoriesWithStore(m.store, m.stateDir, m.library.Roots())
	m.sse.Notify()

	var msg string
	if offline {
		msg = fmt.Sprintf("磁盘 %s 已离线，已移除 %d 个挂载目录", diskLabel, len(ejected))
	} else {
		msg = fmt.Sprintf("磁盘 %s 已安全卸载，可放心拔出", diskLabel)
	}
	return EjectDiskResult{
		State:        m.State(),
		DiskLabel:    diskLabel,
		EjectedRoots: ejected,
		Offline:      offline,
		Message:      msg,
	}, nil
}

// SafeEjectAllRoots 按物理磁盘去重，一次性停止任务后依次安全卸载全部已挂载磁盘（仅落盘一次 SQLite 与构造一次状态快照）
func (m *Manager) SafeEjectAllRoots(ctx context.Context) (EjectDiskResult, error) {
	snap := m.library.Snapshot()
	if len(snap.Directories) == 0 {
		return EjectDiskResult{
			State:   m.State(),
			Message: "当前没有已挂载的上传目录",
		}, nil
	}

	type diskGroup struct {
		target string
		roots  []string
	}
	groupIndex := make(map[string]int, len(snap.Directories))
	groups := make([]diskGroup, 0, len(snap.Directories))
	allRoots := make([]string, 0, len(snap.Directories))
	for _, d := range snap.Directories {
		allRoots = append(allRoots, d.Path)
		key := d.DiskKey
		if key == "" {
			key = pathCompareKey(d.Path)
		}
		if idx, ok := groupIndex[key]; ok {
			groups[idx].roots = append(groups[idx].roots, d.Path)
		} else {
			groupIndex[key] = len(groups)
			groups = append(groups, diskGroup{
				target: d.Path,
				roots:  []string{d.Path},
			})
		}
	}

	m.cancelActiveScan()
	m.stopTasksForRoots(allRoots)

	var (
		ejectedRoots []string
		ejectedDisks []string
		errs         []string
	)
	for _, g := range groups {
		diskLabel, ejected, _, err := m.ejectDiskAndDetachRoots(ctx, g.target, g.roots)
		if err != nil {
			errs = append(errs, err.Error())
			continue
		}
		if diskLabel != "" {
			ejectedDisks = append(ejectedDisks, diskLabel)
		}
		ejectedRoots = append(ejectedRoots, ejected...)
	}

	if len(ejectedRoots) > 0 {
		saveUploadDirectoriesWithStore(m.store, m.stateDir, m.library.Roots())
	}
	m.sse.Notify()

	if len(errs) > 0 {
		return EjectDiskResult{
			State:        m.State(),
			DiskLabel:    strings.Join(ejectedDisks, "、"),
			EjectedRoots: ejectedRoots,
		}, fmt.Errorf("部分磁盘安全退出失败：%s", strings.Join(errs, "；"))
	}
	msg := fmt.Sprintf("已安全卸载全部磁盘（%s），可放心拔出", strings.Join(ejectedDisks, "、"))
	return EjectDiskResult{
		State:        m.State(),
		DiskLabel:    strings.Join(ejectedDisks, "、"),
		EjectedRoots: ejectedRoots,
		Message:      msg,
	}, nil
}

// RefreshLibrary 重新扫描所有已挂载的上传目录（按挂载盘各自单线程顺序扫描，仅核对云端状态，不自动上传）
func (m *Manager) RefreshLibrary(ctx context.Context) (LiveStateSnapshot, error) {
	scanCtx, gen, finish := m.beginScan(ctx)
	defer finish()

	roots := m.library.Roots()
	rootLabel := formatScanRootLabel(roots)
	started := time.Now()
	m.appendLog("开始刷新已挂载上传目录 …")
	m.setScanProgress(gen, &UploadScanProgress{
		Active:     true,
		Action:     "refresh",
		Root:       rootLabel,
		Phase:      "discovering",
		TotalRoots: len(roots),
	})

	snap, err := m.library.ScanWithContext(scanCtx, m.makeScanProgressCallback(gen, "refresh", rootLabel))
	if err != nil {
		return LiveStateSnapshot{}, err
	}
	m.syncLibraryToStatsStore(snap)
	m.appendLog(fmt.Sprintf("已刷新 %d 个上传目录：共 %d 条数据（耗时 %s）", len(snap.Directories), len(snap.Episodes), formatElapsed(time.Since(started))))
	m.sse.Notify()
	if cSnap := m.cloud.Snapshot(); !cSnap.Locked && cSnap.LoggedIn {
		m.triggerBackgroundReconcile(snap)
	}
	return m.State(), nil
}

// PauseAll 全局立即暂停上传队列并停止当前正在执行的传输（保留断点）
func (m *Manager) PauseAll() LiveStateSnapshot {
	return m.PauseWithMode(PauseModeImmediate)
}

// PauseWithMode 按指定模式暂停上传：
// - immediate（默认）：立即中止当前在途传输并保留断点；
// - after_active：停止派发新任务，等待当前正在上传/收尾中的任务全部结束后自动进入完全暂停。
func (m *Manager) PauseWithMode(mode string) LiveStateSnapshot {
	norm := strings.ToLower(strings.TrimSpace(mode))
	if norm == PauseModeAfterActive {
		m.mu.Lock()
		activeCount := len(m.active) + len(m.finalizing)
		m.paused = true
		if activeCount > 0 {
			m.pauseDraining = true
			m.mu.Unlock()
			m.appendLog(fmt.Sprintf("已设为等待当前 %d 条在途上传结束后暂停（不再启动新任务）", activeCount))
			m.sse.Notify()
			return m.State()
		}
		m.pauseDraining = false
		m.mu.Unlock()
		m.meter.Reset()
		m.appendLog("当前无正在上传中的任务，已暂停上传队列")
		m.sse.Notify()
		return m.State()
	}

	m.mu.Lock()
	m.paused = true
	m.pauseDraining = false
	m.mu.Unlock()
	m.stopActiveTasks()
	m.mu.Lock()
	clear(m.netWaitNotices)
	m.mu.Unlock()
	m.meter.Reset()
	m.appendLog("已立即暂停全部上传任务（已保留续传断点）")
	m.sse.Notify()
	return m.State()
}

// ResumeAll 恢复全局上传并唤醒队列
func (m *Manager) ResumeAll() LiveStateSnapshot {
	m.mu.Lock()
	wasDraining := m.pauseDraining
	m.paused = false
	m.pauseDraining = false
	batchQC := m.batchQCActive
	m.mu.Unlock()
	if wasDraining {
		m.appendLog("已取消等待暂停并恢复上传调度")
	} else {
		m.appendLog("已恢复上传调度")
	}
	if batchQC && m.cloud.AssertAllowed() == nil {
		m.triggerBatchQCAutoEnqueue()
	}
	m.wake()
	m.sse.Notify()
	return m.State()
}

// finishPauseDrainingIfIdleLocked 在持锁状态下检测“等待当前传完后暂停”是否已全部收尾
func (m *Manager) finishPauseDrainingIfIdleLocked() bool {
	if m.pauseDraining && len(m.active) == 0 && len(m.finalizing) == 0 {
		m.pauseDraining = false
		return true
	}
	return false
}

// cancelAndWaitTask 将指定条目移出队列并循环取消/等待其活跃上传与收尾任务彻底退出，
// 防止 active -> finalizing 交接窗口遗漏取消导致与后续撤销/重置发生竞态。
// 返回值表示是否实际中止了运行中的活跃上传或收尾任务（仅在队列中等待尚未开始上传时返回 false）。
func (m *Manager) cancelAndWaitTask(normID string) bool {
	var interruptedActive bool
	for {
		m.mu.Lock()
		m.cancelled[normID] = true
		if _, existed := m.queue[normID]; existed {
			delete(m.queue, normID)
			m.queueEpoch++
		}
		handle := m.active[normID]
		finHandle := m.finalizing[normID]
		m.mu.Unlock()
		if handle == nil && finHandle == nil {
			return interruptedActive
		}
		interruptedActive = true
		if handle != nil {
			handle.cancel()
			<-handle.done
		}
		if finHandle != nil {
			finHandle.cancel()
			<-finHandle.done
		}
	}
}

// CancelID 撤销指定条目的上传（停止其活跃传输并从队列移除）。
// 若尚未真正开始上传（如仅在排队中、已传输字节为 0），则直接清理任务记录回到「等待上传」状态，避免误显示「已取消」。
func (m *Manager) CancelID(id string) LiveStateSnapshot {
	normID := strings.ReplaceAll(strings.TrimSpace(id), "\\", "/")
	prev, _ := m.cloud.GetUploadState(normID)
	interruptedActive := m.cancelAndWaitTask(normID)
	cur, _ := m.cloud.GetUploadState(normID)
	startedUpload := prev.TransferredBytes > 0 || cur.TransferredBytes > 0 ||
		(interruptedActive && (prev.Status == "uploading" || prev.Status == "verifying" || cur.Status == "uploading" || cur.Status == "verifying"))
	if startedUpload {
		m.cloud.UpdateUploadState(normID, func(st *UploadTaskState) {
			st.Status = "cancelled"
			st.Error = ""
			st.RetryAtUnixMs = 0
			st.RetryCount = 0
			st.ManualRetryOnly = false
			st.SpeedBytesPerSecond = 0
		}, true)
		m.appendLog(fmt.Sprintf("已撤销上传：%s", normID))
	} else {
		m.cloud.DeleteUploadState(normID)
		m.appendLog(fmt.Sprintf("已移出上传队列（尚未开始上传）：%s", normID))
	}
	m.wake()
	m.sse.Notify()
	return m.State()
}

// EnqueueIDs 手动将指定条目的合格数据核对质检记录后加入上传队列
func (m *Manager) EnqueueIDs(ids []string) (ReconcileResult, error) {
	if err := m.cloud.AssertAllowed(); err != nil {
		return ReconcileResult{}, err
	}
	sess, ok := m.cloud.CurrentSessionCopy()
	if !ok {
		return ReconcileResult{}, fmt.Errorf("请先登录云端账号")
	}

	res := ReconcileResult{}
	for _, rawID := range ids {
		row, err := m.library.Locate(rawID)
		if err != nil {
			res.Errors = append(res.Errors, ReconcileError{ID: rawID, Error: err.Error()})
			continue
		}
		if row.Status != "pass" {
			res.Errors = append(res.Errors, ReconcileError{ID: row.ID, Error: "只有已标为 pass 的合格数据可以上传"})
			continue
		}
		sourceID := strings.ReplaceAll(row.ID, "\\", "/")
		if _, cached := m.cloud.HasReview(sourceID, row.UUID); !cached {
			ident, ierr := ComputeRecordingIdentity(row.Directory, row.File)
			if ierr != nil {
				res.Errors = append(res.Errors, ReconcileError{ID: row.ID, Error: ierr.Error()})
				continue
			}
			stResp, serr := m.cloud.CheckUploadsStatus(m.ctx, UploadStatusRequest{
				Sources: []UploadStatusSource{{SourceID: sourceID, Identity: ident}},
			})
			if serr != nil {
				res.Errors = append(res.Errors, ReconcileError{ID: row.ID, Error: serr.Error()})
				continue
			}
			res.Checked++
			if len(stResp.Uploads) > 0 {
				conf := stResp.Uploads[0]
				if _, cerr := m.completeLocalReceipt(row, conf.UploadID, conf.Prefix, conf.CompletedAt); cerr != nil {
					res.Errors = append(res.Errors, ReconcileError{ID: row.ID, Error: cerr.Error()})
					continue
				}
				res.Confirmed++
				continue
			}
			if len(stResp.Reviews) > 0 && stResp.Reviews[0].Status == "pass" && (stResp.Reviews[0].UserID == sess.User.ID || stResp.Reviews[0].Resumable) {
				m.cloud.SaveReviewCache(sourceID, stResp.Reviews[0])
			} else {
				metaBundle, loadErr := LoadEpisodeMetadataWithStore(m.store, m.legacyRecoveryRoot(), row.Directory)
				if loadErr == nil && len(metaBundle.Meta) > 0 && metaBundle.Inspection != nil && metaBundle.Inspection.Status == "pass" {
					insp := metaBundle.Inspection.Inspector
					if insp == nil || (insp.ID != "" && insp.ID != sess.User.ID) || (insp.ID == "" && insp.Username != sess.User.Username) {
						name := "（未知）"
						if insp != nil && insp.Username != "" {
							name = insp.Username
						}
						res.Errors = append(res.Errors, ReconcileError{
							ID:    row.ID,
							Error: fmt.Sprintf("此条尚未上传，请使用原质检账号 %s 恢复上传；不会将旧质检时长计入当前账号。", name),
						})
						continue
					}
					if syncErr := m.cloud.RecordReview(m.ctx, buildReviewSubmission(row, metaBundle, "pass")); syncErr != nil {
						res.Errors = append(res.Errors, ReconcileError{ID: row.ID, Error: syncErr.Error()})
						continue
					}
				}
			}
		}

		queued, err := m.enqueueRow(row)
		if err != nil {
			res.Errors = append(res.Errors, ReconcileError{ID: row.ID, Error: err.Error()})
			continue
		}
		if queued {
			res.Queued++
		} else {
			res.Confirmed++
		}
	}
	m.wake()
	m.sse.Notify()
	return res, nil
}

// RetryID 立即重试指定失败或暂停条目
func (m *Manager) RetryID(id string) (ReconcileResult, error) {
	return m.EnqueueIDs([]string{id})
}

// RetryFailed 批量重试上传失败的合格数据（ids 为空时自动筛选当前所有 status=="error" 且可重试条目）
func (m *Manager) RetryFailed(ids []string) (ReconcileResult, error) {
	if err := m.cloud.AssertAllowed(); err != nil {
		return ReconcileResult{}, err
	}
	if _, ok := m.cloud.CurrentSessionCopy(); !ok {
		return ReconcileResult{}, fmt.Errorf("请先登录云端账号")
	}

	var targetIDs []string
	if len(ids) > 0 {
		seen := make(map[string]struct{}, len(ids))
		targetIDs = make([]string, 0, len(ids))
		for _, raw := range ids {
			norm := strings.ReplaceAll(strings.TrimSpace(raw), "\\", "/")
			if norm == "" {
				continue
			}
			if _, ok := seen[norm]; ok {
				continue
			}
			seen[norm] = struct{}{}
			targetIDs = append(targetIDs, norm)
		}
	} else {
		libSnap := m.library.Snapshot()
		for _, ep := range libSnap.Episodes {
			if ep.Status != "pass" || ep.Uploaded || ep.Error != "" || m.isInFlight(ep.ID) {
				continue
			}
			st, ok := m.cloud.GetUploadState(ep.ID)
			if !ok || st.Status != "error" {
				continue
			}
			targetIDs = append(targetIDs, ep.ID)
		}
	}

	if len(targetIDs) == 0 {
		return ReconcileResult{}, nil
	}
	m.appendLog(fmt.Sprintf("已触发批量重试失败项：%d 条", len(targetIDs)))
	return m.EnqueueIDs(targetIDs)
}

func (m *Manager) enqueueRow(row EpisodeRow) (bool, error) {
	if row.Status != "pass" {
		return false, fmt.Errorf("只有已标为 pass 的合格数据可以上传")
	}
	if err := ValidateEpisodeForUpload(row); err != nil {
		return false, err
	}
	if rec, err := ReadUploadReceipt(row.Directory, row.File); err == nil && rec != nil {
		return false, nil
	}

	m.mu.Lock()
	delete(m.cancelled, row.ID)
	if _, isActive := m.active[row.ID]; isActive {
		m.mu.Unlock()
		return false, nil
	}
	if _, isFin := m.finalizing[row.ID]; isFin {
		m.mu.Unlock()
		return false, nil
	}
	if _, inQ := m.queue[row.ID]; inQ {
		st, _ := m.cloud.GetUploadState(row.ID)
		if st.Status != "error" && st.Status != "paused" {
			m.mu.Unlock()
			return false, nil
		}
	}
	startingFreshBatch := len(m.active) == 0 && len(m.finalizing) == 0 && len(m.queue) == 0
	if startingFreshBatch {
		m.batchDoneBytes = 0
		clear(m.batchCompleted)
		clear(m.batchFailed)
	}
	m.queue[row.ID] = row
	m.queueEpoch++
	m.mu.Unlock()
	if startingFreshBatch {
		m.meter.Reset()
	}

	m.cloud.UpdateUploadState(row.ID, func(st *UploadTaskState) {
		st.UUID = row.UUID
		st.Status = "queued"
		st.Error = ""
		st.RetryAtUnixMs = 0
		st.RetryCount = 0
		st.ManualRetryOnly = false
	}, true)
	return true, nil
}

func (m *Manager) isInFlight(id string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.active[id]; ok {
		return true
	}
	_, ok := m.finalizing[id]
	return ok
}

func (m *Manager) isReserved(id string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.active[id]; ok {
		return true
	}
	if _, ok := m.finalizing[id]; ok {
		return true
	}
	_, ok := m.queue[id]
	return ok
}

func (m *Manager) isPaused() bool {
	m.mu.Lock()
	paused := m.paused
	m.mu.Unlock()
	return paused
}

func (m *Manager) isBatchQCActive() bool {
	m.mu.Lock()
	active := m.batchQCActive
	m.mu.Unlock()
	return active
}

func (m *Manager) syncFileLimiter(pkgConcurrency int) {
	if m.isBatchQCActive() {
		m.fileLimiter.SetLimit(fileConcurrencyForPackages(1))
		return
	}
	m.fileLimiter.SetLimit(fileConcurrencyForPackages(pkgConcurrency))
}

// SetBatchQCMode 切换批量质检单条自动上传模式：
// 开启时将上传并发收敛为 1（严格一条一条串行上传）并自动将已有合格未上传数据加入队列；
// 关闭时自动恢复用户设置的并发包数并唤醒队列提速上传。
func (m *Manager) SetBatchQCMode(active bool) LiveStateSnapshot {
	settings := m.Settings()
	m.mu.Lock()
	changed := m.batchQCActive != active
	m.batchQCActive = active
	paused := m.paused
	m.mu.Unlock()

	if changed {
		m.syncFileLimiter(settings.Concurrency)
		if active {
			m.appendLog("已进入批量质检模式：合格数据自动单条串行上传（并发 1）")
		} else {
			m.appendLog(fmt.Sprintf("已退出批量质检模式：恢复默认并发上传（并发 %d）", settings.Concurrency))
		}
	}
	if active {
		if !paused && m.cloud.AssertAllowed() == nil {
			m.triggerBatchQCAutoEnqueue()
		}
		m.wake()
	} else {
		m.wake()
		m.maybeDispatchBatchCompleted()
	}
	m.sse.Notify()
	return m.State()
}

func (m *Manager) triggerBatchQCAutoEnqueue() {
	if !m.batchQCEnqueueRunning.CompareAndSwap(false, true) {
		return
	}
	m.bgWG.Go(func() {
		defer m.batchQCEnqueueRunning.Store(false)
		m.autoEnqueueExistingPassForBatchQC()
	})
}

// autoEnqueueExistingPassForBatchQC 在进入批量质检时将磁盘已有合格未上传数据核对并加入单条上传队列（绝不自动验收 pending 数据）
func (m *Manager) autoEnqueueExistingPassForBatchQC() {
	if m.ctx.Err() != nil || !m.isBatchQCActive() || m.isPaused() || m.cloud.AssertAllowed() != nil {
		return
	}
	sess, ok := m.cloud.CurrentSessionCopy()
	if !ok {
		return
	}
	libSnap := m.library.Snapshot()
	nowMs := time.Now().UnixMilli()
	var rows []EpisodeRow
	for _, ep := range libSnap.Episodes {
		if ep.Status != "pass" || ep.Uploaded || ep.Error != "" || m.isReserved(ep.ID) {
			continue
		}
		if prevState, hasPrev := m.cloud.GetUploadState(ep.ID); hasPrev && (prevState.ManualRetryOnly || prevState.RetryAtUnixMs > nowMs) {
			continue
		}
		rows = append(rows, ep)
	}
	if len(rows) == 0 {
		return
	}

	queuedTotal := 0
	for offset := 0; offset < len(rows); offset += 100 {
		if m.ctx.Err() != nil || !m.isBatchQCActive() || m.isPaused() || m.cloud.AssertAllowed() != nil {
			break
		}
		end := min(offset+100, len(rows))
		batch := rows[offset:end]

		var sources []UploadStatusSource
		for _, row := range batch {
			sourceID := strings.ReplaceAll(row.ID, "\\", "/")
			if _, cached := m.cloud.HasReview(sourceID, row.UUID); cached {
				continue
			}
			ident, ierr := ComputeRecordingIdentity(row.Directory, row.File)
			if ierr != nil {
				continue
			}
			sources = append(sources, UploadStatusSource{
				SourceID: sourceID,
				Identity: ident,
			})
		}

		confirmedMap := make(map[string]UploadStatusConfirmed)
		reviewMap := make(map[string]CloudReviewRecord)
		if len(sources) > 0 {
			stResp, serr := m.cloud.CheckUploadsStatus(m.ctx, UploadStatusRequest{Sources: sources})
			if serr == nil {
				for _, u := range stResp.Uploads {
					confirmedMap[u.SourceID] = u
				}
				for _, r := range stResp.Reviews {
					reviewMap[r.SourceID] = r
				}
			}
		}

		batchQueued := 0
		for _, row := range batch {
			if m.ctx.Err() != nil || !m.isBatchQCActive() || m.isPaused() || m.cloud.AssertAllowed() != nil {
				break
			}
			if m.isReserved(row.ID) {
				continue
			}
			sourceID := strings.ReplaceAll(row.ID, "\\", "/")
			if conf, ok := confirmedMap[sourceID]; ok {
				_, _ = m.completeLocalReceipt(row, conf.UploadID, conf.Prefix, conf.CompletedAt)
				continue
			}
			if rev, hasRev := reviewMap[sourceID]; hasRev && rev.Status == "pass" && (rev.UserID == sess.User.ID || rev.Resumable) {
				m.cloud.SaveReviewCache(sourceID, rev)
			} else if _, cached := m.cloud.HasReview(sourceID, row.UUID); !cached {
				metaBundle, loadErr := LoadEpisodeMetadataWithStore(m.store, m.legacyRecoveryRoot(), row.Directory)
				if loadErr != nil || len(metaBundle.Meta) == 0 || metaBundle.Inspection == nil || metaBundle.Inspection.Status != "pass" {
					continue
				}
				insp := metaBundle.Inspection.Inspector
				if insp == nil || (insp.ID != "" && insp.ID != sess.User.ID) || (insp.ID == "" && insp.Username != sess.User.Username) {
					continue
				}
				if syncErr := m.cloud.RecordReview(m.ctx, buildReviewSubmission(row, metaBundle, "pass")); syncErr != nil {
					continue
				}
			}
			if q, qerr := m.enqueueRow(row); qerr == nil && q {
				batchQueued++
				queuedTotal++
			}
		}
		if batchQueued > 0 {
			m.wake()
			m.sse.Notify()
		}
	}
	if queuedTotal > 0 {
		m.appendLog(fmt.Sprintf("批量质检自动入队：已将 %d 条合格数据加入单条串行上传队列", queuedTotal))
	}
}

func (m *Manager) enqueueBackLocked(row EpisodeRow) {
	m.queue[row.ID] = row
	m.queueEpoch++
}

// selectQueuedRowsLocked 按数据条目 ID 升序从待传队列挑选最多 limit 条就绪数据（不跨盘重排）
func (m *Manager) selectQueuedRowsLocked(nowMs int64, limit int, prune bool) []EpisodeRow {
	if limit <= 0 || len(m.queue) == 0 {
		return nil
	}
	ids := make([]string, 0, len(m.queue))
	for id := range m.queue {
		ids = append(ids, id)
	}
	sort.Strings(ids)

	picked := make([]EpisodeRow, 0, min(limit, len(ids)))
	for _, id := range ids {
		if len(picked) >= limit {
			break
		}
		if _, isActive := m.active[id]; isActive {
			continue
		}
		if _, isFin := m.finalizing[id]; isFin {
			continue
		}
		st, _ := m.cloud.GetUploadState(id)
		if st.ManualRetryOnly {
			if prune {
				delete(m.queue, id)
				m.queueEpoch++
			}
			continue
		}
		if st.RetryAtUnixMs > nowMs {
			continue
		}
		if st.Status == "completed" || st.Status == "complete" || st.Status == "success" || st.Status == "cancelled" {
			if prune {
				delete(m.queue, id)
				m.queueEpoch++
			}
			continue
		}
		picked = append(picked, m.queue[id])
	}
	return picked
}

func (m *Manager) onCloudStateChanged() {
	snap := m.cloud.Snapshot()

	m.mu.Lock()
	prevObserved := m.cloudStateObserved
	prevLocked := m.lastCloudLocked
	prevHardLock := m.lastCloudHardLock
	m.cloudStateObserved = true
	m.lastCloudLocked = snap.Locked
	m.lastCloudHardLock = snap.HardLocked
	activeCount := len(m.active)
	inFlightCount := activeCount + len(m.finalizing)
	m.mu.Unlock()

	if snap.Locked {
		if snap.HardLocked {
			// 硬锁定（401/426/设备停用/登出或宽限期届满）：立即异步中止全部在途传输并保留断点；
			// 不在回调里同步等待 <-h.done，防止由上传协程内部 AssertAllowed -> CheckLease 触发时自锁。
			if prevObserved && (!prevLocked || !prevHardLock) {
				if snap.LeaseGraceExpired {
					if inFlightCount > 0 {
						m.appendLog(fmt.Sprintf("⛔ 云端租约持续超时已超过 %ds 宽限期，已安全中止 %d 个在途任务并保留断点", int(m.cloud.LeaseGrace().Seconds()), inFlightCount))
					} else {
						m.appendLog(fmt.Sprintf("⛔ 云端租约持续超时已超过 %ds 宽限期，已锁定上传调度并等待自动重连", int(m.cloud.LeaseGrace().Seconds())))
					}
				} else if snap.LockReason != "" {
					if inFlightCount > 0 {
						m.appendLog(fmt.Sprintf("⛔ 云端强制锁定，已立即中止 %d 个在途任务并保留断点：%s", inFlightCount, snap.LockReason))
					} else if snap.LoggedIn {
						m.appendLog(fmt.Sprintf("⛔ 云端强制锁定：%s", snap.LockReason))
					}
				}
			}
			m.cancelActiveTasks()
		} else {
			// 仅控制面网络超时导致的软租约过期：阻止新包调度，但在宽限期内不误杀已在传 OSS 的任务。
			if !prevObserved || !prevLocked {
				if activeCount > 0 {
					m.appendLog(fmt.Sprintf("⚠ 云端租约校验暂时超时，已暂停新包调度；%d 个在途 OSS 传输进入 %ds 网络抖动宽限期（不断流）", activeCount, int(m.cloud.LeaseGrace().Seconds())))
				} else if snap.LoggedIn {
					m.appendLog(fmt.Sprintf("⚠ 云端租约校验暂时超时，正在自动重连：%s", snap.LockReason))
				}
			}
		}
	} else {
		if prevObserved && prevLocked {
			m.appendLog("✔ 云端租约连接已恢复，自动继续上传调度")
		}
		if m.isBatchQCActive() && !m.isPaused() {
			m.triggerBatchQCAutoEnqueue()
		}
		m.wake()
	}
	m.sse.Notify()
}

func (m *Manager) cancelActiveTasks() {
	m.mu.Lock()
	handles := make([]*activeTaskHandle, 0, len(m.active)+len(m.finalizing))
	for _, h := range m.active {
		handles = append(handles, h)
	}
	for _, h := range m.finalizing {
		handles = append(handles, h)
	}
	m.mu.Unlock()
	for _, h := range handles {
		h.cancel()
	}
}

func (m *Manager) stopActiveTasks() {
	for {
		m.mu.Lock()
		handles := make([]*activeTaskHandle, 0, len(m.active)+len(m.finalizing))
		for _, h := range m.active {
			handles = append(handles, h)
		}
		for _, h := range m.finalizing {
			handles = append(handles, h)
		}
		m.mu.Unlock()
		if len(handles) == 0 {
			return
		}
		for _, h := range handles {
			h.cancel()
		}
		for _, h := range handles {
			<-h.done
		}
	}
}

func (m *Manager) wake() {
	cSnap := m.cloud.Snapshot()
	if cSnap.Locked || !cSnap.LoggedIn || m.ctx.Err() != nil {
		return
	}
	settings := m.Settings()
	finLimit := finalizingLimitForPackages(settings.Concurrency)

	m.mu.Lock()
	if m.paused {
		m.mu.Unlock()
		return
	}
	var slots int
	if m.batchQCActive {
		// 批量质检期间严格单条串行上传（含收尾阶段），一次仅允许 1 条数据在途
		slots = 1 - (len(m.active) + len(m.finalizing))
	} else {
		slots = settings.Concurrency - len(m.active)
		if len(m.finalizing) >= finLimit {
			slots = 0
		}
	}
	if slots > 0 {
		selected := m.selectQueuedRowsLocked(time.Now().UnixMilli(), slots, true)
		for _, row := range selected {
			delete(m.queue, row.ID)

			taskCtx, cancel := context.WithCancel(m.ctx)
			handle := &activeTaskHandle{
				cancel: cancel,
				done:   make(chan struct{}),
				root:   row.Root,
			}
			m.active[row.ID] = handle
			m.queueEpoch++
			m.bgWG.Add(1)
			go func(ep EpisodeRow, tctx context.Context, h *activeTaskHandle) {
				defer m.bgWG.Done()
				var handoff *episodeFinalizeJob
				defer func() {
					if handoff != nil {
						m.startFinalizingJob(handoff, h)
						h.cancel()
						close(h.done)
						m.wake()
						m.sse.NotifyTaskPatch(ep.ID)
						return
					}
					h.cancel()
					close(h.done)
					m.mu.Lock()
					if cur, ok := m.active[ep.ID]; ok && cur == h {
						delete(m.active, ep.ID)
						delete(m.netWaitNotices, ep.ID)
						m.queueEpoch++
					}
					drainedNow := m.finishPauseDrainingIfIdleLocked()
					m.mu.Unlock()
					if drainedNow {
						m.meter.Reset()
						m.appendLog("当前在途上传已全部结束，已自动暂停后续上传")
						m.sse.Notify()
					}
					m.wake()
					m.maybeDispatchBatchCompleted()
					m.sse.NotifyTaskPatch(ep.ID)
				}()
				handoff = m.processEpisode(tctx, ep, h)
			}(row, taskCtx, handle)
		}
	}
	shouldPrehash := len(m.queue) > 0
	m.mu.Unlock()
	if shouldPrehash {
		m.triggerPrehash()
	}
}

func (m *Manager) triggerPrehash() {
	if !m.prehashRunning.CompareAndSwap(false, true) {
		return
	}
	m.bgWG.Go(func() {
		defer m.prehashRunning.Store(false)
		m.runPrehashLoop()
	})
}

func (m *Manager) diskHashGateFor(dir string) chan struct{} {
	diskKey, _ := resolveDiskIdentity(dir)
	if diskKey == "" {
		diskKey = "__default__"
	}
	m.diskHashMu.Lock()
	defer m.diskHashMu.Unlock()
	if m.diskHashGates == nil {
		m.diskHashGates = make(map[string]chan struct{}, 4)
	}
	ch, ok := m.diskHashGates[diskKey]
	if !ok {
		ch = make(chan struct{}, 1)
		m.diskHashGates[diskKey] = ch
	}
	return ch
}

func (m *Manager) acquireDiskHashGate(dir string) hashGateAcquireFunc {
	ch := m.diskHashGateFor(dir)
	return func(ctx context.Context) (func(), error) {
		if ctx == nil {
			ch <- struct{}{}
			return func() { <-ch }, nil
		}
		select {
		case ch <- struct{}{}:
			return func() { <-ch }, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// waitForActiveHashing 让后台预计算主动礼让正在「校验/授权中」的活跃任务，避免抢占同一块外接 SSD 的读带宽。
func (m *Manager) waitForActiveHashing(ctx context.Context) bool {
	for m.activeHashWaiters.Load() > 0 {
		m.mu.Lock()
		paused := m.paused
		m.mu.Unlock()
		if paused {
			return false
		}
		timer := time.NewTimer(150 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return false
		case <-timer.C:
		}
	}
	return ctx.Err() == nil
}

// runPrehashLoop 在后台持续预热即将出队的下一批待传条目 SHA-256 写入 hashCache：
// 按与 wake 相同的 ID 顺序挑包，读块期间遇活跃任务需要哈希立即释放盘锁让路，并在有活跃上传或批量质检时轻度限速防抢占 SSD 读带宽。
func (m *Manager) runPrehashLoop() {
	warmed := make(map[string]struct{}, 32)
	for {
		if !m.waitForActiveHashing(m.ctx) {
			return
		}
		if m.ctx.Err() != nil {
			return
		}
		settings := m.Settings()
		lookAhead := max(settings.Concurrency*2, 6)

		m.mu.Lock()
		if m.paused || len(m.queue) == 0 {
			m.mu.Unlock()
			return
		}
		if m.batchQCActive {
			lookAhead = 1
		}
		// 仅保留仍在队列中的 warmed 记录，随队列推进持续向前预热后续待传包
		for id := range warmed {
			if _, ok := m.queue[id]; !ok {
				delete(warmed, id)
			}
		}
		candidates := m.selectQueuedRowsLocked(time.Now().UnixMilli(), lookAhead, false)
		m.mu.Unlock()

		var target *EpisodeRow
		for i := range candidates {
			if _, done := warmed[candidates[i].ID]; done {
				continue
			}
			ep := candidates[i]
			target = &ep
			break
		}
		if target == nil {
			return
		}

		completed, yielded := m.warmEpisodeHashCache(m.ctx, target.Directory)
		if yielded {
			continue
		}
		if !completed {
			return
		}
		warmed[target.ID] = struct{}{}
	}
}

func (m *Manager) warmEpisodeHashCache(ctx context.Context, directory string) (completed bool, yielded bool) {
	shouldYield := func() bool {
		return m.activeHashWaiters.Load() > 0 || m.isPaused()
	}
	var walk func(dirPath string) (bool, bool)
	walk = func(dirPath string) (bool, bool) {
		if ctx.Err() != nil || m.isPaused() {
			return false, false
		}
		entries, err := os.ReadDir(dirPath)
		if err != nil {
			return true, false
		}
		for _, entry := range entries {
			if ctx.Err() != nil || m.isPaused() {
				return false, false
			}
			name := entry.Name()
			if name == failMarkerFile || isIgnoredUploadEntry(name) {
				continue
			}
			typ := entry.Type()
			if typ&os.ModeSymlink != 0 {
				continue
			}
			fullPath := filepath.Join(dirPath, name)
			if typ == 0 {
				info, lerr := os.Lstat(fullPath)
				if lerr != nil || info.Mode()&os.ModeSymlink != 0 {
					continue
				}
				typ = info.Mode()
			}
			if typ.IsDir() {
				ok, y := walk(fullPath)
				if !ok || y {
					return ok, y
				}
				continue
			}
			if !typ.IsRegular() || isExcludedUploadMcap(name) {
				continue
			}
			if !m.waitForActiveHashing(ctx) {
				return false, false
			}
			var chunkPause time.Duration
			if m.isBatchQCActive() {
				// 批量质检播放视频期间放慢预哈希节奏，优先保障外接 SSD 顺序读流
				chunkPause = 8 * time.Millisecond
			} else if m.ActiveCount() > 0 {
				// 活跃传输期间每读完 4 MiB 轻度礼让 2ms，避免后台预哈希打满外接 SSD 读队列
				chunkPause = 2 * time.Millisecond
			}
			if _, _, err := computeFileSHA256WithOptions(ctx, fullPath, m.hashCache, fileHashOptions{
				acquire:     m.acquireDiskHashGate(directory),
				shouldYield: shouldYield,
				chunkPause:  chunkPause,
			}); err != nil {
				if errors.Is(err, errHashYielded) {
					return false, true
				}
				if ctx.Err() != nil {
					return false, false
				}
			}
		}
		return true, false
	}
	return walk(directory)
}

func (m *Manager) triggerCloudRefresh() {
	select {
	case m.cloudRefreshCh <- struct{}{}:
	default:
	}
}

// leaseLoop 独立维持云端 3 秒心跳续租并串行消费配置刷新信号，避免启动/改设置并发 Refresh 引发去重竞态
func (m *Manager) leaseLoop() {
	defer m.bgWG.Done()
	leaseTicker := time.NewTicker(3 * time.Second)
	defer leaseTicker.Stop()

	var leaseTickCount int
	for {
		select {
		case <-m.ctx.Done():
			return
		case <-m.cloudRefreshCh:
			if m.cloud.NeedsConfigRefresh() {
				_ = m.cloud.Refresh(m.ctx)
			}
		case <-leaseTicker.C:
			leaseTickCount++
			cSnap := m.cloud.Snapshot()
			if cSnap.Configured && (cSnap.LoggedIn || m.sse.hasClients() || leaseTickCount%5 == 0) {
				_ = m.cloud.Refresh(m.ctx)
			}
		}
	}
}

func (m *Manager) backgroundLoop() {
	defer m.bgWG.Done()
	wakeTicker := time.NewTicker(5 * time.Second)
	syncTicker := time.NewTicker(15 * time.Second)
	defer wakeTicker.Stop()
	defer syncTicker.Stop()

	for {
		select {
		case <-m.ctx.Done():
			return
		case <-wakeTicker.C:
			// 独立定时推进本地租约与宽限期状态，避免 /api/policy 网络挂起时延迟进入软锁或延迟触发 120s 宽限升级
			m.cloud.CheckLease()
			m.wake()
		case <-syncTicker.C:
			// 扫描进行中或目录尚未就绪时跳过，避免把占位空目录上报给云端或叠加外接盘 IO
			if m.scanActive.Load() {
				continue
			}
			libSnap := m.library.Snapshot()
			cSnap := m.cloud.Snapshot()
			m.mu.Lock()
			paused := m.paused
			m.mu.Unlock()
			if hasReadyDirectories(libSnap) && cSnap.LoggedIn && !cSnap.Locked && !paused {
				syncKey := m.bgSyncStateKey(cSnap)
				// 目录库版本与账号均未变化且未满兜底周期时跳过，避免每 15s 空闲反复随机读盘
				if !m.shouldRunPeriodicBgSync(syncKey) {
					continue
				}
				if m.bgSyncRunning.CompareAndSwap(false, true) {
					m.bgWG.Go(func() {
						defer m.bgSyncRunning.Store(false)
						m.syncAllPackages(m.ctx, libSnap)
						// 后台仅做只读状态对账与清单同步，不自动入队触发上传
						if _, err := m.Reconcile(m.ctx, ReconcileOptions{Retry: false, Enqueue: false}); err == nil && m.ctx.Err() == nil {
							m.recordBgSyncDone(syncKey)
						}
					})
				}
			}
		}
	}
}

// Reconcile 与云端核对已上传状态；当 opts.Enqueue 为 true 时才同步/恢复质检记录并将合格数据入队上传
func (m *Manager) Reconcile(ctx context.Context, opts ReconcileOptions) (ReconcileResult, error) {
	if err := m.cloud.AssertAllowed(); err != nil {
		return ReconcileResult{}, err
	}
	libSnap := m.library.Snapshot()
	if libSnap.Root == "" && len(libSnap.Directories) == 0 {
		return ReconcileResult{}, fmt.Errorf("请先打开包含任务目录的采集根目录")
	}

	m.reconcileMu.Lock()
	defer m.reconcileMu.Unlock()

	cSnap := m.cloud.Snapshot()
	sess, ok := m.cloud.CurrentSessionCopy()
	if !ok {
		return ReconcileResult{}, fmt.Errorf("请先登录云端账号")
	}
	automatic := cSnap.Policy != nil && cSnap.Policy.AutomaticAcceptance

	m.mu.Lock()
	m.reconciling = true
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		m.reconciling = false
		m.mu.Unlock()
		m.sse.Notify()
	}()

	result := ReconcileResult{}
	candidates := m.library.ReconcileCandidates(automatic, opts.IncludeUploaded)

	for offset := 0; offset < len(candidates); offset += 100 {
		if ctx.Err() != nil || m.cloud.AssertAllowed() != nil {
			break
		}
		end := min(offset+100, len(candidates))
		batch := candidates[offset:end]

		var available []UploadCandidate
		for _, cand := range batch {
			if cand.Error != "" {
				result.Errors = append(result.Errors, ReconcileError{ID: cand.Row.ID, Error: cand.Error})
				if opts.Enqueue {
					prevState, hasPrev := m.cloud.GetUploadState(cand.Row.ID)
					if m.isReserved(cand.Row.ID) || (!opts.Retry && hasPrev && (prevState.ManualRetryOnly || prevState.RetryAtUnixMs > time.Now().UnixMilli())) {
						continue
					}
					m.cloud.UpdateUploadState(cand.Row.ID, func(st *UploadTaskState) {
						st.Status = "error"
						st.Error = cand.Error
						st.RetryAtUnixMs = 0
						st.RetryCount = 0
						st.ManualRetryOnly = true
					}, true)
				}
				continue
			}
			available = append(available, cand)
		}
		if len(available) == 0 {
			continue
		}

		sources := make([]UploadStatusSource, 0, len(available))
		for _, cand := range available {
			sources = append(sources, UploadStatusSource{
				SourceID: strings.ReplaceAll(cand.Row.ID, "\\", "/"),
				Identity: cand.Identity,
			})
		}
		statusResp, err := m.cloud.CheckUploadsStatus(ctx, UploadStatusRequest{Sources: sources})
		if err != nil {
			for _, cand := range available {
				result.Errors = append(result.Errors, ReconcileError{ID: cand.Row.ID, Error: err.Error()})
			}
			continue
		}

		confirmedMap := make(map[string]UploadStatusConfirmed, len(statusResp.Uploads))
		for _, u := range statusResp.Uploads {
			confirmedMap[u.SourceID] = u
		}
		reviewMap := make(map[string]CloudReviewRecord, len(statusResp.Reviews))
		for _, r := range statusResp.Reviews {
			reviewMap[r.SourceID] = r
		}

		for _, cand := range available {
			if ctx.Err() != nil || m.cloud.AssertAllowed() != nil {
				break
			}
			result.Checked++
			sourceID := strings.ReplaceAll(cand.Row.ID, "\\", "/")

			// 本地已标“已上传”的条目：仅做云端复核，不删除本地回执、不触发入队上传
			if cand.Row.Uploaded {
				if conf, ok := confirmedMap[sourceID]; ok {
					result.Verified++
					prevState, hasPrev := m.cloud.GetUploadState(cand.Row.ID)
					if !hasPrev || prevState.Status != "completed" || prevState.Error != "" {
						m.cloud.UpdateUploadState(cand.Row.ID, func(st *UploadTaskState) {
							if st.UUID == "" {
								st.UUID = cand.Row.UUID
							}
							if conf.UploadID != "" {
								st.UploadID = conf.UploadID
							}
							if conf.Prefix != "" {
								st.Prefix = conf.Prefix
							}
							st.Status = "completed"
							st.Progress = 1
							if conf.CompletedAt != "" {
								st.CompletedAt = conf.CompletedAt
							}
							st.CurrentFile = ""
							st.Error = ""
							st.RetryAtUnixMs = 0
							st.RetryCount = 0
							st.ManualRetryOnly = false
							st.SpeedBytesPerSecond = 0
						}, true)
					}
				} else {
					result.MissingOnCloud++
					result.Errors = append(result.Errors, ReconcileError{
						ID:    cand.Row.ID,
						Error: "本地已标已上传（存在 .qc_upload.json），但云端未查到上传完成记录",
					})
				}
				continue
			}

			if conf, ok := confirmedMap[sourceID]; ok {
				if automatic {
					_ = m.library.MarkAccepted(cand.Row.ID)
				}
				if _, err := m.completeLocalReceipt(cand.Row, conf.UploadID, conf.Prefix, conf.CompletedAt); err != nil {
					result.Errors = append(result.Errors, ReconcileError{ID: cand.Row.ID, Error: err.Error()})
					continue
				}
				result.Confirmed++
				continue
			}

			rev, hasRev := reviewMap[sourceID]
			if hasRev && rev.Status == "pass" && (rev.UserID == sess.User.ID || rev.Resumable) {
				m.cloud.SaveReviewCache(sourceID, rev)
			}

			// 仅核对模式不触发自动验收、不入队、不自动开始上传
			if !opts.Enqueue {
				continue
			}

			row, err := m.library.Locate(cand.Row.ID)
			if err != nil || row.Status == "fail" || row.Uploaded || row.Error != "" {
				continue
			}

			prevState, hasPrev := m.cloud.GetUploadState(row.ID)
			if !opts.Retry && hasPrev && (prevState.ManualRetryOnly || prevState.RetryAtUnixMs > time.Now().UnixMilli()) {
				continue
			}

			if automatic && row.Status == "pending" {
				m.cloud.UpdateUploadState(row.ID, func(st *UploadTaskState) {
					st.Status = "preparing"
					st.Error = ""
					st.ManualRetryOnly = false
				}, true)
				if hasRev && rev.UploadStatus != "" {
					metaBundle, recErr := m.recoverCloudRecord(ctx, row)
					if recErr != nil {
						result.Errors = append(result.Errors, ReconcileError{ID: row.ID, Error: recErr.Error()})
						continue
					}
					if metaBundle.Inspection == nil || metaBundle.Inspection.Status != "pass" {
						continue
					}
					_ = m.library.MarkAccepted(row.ID)
				} else {
					if accErr := m.acceptAutomatically(ctx, row, sess.User); accErr != nil {
						result.Errors = append(result.Errors, ReconcileError{ID: row.ID, Error: accErr.Error()})
						m.recordTaskErrorState(row.ID, accErr)
						continue
					}
				}
				row, err = m.library.Locate(cand.Row.ID)
				if err != nil {
					continue
				}
			}

			if row.Status != "pass" {
				continue
			}

			if hasRev && rev.Status == "pass" && (rev.UserID == sess.User.ID || rev.Resumable) {
				m.cloud.SaveReviewCache(sourceID, rev)
			} else if _, cached := m.cloud.HasReview(sourceID, row.UUID); !cached {
				metaBundle, loadErr := LoadEpisodeMetadataWithStore(m.store, m.legacyRecoveryRoot(), row.Directory)
				if loadErr != nil || len(metaBundle.Meta) == 0 || metaBundle.Inspection == nil || metaBundle.Inspection.Status != "pass" {
					if m.isReserved(row.ID) {
						if opts.Retry {
							_, _ = m.enqueueRow(row)
						}
						continue
					}
					recovered, recErr := m.recoverCloudRecord(ctx, row)
					if recErr != nil {
						result.Errors = append(result.Errors, ReconcileError{ID: row.ID, Error: recErr.Error()})
						m.recordTaskErrorState(row.ID, recErr)
						continue
					}
					if recovered.Inspection == nil || recovered.Inspection.Status != "pass" {
						m.cloud.UpdateUploadState(row.ID, func(st *UploadTaskState) {
							st.Status = "cancelled"
							st.Error = ""
							st.RetryAtUnixMs = 0
							st.RetryCount = 0
							st.ManualRetryOnly = false
						}, true)
						continue
					}
					if q, qerr := m.enqueueRow(row); qerr == nil && q {
						result.Queued++
					}
					continue
				}

				insp := metaBundle.Inspection.Inspector
				if insp == nil || (insp.ID != "" && insp.ID != sess.User.ID) || (insp.ID == "" && insp.Username != sess.User.Username) {
					name := "（未知）"
					if insp != nil && insp.Username != "" {
						name = insp.Username
					}
					errMsg := fmt.Sprintf("此条尚未上传，请使用原质检账号 %s 恢复上传；不会将旧质检时长计入当前账号。", name)
					result.Errors = append(result.Errors, ReconcileError{ID: row.ID, Error: errMsg})
					m.recordTaskErrorState(row.ID, newManualFixError("%s", errMsg))
					continue
				}

				sub := buildReviewSubmission(row, metaBundle, "pass")
				if syncErr := m.cloud.RecordReview(ctx, sub); syncErr != nil {
					result.Errors = append(result.Errors, ReconcileError{ID: row.ID, Error: syncErr.Error()})
					continue
				}
			}

			if m.isReserved(row.ID) {
				if opts.Retry {
					if q, _ := m.enqueueRow(row); q {
						result.Queued++
					}
				}
				continue
			}
			if q, qerr := m.enqueueRow(row); qerr != nil {
				result.Errors = append(result.Errors, ReconcileError{ID: row.ID, Error: qerr.Error()})
			} else if q {
				result.Queued++
			}
		}
	}

	m.mu.Lock()
	resCopy := result
	m.lastReconcile = &resCopy
	m.mu.Unlock()

	if result.Queued > 0 || result.Confirmed > 0 || result.Verified > 0 || result.MissingOnCloud > 0 {
		if opts.Enqueue {
			m.appendLog(fmt.Sprintf("核对与入队：检查 %d 条，云端已确认 %d 条，加入上传队列 %d 条", result.Checked, result.Confirmed, result.Queued))
		} else if opts.IncludeUploaded {
			m.appendLog(fmt.Sprintf("云端核对：检查 %d 条，已上传复核通过 %d 条，新确认补回执 %d 条，云端缺失 %d 条", result.Checked, result.Verified, result.Confirmed, result.MissingOnCloud))
		} else {
			m.appendLog(fmt.Sprintf("云端核对：检查 %d 条，已确认完成 %d 条", result.Checked, result.Confirmed))
		}
	}
	if opts.Enqueue {
		m.wake()
	}
	m.notifyLibrarySynced(m.library.Snapshot())
	m.sse.Notify()
	return result, nil
}

func buildReviewSubmission(row EpisodeRow, metaBundle EpisodeMetadataBundle, status string) ReviewSubmission {
	var tp ReviewTimingPayload
	if metaBundle.Timing != nil {
		tp = ReviewTimingPayload{
			StartTimeNs:               metaBundle.Timing.StartTimeNs,
			EndTimeNs:                 metaBundle.Timing.EndTimeNs,
			StartTimeUnix:             metaBundle.Timing.StartTimeUnix,
			EndTimeUnix:               metaBundle.Timing.EndTimeUnix,
			DurationSeconds:           metaBundle.Timing.DurationSeconds,
			Source:                    metaBundle.Timing.Source,
			FileName:                  row.FileName,
			CollectionStartUnix:       metaBundle.Timing.StartTimeUnix,
			CollectionEndUnix:         metaBundle.Timing.EndTimeUnix,
			CollectionDurationSeconds: metaBundle.Timing.DurationSeconds,
		}
	} else if row.FileName != "" {
		tp.FileName = row.FileName
	}
	if metaBundle.Inspection != nil {
		tp.ReviewStartedAt = metaBundle.Inspection.InspectionStartedAt
		if metaBundle.Inspection.InspectionEndedAt != nil {
			tp.ReviewEndedAt = *metaBundle.Inspection.InspectionEndedAt
		}
	}
	return ReviewSubmission{
		EpisodeID: row.UUID,
		SourceID:  strings.ReplaceAll(row.ID, "\\", "/"),
		Status:    status,
		TaskID:    metaBundle.TaskID,
		Meta:      metaBundle.Meta,
		Timing:    tp,
	}
}

const (
	firstRetryDelay = 30 * time.Second
	maxRetryDelay   = 5 * time.Minute
	maxRetryCount   = 5
)

// manualFixError 标识需人工修正本地目录或元数据的确定性错误，禁止自动定时重试
type manualFixError struct {
	err error
}

func (e *manualFixError) Error() string {
	return e.err.Error()
}

func (e *manualFixError) Unwrap() error {
	return e.err
}

func newManualFixError(format string, args ...any) error {
	return &manualFixError{err: fmt.Errorf(format, args...)}
}

func wrapManualFixError(err error) error {
	if err == nil || isManualFixError(err) {
		return err
	}
	return &manualFixError{err: err}
}

func isRecoverRecordManualFixError(err error) bool {
	var apiErr *CloudAPIError
	if !errors.As(err, &apiErr) || apiErr == nil {
		return false
	}
	if apiErr.Status == http.StatusUnauthorized ||
		apiErr.Status == http.StatusRequestTimeout ||
		apiErr.Status == http.StatusUpgradeRequired ||
		apiErr.Status == http.StatusTooManyRequests ||
		apiErr.Code == "CLIENT_OUTDATED" {
		return false
	}
	return apiErr.Status >= 400 && apiErr.Status < 500
}

func isManualFixError(err error) bool {
	var target *manualFixError
	return errors.As(err, &target)
}

// nextRetrySchedule 计算指数退避重试时间（30s -> 60s -> 120s -> 240s -> 300s，对齐 1.2.19）
func nextRetrySchedule(prevRetryCount int, now time.Time) (int, int64, time.Duration) {
	retryCount := prevRetryCount + 1
	if retryCount < 1 {
		retryCount = 1
	}
	if retryCount > maxRetryCount {
		retryCount = maxRetryCount
	}
	delay := min(firstRetryDelay<<(retryCount-1), maxRetryDelay)
	return retryCount, now.Add(delay).UnixMilli(), delay
}

func (m *Manager) recordTaskErrorState(id string, err error) (manualOnly bool, delay time.Duration) {
	manualOnly = isManualFixError(err)
	now := time.Now()
	m.cloud.UpdateUploadState(id, func(st *UploadTaskState) {
		st.Status = "error"
		st.Error = err.Error()
		st.SpeedBytesPerSecond = 0
		if manualOnly {
			st.RetryAtUnixMs = 0
			st.RetryCount = 0
			st.ManualRetryOnly = true
			return
		}
		retryCount, retryAtMs, d := nextRetrySchedule(st.RetryCount, now)
		delay = d
		st.RetryCount = retryCount
		st.RetryAtUnixMs = retryAtMs
		st.ManualRetryOnly = false
	}, true)
	return manualOnly, delay
}

func (m *Manager) acceptAutomatically(ctx context.Context, row EpisodeRow, user CloudUser) error {
	if user.SupplierAbbr == "" {
		return newManualFixError("供应商未配置 OSS 目录")
	}
	if st, err := ReadEpisodeStatus(row.Directory, "pending"); err == nil && st == "fail" {
		return newManualFixError("历史不合格数据已保留")
	}
	recRoot := m.legacyRecoveryRoot()
	existing, _ := LoadEpisodeMetadataWithStore(m.store, recRoot, row.Directory)
	tasks, _, defaults := m.cloud.TasksAndDefaults()
	inferred := InferCollection(row.Task, tasks)

	var matchedTask *CloudTask
	for i := range tasks {
		if taskIdent(tasks[i]) == inferred.TaskID && inferred.TaskID != "" {
			matchedTask = &tasks[i]
			break
		}
	}
	if matchedTask == nil && !strings.HasPrefix(strings.ToUpper(inferred.TaskQuery), "PRT-") && existing.TaskID != "" {
		for i := range tasks {
			if taskIdent(tasks[i]) == existing.TaskID {
				matchedTask = &tasks[i]
				break
			}
		}
	}
	if matchedTask == nil {
		return newManualFixError("任务目录无法唯一匹配本供应商的云端任务")
	}
	if existing.EpisodeID != "" && existing.EpisodeID != row.UUID {
		return newManualFixError("目录 UUID 与原 meta.json 不一致，请核对数据目录")
	}
	envID := existing.EnvID
	if envID == "" {
		envID = inferred.EnvironmentID
	}
	opID := existing.OperatorID
	if opID == "" && existing.Collector != nil {
		opID = existing.Collector.Username
	}
	if opID == "" {
		opID = inferred.OperatorID
	}
	if envID == "" || opID == "" {
		return newManualFixError("缺少场景编号或采集员，请在 meta.json 或任务目录名中补齐")
	}

	beforeStat, err := os.Stat(row.File)
	if err != nil {
		return err
	}
	timing, err := ReadRecordingTiming(row.File)
	if err != nil {
		return err
	}
	if timing.DurationSeconds <= 0 || timing.DurationSeconds > 604800 {
		return newManualFixError("FIN.mcap 采集时间无效")
	}

	_, err = SaveAutoAcceptMetadata(SaveAutoAcceptMetadataRequest{
		Store:        m.store,
		RecoveryRoot: recRoot,
		Row:          row,
		Task:         *matchedTask,
		EnvID:        envID,
		OperatorID:   opID,
		User:         user,
		Timing:       timing,
		Defaults:     defaults,
		BeforeSave: func(bundle EpisodeMetadataBundle) error {
			afterStat, serr := os.Stat(row.File)
			if serr != nil || afterStat.Size() != beforeStat.Size() || !afterStat.ModTime().Equal(beforeStat.ModTime()) {
				return fmt.Errorf("FIN.mcap 仍在写入，请稍后重试")
			}
			sub := buildReviewSubmission(row, bundle, "pass")
			sub.Timing.ReviewStartedAt = ""
			sub.Timing.ReviewEndedAt = ""
			_, accErr := m.cloud.AcceptAutomatically(ctx, sub)
			return accErr
		},
	})
	if err != nil {
		return err
	}
	return m.library.MarkAccepted(row.ID)
}

// ManualReviewRequest 描述单条数据手动质检的请求参数
type ManualReviewRequest struct {
	ID                string  `json:"id"`                          // 条目两级 ID（task/uuid）
	Status            string  `json:"status"`                      // 质检结论：pass 或 fail
	StartedAt         string  `json:"startedAt,omitempty"`         // 可选：前端开始播放质检时间（ISO8601）
	TaskVariation     *string `json:"taskVariation,omitempty"`     // 可选：任务变化与采集物品说明（写入 meta.json 的 task_variation；nil 表示保留原值）
	TaskOutcome       string  `json:"taskOutcome,omitempty"`       // 必填：任务结果（Success / Failure / Recovered）
	SourceRecordingID *string `json:"sourceRecordingId,omitempty"` // 可选：切分录制的源录制编号（nil 表示保留原值）
	AutoUpload        bool    `json:"autoUpload,omitempty"`        // 可选：批量质检标为合格后自动加入单条串行上传队列
}

// ManualReviewResult 描述手动质检完成后的响应
type ManualReviewResult struct {
	Episode    EpisodeRow         `json:"episode"`              // 更新后的条目快照
	Warning    string             `json:"warning,omitempty"`    // 可选告警（例如云端同步待重试或未登录仅本地保存）
	AutoQueued bool               `json:"autoQueued,omitempty"` // 本次合格结果是否已自动加入上传队列
	Patch      *LivePatchSnapshot `json:"patch,omitempty"`      // 轻量增量补丁（单条状态与最新汇总）
	State      *LiveStateSnapshot `json:"state,omitempty"`      // 兼容旧调用方（默认省略，避免回传整表全量快照）
}

// EpisodeDirectory 查询指定条目当前所在的本机目录路径（用于不合格归档前释放媒体句柄与缓存）
func (m *Manager) EpisodeDirectory(id string) string {
	normID := strings.ReplaceAll(strings.TrimSpace(id), "\\", "/")
	if normID == "" {
		return ""
	}
	row, err := m.library.Locate(normID)
	if err != nil {
		return ""
	}
	return row.Directory
}

// ManualReview 执行单条数据的手动质检（合格/不合格），对齐 exe 本地落盘与云端上报，且在自动验收策略下仍可使用
func (m *Manager) ManualReview(ctx context.Context, req ManualReviewRequest) (ManualReviewResult, error) {
	id := strings.ReplaceAll(strings.TrimSpace(req.ID), "\\", "/")
	status := strings.ToLower(strings.TrimSpace(req.Status))
	if id == "" {
		return ManualReviewResult{}, fmt.Errorf("缺少数据条目 ID")
	}
	if status != "pass" && status != "fail" {
		return ManualReviewResult{}, fmt.Errorf("无效的质检结果：%s（仅支持 pass / fail）", req.Status)
	}
	taskOutcome := strings.TrimSpace(req.TaskOutcome)
	if !IsTaskOutcome(taskOutcome) {
		return ManualReviewResult{}, fmt.Errorf("请先选择任务结果。")
	}
	var taskVariationPtr *string
	if req.TaskVariation != nil {
		normalizedVar, verr := normalizeTaskVariation(*req.TaskVariation)
		if verr != nil {
			return ManualReviewResult{}, verr
		}
		taskVariationPtr = &normalizedVar
	}
	if m.isReserved(id) {
		return ManualReviewResult{}, fmt.Errorf("该条数据已在上传队列中，请先撤销上传后再修改质检结果")
	}
	row, err := m.library.Locate(id)
	if err != nil {
		return ManualReviewResult{}, err
	}
	if row.Uploaded {
		return ManualReviewResult{}, fmt.Errorf("该条数据已完成上传，不能修改质检结果")
	}

	recRoot := m.legacyRecoveryRoot()
	existing, _ := LoadEpisodeMetadataWithStore(m.store, recRoot, row.Directory)
	session, hasSession := m.cloud.CurrentSessionCopy()
	tasks, _, defaults := m.cloud.TasksAndDefaults()
	inferred := InferCollection(row.Task, tasks)

	var matchedTask *CloudTask
	for i := range tasks {
		if taskIdent(tasks[i]) == inferred.TaskID && inferred.TaskID != "" {
			matchedTask = &tasks[i]
			break
		}
	}
	if matchedTask == nil && !strings.HasPrefix(strings.ToUpper(inferred.TaskQuery), "PRT-") && existing.TaskID != "" {
		for i := range tasks {
			if taskIdent(tasks[i]) == existing.TaskID {
				matchedTask = &tasks[i]
				break
			}
		}
	}

	envID := existing.EnvID
	if envID == "" {
		envID = inferred.EnvironmentID
	}
	opID := existing.OperatorID
	if opID == "" && existing.Collector != nil {
		opID = existing.Collector.Username
	}
	if opID == "" {
		opID = inferred.OperatorID
	}

	var timingPtr *RecordingTiming
	if timing, terr := m.library.TimingForRow(row); terr == nil && timing.DurationSeconds > 0 {
		tc := timing
		timingPtr = &tc
	}

	var warning string
	var savedBundle EpisodeMetadataBundle
	canWriteFullMeta := hasSession && (status == "fail" || (matchedTask != nil && envID != "" && opID != "" && timingPtr != nil))
	if canWriteFullMeta {
		bundle, serr := SaveManualReviewMetadata(SaveManualReviewMetadataRequest{
			Store:             m.store,
			RecoveryRoot:      recRoot,
			Row:               row,
			Decision:          status,
			Task:              matchedTask,
			EnvID:             envID,
			OperatorID:        opID,
			User:              session.User,
			Timing:            timingPtr,
			Defaults:          defaults,
			StartedAt:         req.StartedAt,
			TaskVariation:     taskVariationPtr,
			TaskOutcome:       taskOutcome,
			SourceRecordingID: req.SourceRecordingID,
		})
		if serr != nil {
			return ManualReviewResult{}, serr
		}
		savedBundle = bundle
	} else {
		// 未登录或元信息不完整时仍允许先完成本地质检落盘，避免阻塞人工审片
		if serr := SaveEpisodeOfflineReviewFields(m.store, recRoot, row, status, taskVariationPtr, taskOutcome, req.SourceRecordingID); serr != nil {
			return ManualReviewResult{}, serr
		}
		_ = RestoreEpisodeStatus(row.Directory, status)
		if !hasSession {
			warning = "未登录云端账号，已保存本机质检标记；登录后可继续同步与上传。"
		} else if status == "pass" {
			nameCheck := ValidateTaskDirName(row.Task)
			if !nameCheck.Valid {
				if nameCheck.Suggested != "" {
					warning = fmt.Sprintf("任务目录 %q 命名不规范（%s，建议改为 %s），导致无法完整提取任务/场景信息，仅保存本机合格标记、未同步云端，后续改名或云端恢复均会受影响。", row.Task, nameCheck.Reason, nameCheck.Suggested)
				} else {
					warning = fmt.Sprintf("任务目录 %q 命名不规范（%s），导致无法完整提取任务/场景信息，仅保存本机合格标记、未同步云端，后续改名或云端恢复均会受影响。", row.Task, nameCheck.Reason)
				}
			} else {
				warning = "任务或场景元信息不完整，已保存本机合格标记，暂未同步云端质检记录。"
			}
		}
	}

	updatedRow, err := m.library.Review(id, status)
	if err != nil {
		return ManualReviewResult{}, err
	}

	var inspStartedAt, inspEndedAt string
	if savedBundle.Inspection != nil {
		inspStartedAt = strings.TrimSpace(savedBundle.Inspection.InspectionStartedAt)
		if savedBundle.Inspection.InspectionEndedAt != nil {
			inspEndedAt = strings.TrimSpace(*savedBundle.Inspection.InspectionEndedAt)
		}
	}
	if inspStartedAt != "" || inspEndedAt != "" {
		m.library.mutateEpisode(id, func(cur *EpisodeRow) bool {
			if cur.InspectionStartedAt == inspStartedAt && cur.InspectionEndedAt == inspEndedAt {
				return false
			}
			cur.InspectionStartedAt = inspStartedAt
			cur.InspectionEndedAt = inspEndedAt
			updatedRow = *cur
			return true
		})
	}

	// 标记不合格后直接清理历史上传任务记录（不合格条目不上传，不保留旧的失败/暂停/取消记录）
	var clearedTaskState bool
	if status == "fail" {
		clearedTaskState = m.cloud.DeleteUploadState(id)
	}

	reviewSynced := false
	reviewSyncErr := ""
	if canWriteFullMeta && m.cloud.AssertAllowed() == nil {
		sub := buildReviewSubmission(updatedRow, savedBundle, status)
		syncErr := m.cloud.RecordReview(ctx, sub)
		if syncErr == nil {
			syncErr = m.cloud.AssertReviewSynced(updatedRow.ID)
		}
		if syncErr != nil {
			reviewSyncErr = syncErr.Error()
			warnMsg := fmt.Sprintf("本机质检已保存，云端记录待重试：%v", syncErr)
			if warning != "" {
				warning = warning + "；" + warnMsg
			} else {
				warning = warnMsg
			}
			m.appendLog(fmt.Sprintf("⚠ 手动质检云端同步未完成：%s（%v）", id, syncErr))
		} else {
			reviewSynced = true
		}
	}

	label := "合格"
	var taskIDs []string
	var autoQueued bool
	if status == "fail" {
		label = "不合格（已移入 fail_data）"
		if clearedTaskState {
			taskIDs = []string{id}
		}
	} else if status == "pass" && (req.AutoUpload || m.isBatchQCActive()) && reviewSynced && !updatedRow.Uploaded && !m.isPaused() && m.cloud.AssertAllowed() == nil {
		if queued, qerr := m.enqueueRow(updatedRow); qerr == nil && queued {
			autoQueued = true
			taskIDs = []string{id}
			label = "合格（已自动入队上传）"
			m.wake()
		}
	}
	m.syncManualReviewToStore(updatedRow, status, savedBundle, timingPtr, reviewSyncErr, reviewSynced)
	m.notifyManualReviewed(updatedRow, status, savedBundle, timingPtr)
	m.appendLog(fmt.Sprintf("手动质检：%s -> %s（任务结果：%s）", id, label, taskOutcome))
	m.sse.NotifyEpisodePatch(id)
	if len(taskIDs) > 0 {
		m.sse.NotifyTaskPatch(id)
	}
	patch, _ := m.capturePatchForSSE([]string{id}, taskIDs)
	return ManualReviewResult{
		Episode:    updatedRow,
		Warning:    warning,
		AutoQueued: autoQueued,
		Patch:      &patch,
	}, nil
}

// UndoManualReview 将未上传的条目恢复为待质检状态（若已移入 fail_data 则移回原目录）
func (m *Manager) UndoManualReview(ctx context.Context, id string) (ManualReviewResult, error) {
	return m.UndoManualReviewWithOptions(ctx, id, false)
}

// UndoManualReviewWithOptions 将未上传的条目恢复为待质检状态；
// 当 cancelUpload 为 true（如批量质检 Z 键撤销刚自动入队的条目）时，先安全取消未完成的上传再恢复待质检。
func (m *Manager) UndoManualReviewWithOptions(ctx context.Context, id string, cancelUpload bool) (ManualReviewResult, error) {
	normID := strings.ReplaceAll(strings.TrimSpace(id), "\\", "/")
	if normID == "" {
		return ManualReviewResult{}, fmt.Errorf("缺少数据条目 ID")
	}
	var cancelledUpload bool
	if m.isReserved(normID) {
		if !cancelUpload {
			return ManualReviewResult{}, fmt.Errorf("该条数据已在上传队列中，请先撤销上传后再重置质检")
		}
		m.cancelAndWaitTask(normID)
		cancelledUpload = true
	}
	row, err := m.library.Locate(normID)
	if err != nil {
		return ManualReviewResult{}, err
	}
	if row.Uploaded {
		return ManualReviewResult{}, fmt.Errorf("该条数据已完成上传，不能重置质检状态")
	}
	// 重置为待质检后直接清理未完成的上传任务记录（对齐 exe reopenReview 的 delete local.uploads[id]），
	// 无论此前是否已入队/取消/出错，都干净回到「待质检」状态而非残留「已取消」。
	clearedTaskState := m.cloud.DeleteUploadState(normID)
	updatedRow, err := m.library.ReopenToPending(normID)
	if err != nil {
		return ManualReviewResult{}, err
	}
	m.library.mutateEpisode(normID, func(cur *EpisodeRow) bool {
		if cur.InspectionEndedAt == "" {
			return false
		}
		cur.InspectionEndedAt = ""
		updatedRow = *cur
		return true
	})
	var warning string
	undoSyncErr := ""
	undoSyncCleared := true
	if m.cloud.AssertAllowed() == nil {
		sub := ReviewSubmission{
			EpisodeID: updatedRow.UUID,
			SourceID:  strings.ReplaceAll(updatedRow.ID, "\\", "/"),
			Status:    "pending",
		}
		if syncErr := m.cloud.RecordReview(ctx, sub); syncErr != nil {
			undoSyncErr = syncErr.Error()
			undoSyncCleared = false
			warning = fmt.Sprintf("本机已重置为待质检，云端同步待重试：%v", syncErr)
		}
	}
	var taskIDs []string
	if cancelledUpload || clearedTaskState {
		taskIDs = []string{normID}
		m.sse.NotifyTaskPatch(normID)
	}
	if cancelledUpload {
		m.appendLog(fmt.Sprintf("重置手动质检（已同时移出未完成上传）：%s -> 待质检", normID))
		m.wake()
	} else {
		m.appendLog(fmt.Sprintf("重置手动质检：%s -> 待质检", normID))
	}
	m.syncManualReviewToStore(updatedRow, "pending", EpisodeMetadataBundle{}, nil, undoSyncErr, undoSyncCleared)
	m.notifyManualReviewed(updatedRow, "pending", EpisodeMetadataBundle{}, nil)
	m.sse.NotifyEpisodePatch(normID)
	patch, _ := m.capturePatchForSSE([]string{normID}, taskIDs)
	return ManualReviewResult{
		Episode: updatedRow,
		Warning: warning,
		Patch:   &patch,
	}, nil
}

func (m *Manager) recoverCloudRecord(ctx context.Context, row EpisodeRow) (EpisodeMetadataBundle, error) {
	if err := m.cloud.AssertAllowed(); err != nil {
		return EpisodeMetadataBundle{}, err
	}
	manifest, err := CreateManifest(ctx, row.Directory, m.hashCache)
	if err != nil {
		return EpisodeMetadataBundle{}, err
	}
	var finPath string
	finCount := 0
	for _, entry := range manifest {
		if isFinMcapName(entry.Path) {
			finPath = entry.Path
			finCount++
		}
	}
	if finCount != 1 {
		return EpisodeMetadataBundle{}, newManualFixError("恢复云端质检记录需要唯一 FIN.mcap")
	}
	var rt RecoverTiming
	if timing, terr := ReadRecordingTiming(filepath.Join(row.Directory, filepath.FromSlash(finPath))); terr == nil {
		rt.CollectionStartUnix = timing.StartTimeUnix
		rt.CollectionEndUnix = timing.EndTimeUnix
	}

	resp, err := m.cloud.RecoverCloudRecord(ctx, RecoverRecordRequest{
		SourceID: strings.ReplaceAll(row.ID, "\\", "/"),
		Manifest: manifest,
		Timing:   rt,
	})
	if err != nil {
		if isRecoverRecordManualFixError(err) {
			return EpisodeMetadataBundle{}, wrapManualFixError(err)
		}
		return EpisodeMetadataBundle{}, err
	}
	recRoot := m.legacyRecoveryRoot()
	if err := RestoreCloudQuality(RestoreQualityRequest{
		Store:        m.store,
		RecoveryRoot: recRoot,
		Directory:    row.Directory,
		Reference:    resp.Reference,
		Manifest:     manifest,
	}); err != nil {
		return EpisodeMetadataBundle{}, err
	}
	sourceID := strings.ReplaceAll(row.ID, "\\", "/")
	m.cloud.SaveReviewCache(sourceID, resp.Reference.Review)
	m.library.ApplyCloudStatus(row.ID, resp.Reference.Review.Status)
	m.cloud.UpdateUploadState(row.ID, func(st *UploadTaskState) {
		st.RecoveryNote = "已按云端原质检记录恢复采集信息、质检文件和标记，原文件已备份。"
		st.Error = ""
	}, true)
	m.appendLog(fmt.Sprintf("已恢复云端质检记录：%s（%s）", row.ID, resp.Reference.Review.Status))
	return LoadEpisodeMetadataWithStore(m.store, recRoot, row.Directory)
}

func (m *Manager) checkEpisodeActive(ctx context.Context, episodeID string) error {
	if ctx.Err() != nil {
		return fmt.Errorf("上传已暂停，将在恢复后继续")
	}
	m.mu.Lock()
	isCancelled := m.cancelled[episodeID]
	m.mu.Unlock()
	if isCancelled {
		return fmt.Errorf("此条数据已撤销，传输已取消")
	}
	return m.cloud.AssertAllowed()
}

// checkEpisodeTransferActive 校验已授权进入 OSS 传输阶段的数据包是否允许继续上传：
// 硬锁定或主动撤销立即中止，仅控制面网络抖动引起的软租约过期在宽限期内放行。
func (m *Manager) checkEpisodeTransferActive(ctx context.Context, episodeID string) error {
	if ctx.Err() != nil {
		return fmt.Errorf("上传已暂停，将在恢复后继续")
	}
	m.mu.Lock()
	isCancelled := m.cancelled[episodeID]
	m.mu.Unlock()
	if isCancelled {
		return fmt.Errorf("此条数据已撤销，传输已取消")
	}
	return m.cloud.AssertTransferAllowed()
}

func (m *Manager) handleEpisodeFailure(row EpisodeRow, err error) {
	if err == nil {
		return
	}
	m.mu.Lock()
	isCancelled := m.cancelled[row.ID]
	paused := m.paused
	isEjecting := m.ejectingRoots[pathCompareKey(row.Root)] > 0
	m.mu.Unlock()
	cSnap := m.cloud.Snapshot()

	nextStatus := "error"
	if isCancelled {
		nextStatus = "cancelled"
	} else if isEjecting || paused || cSnap.Locked || m.ctx.Err() != nil {
		nextStatus = "paused"
	}

	if nextStatus == "error" {
		manualOnly, delay := m.recordTaskErrorState(row.ID, err)
		if manualOnly {
			m.mu.Lock()
			m.batchFailed[row.ID] = struct{}{}
			m.mu.Unlock()
			m.appendLog(fmt.Sprintf("✘ %s 失败（需修正后手动重试）：%v", row.ID, err))
		} else {
			m.mu.Lock()
			m.enqueueBackLocked(row)
			m.mu.Unlock()
			m.appendLog(fmt.Sprintf("✘ %s 失败（%d 秒后自动重试）：%v", row.ID, int(delay.Seconds()), err))
		}
	} else if nextStatus == "paused" {
		if !isEjecting {
			m.mu.Lock()
			m.enqueueBackLocked(row)
			m.mu.Unlock()
		}
		m.cloud.UpdateUploadState(row.ID, func(st *UploadTaskState) {
			st.Status = "paused"
			// 暂停、安全退出或云端锁定主动取消在途传输时，不把底层 context canceled 写进错误字段误导界面
			if isEjecting || errors.Is(err, context.Canceled) {
				st.Error = ""
			} else {
				st.Error = err.Error()
			}
			st.RetryAtUnixMs = 0
			st.ManualRetryOnly = false
			st.SpeedBytesPerSecond = 0
		}, true)
	} else {
		m.cloud.UpdateUploadState(row.ID, func(st *UploadTaskState) {
			st.Status = "cancelled"
			st.Error = ""
			st.RetryAtUnixMs = 0
			st.RetryCount = 0
			st.ManualRetryOnly = false
			st.SpeedBytesPerSecond = 0
		}, true)
	}
}

func (m *Manager) processEpisode(ctx context.Context, row EpisodeRow, handle *activeTaskHandle) *episodeFinalizeJob {
	recRoot := m.legacyRecoveryRoot()
	checkActive := func() error {
		return m.checkEpisodeActive(ctx, row.ID)
	}

	var metaBundle EpisodeMetadataBundle
	var err error
	if err = checkActive(); err == nil {
		metaBundle, err = LoadEpisodeMetadataWithStore(m.store, recRoot, row.Directory)
		if err != nil || len(metaBundle.Meta) == 0 || metaBundle.Inspection == nil || metaBundle.Inspection.Status != "pass" || (metaBundle.Inspection.EpisodeUUID != "" && metaBundle.Inspection.EpisodeUUID != row.UUID) {
			metaBundle, err = m.recoverCloudRecord(ctx, row)
		}
	}
	if err == nil {
		err = checkActive()
	}
	if err == nil && (metaBundle.Inspection == nil || metaBundle.Inspection.Status != "pass") {
		m.cloud.UpdateUploadState(row.ID, func(st *UploadTaskState) {
			st.Status = "cancelled"
			st.Error = "质检结果已改变，此条不会上传。"
			st.SpeedBytesPerSecond = 0
		}, true)
		return nil
	}

	var finalizeJob *episodeFinalizeJob
	if err == nil {
		finalizeJob, err = m.uploadEpisode(ctx, row, metaBundle, handle, checkActive)
		var apiErr *CloudAPIError
		if errors.As(err, &apiErr) && (apiErr.Code == "PASS_REQUIRED" || apiErr.Code == "REVIEW_NOT_FOUND" || apiErr.Code == "RESUME_METADATA_MISMATCH") {
			metaBundle, err = m.recoverCloudRecord(ctx, row)
			if err == nil {
				if metaBundle.Inspection == nil || metaBundle.Inspection.Status != "pass" {
					m.cloud.UpdateUploadState(row.ID, func(st *UploadTaskState) {
						st.Status = "cancelled"
						st.Error = "已同步云端质检结果，此条不属于合格数据，不会上传。"
					}, true)
					return nil
				}
				finalizeJob, err = m.uploadEpisode(ctx, row, metaBundle, handle, checkActive)
			}
		}
	}

	if err != nil {
		m.handleEpisodeFailure(row, err)
		return nil
	}
	return finalizeJob
}

// startFinalizingJob 在持有主锁内将条目从传输槽原子迁入独立收尾队列，释放传输槽后异步完成二次校验、/complete 与回执入库
func (m *Manager) startFinalizingJob(job *episodeFinalizeJob, prevHandle *activeTaskHandle) {
	finCtx, finCancel := context.WithCancel(m.ctx)
	finHandle := &activeTaskHandle{
		cancel: finCancel,
		done:   make(chan struct{}),
		root:   job.row.Root,
	}

	m.mu.Lock()
	if cur, ok := m.active[job.row.ID]; ok && cur == prevHandle {
		delete(m.active, job.row.ID)
		delete(m.netWaitNotices, job.row.ID)
	}
	m.finalizing[job.row.ID] = finHandle
	m.queueEpoch++
	m.mu.Unlock()

	m.bgWG.Add(1)
	go func() {
		defer m.bgWG.Done()
		defer func() {
			finCancel()
			close(finHandle.done)
			m.mu.Lock()
			if cur, ok := m.finalizing[job.row.ID]; ok && cur == finHandle {
				delete(m.finalizing, job.row.ID)
				m.queueEpoch++
			}
			drainedNow := m.finishPauseDrainingIfIdleLocked()
			m.mu.Unlock()
			if drainedNow {
				m.meter.Reset()
				m.appendLog("当前在途上传已全部结束，已自动暂停后续上传")
				m.sse.Notify()
			}
			m.wake()
			m.maybeDispatchBatchCompleted()
			m.sse.NotifyTaskPatch(job.row.ID)
		}()

		if err := m.finalizeUploadedEpisode(finCtx, job); err != nil {
			m.handleEpisodeFailure(job.row, err)
		}
	}()
}

// finalizeUploadedEpisode 在独立收尾队列中执行上传后二次 Manifest 校验、云端 /complete 确认、写 .qc_upload.json 及 SQLite 入库
func (m *Manager) finalizeUploadedEpisode(ctx context.Context, job *episodeFinalizeJob) error {
	checkActive := func() error {
		return m.checkEpisodeActive(ctx, job.row.ID)
	}
	if err := checkActive(); err != nil {
		m.persistUploadRecord(job.row, job.authResp, job.diskManifest, job.metaBundle, nil, "paused", err.Error(), job.totalBytes, job.startedAt, "")
		return err
	}

	var afterManifest []ManifestEntry
	var err error
	if job.fullFolderManifest {
		afterManifest, _, err = createFullManifestWithGate(ctx, job.row.Directory, m.hashCache, nil)
	} else {
		afterManifest, err = CreateManifest(ctx, job.row.Directory, m.hashCache)
	}
	if err != nil {
		m.persistUploadRecord(job.row, job.authResp, job.diskManifest, job.metaBundle, nil, "error", err.Error(), job.totalBytes, job.startedAt, "")
		return err
	}
	if !ManifestEqual(afterManifest, job.diskManifest) {
		changeErr := fmt.Errorf("上传期间目录发生变化，云端不会确认完成，请重新质检")
		m.persistUploadRecord(job.row, job.authResp, job.diskManifest, job.metaBundle, nil, "error", changeErr.Error(), job.totalBytes, job.startedAt, "")
		return changeErr
	}

	if err := checkActive(); err != nil {
		m.persistUploadRecord(job.row, job.authResp, job.diskManifest, job.metaBundle, nil, "paused", err.Error(), job.totalBytes, job.startedAt, "")
		return err
	}
	completeStart := time.Now()
	compResp, err := m.cloud.CompleteUpload(ctx, job.authResp.UploadID, job.authResp.Resumed)
	completeDur := time.Since(completeStart)
	if err != nil {
		m.persistUploadRecord(job.row, job.authResp, job.diskManifest, job.metaBundle, nil, "error", err.Error(), job.totalBytes, job.startedAt, "")
		return err
	}
	completedAt := ""
	if compResp.Upload != nil {
		completedAt = compResp.Upload.CompletedAt
	}
	timingSuffix := fmt.Sprintf("（传输 %s，确认 %s，总计 %s）", formatElapsed(job.transferDur), formatElapsed(completeDur), formatElapsed(time.Since(job.prepStart)))
	receipt, err := m.completeLocalReceiptWithLog(job.row, job.authResp.UploadID, job.authResp.Prefix, completedAt, timingSuffix)
	if err != nil {
		m.persistUploadRecord(job.row, job.authResp, job.diskManifest, job.metaBundle, nil, "error", err.Error(), job.totalBytes, job.startedAt, completedAt)
		return err
	}
	m.mu.Lock()
	if job.totalBytes > 0 {
		m.batchDoneBytes += job.totalBytes
	}
	m.batchCompleted[job.row.ID] = job.row
	delete(m.batchFailed, job.row.ID)
	m.mu.Unlock()
	m.persistUploadRecord(job.row, job.authResp, job.diskManifest, job.metaBundle, receipt, "completed", "", job.totalBytes, job.startedAt, completedAt)
	m.notifyActualUploadCompleted(job.row, job.authResp, job.diskManifest, job.metaBundle, receipt, completedAt)
	m.notifyLibrarySynced(m.library.Snapshot())
	if m.sse != nil {
		m.sse.NotifyEpisodePatch(job.row.ID)
	}
	return nil
}

func allowedCloudOSSEndpoint(ep string) bool {
	trimmed := strings.TrimRight(strings.ToLower(strings.TrimSpace(ep)), "/")
	trimmed = strings.TrimPrefix(trimmed, "https://")
	return trimmed == PublicOSSEndpoint || trimmed == InternalOSSEndpoint
}

func (m *Manager) uploadEpisode(ctx context.Context, row EpisodeRow, metaBundle EpisodeMetadataBundle, handle *activeTaskHandle, checkActive func() error) (*episodeFinalizeJob, error) {
	if err := ValidateEpisodeForUpload(row); err != nil {
		return nil, newManualFixError("%v", err)
	}
	if row.Status != "pass" {
		return nil, newManualFixError("只有已标为 pass 的合格数据可以上传")
	}

	prevState, _ := m.cloud.GetUploadState(row.ID)
	m.cloud.UpdateUploadState(row.ID, func(st *UploadTaskState) {
		st.UUID = row.UUID
		st.Status = "preparing"
		st.Progress = 0
		st.TransferredBytes = 0
		st.TotalBytes = 0
		st.SpeedBytesPerSecond = 0
		st.Error = ""
	}, true)

	prepStart := time.Now()
	if err := m.cloud.AssertReviewSynced(row.ID); err != nil {
		return nil, err
	}
	hashStart := time.Now()
	m.activeHashWaiters.Add(1)
	diskManifest, manifestCacheHit, err := createManifestWithGateDetailed(ctx, row.Directory, m.hashCache, m.acquireDiskHashGate(row.Directory))
	m.activeHashWaiters.Add(-1)
	hashDur := time.Since(hashStart)
	if err != nil {
		return nil, err
	}
	if err := checkActive(); err != nil {
		return nil, err
	}

	finCount := 0
	var hasMeta, hasQC bool
	for _, entry := range diskManifest {
		if isFinMcapName(entry.Path) {
			finCount++
		}
		if entry.Path == metaJSONFile {
			hasMeta = true
		}
		if entry.Path == qcRecordFile {
			hasQC = true
		}
	}
	if finCount != 1 {
		return nil, newManualFixError("合格采集目录必须包含唯一 FIN.mcap，禁止上传无关目录或多个采集目录的集合")
	}
	if !hasMeta || !hasQC {
		return nil, newManualFixError("数据目录缺少 meta.json 或 qc_record.json")
	}

	startedAt := time.Now()
	authStart := time.Now()
	authRes, err := m.authorizeEpisodeUpload(ctx, row, metaBundle, diskManifest, checkActive)
	authDur := time.Since(authStart)
	if err != nil {
		m.appendLog(fmt.Sprintf("⚠ 校验/授权中断：%s（CreateManifest %s，AuthorizeUpload %s）", row.ID, formatElapsed(hashDur), formatElapsed(authDur)))
		return nil, err
	}
	if authRes.completed {
		m.mu.Lock()
		m.batchCompleted[row.ID] = row
		delete(m.batchFailed, row.ID)
		m.mu.Unlock()
		m.appendLog(fmt.Sprintf("ℹ 校验/授权耗时：%s（CreateManifest %s，AuthorizeUpload %s，云端已完成）", row.ID, formatElapsed(hashDur), formatElapsed(authDur)))
		return nil, nil
	}
	authResp := authRes.authResp
	diskManifest = authRes.manifest
	metaBundle.Meta = authRes.metaRaw

	m.cloud.UpdateUploadState(row.ID, func(st *UploadTaskState) {
		st.UploadID = authResp.UploadID
		st.Prefix = authResp.Prefix
	}, true)

	settings := m.Settings()
	ckptSum := sha256.Sum256([]byte(row.Directory + "/" + authResp.UploadID))
	ckptDir := filepath.Join(m.stateDir, "checkpoints", hex.EncodeToString(ckptSum[:]))
	if err := os.MkdirAll(ckptDir, 0o700); err != nil {
		return nil, err
	}

	var totalBytes int64
	for _, entry := range diskManifest {
		totalBytes += entry.Size
	}
	m.persistUploadRecord(row, authResp, diskManifest, metaBundle, nil, "uploading", "", totalBytes, startedAt, "")
	m.cloud.UpdateUploadState(row.ID, func(st *UploadTaskState) {
		st.TotalBytes = totalBytes
		st.TransferredBytes = 0
		st.Status = "uploading"
	}, true)

	cacheTag := ""
	if manifestCacheHit {
		cacheTag = " 预哈希命中"
	}
	m.appendLog(fmt.Sprintf("▶ 开始上传：%s（%d 个文件，共 %s；CreateManifest %s%s，AuthorizeUpload %s）", row.ID, len(diskManifest), formatByteSize(totalBytes), formatElapsed(hashDur), cacheTag, formatElapsed(authDur)))
	transferStart := time.Now()

	endpointHost := m.resolveUploadEndpoint(ctx, settings.UseInternalEndpoint)
	ossCli, err := m.newOSSClientForAuth(authResp, settings, row.ID, endpointHost)
	if err != nil {
		m.persistUploadRecord(row, authResp, diskManifest, metaBundle, nil, "error", err.Error(), totalBytes, startedAt, "")
		return nil, err
	}

	var progMu sync.Mutex
	var pkgTransferred int64
	pkgMeter := NewMeter()
	if handle != nil {
		handle.meter.Store(pkgMeter)
	}
	lastReportAt := time.Now()
	cleanPrefix := strings.TrimSuffix(authResp.Prefix, "/")

	updatePkgProgress := func(delta int64, traffic bool, fileRel string, plan *UploadPartPlan, force bool) {
		if delta != 0 {
			progMu.Lock()
			pkgTransferred += delta
			if pkgTransferred < 0 {
				pkgTransferred = 0
			}
			if totalBytes > 0 && pkgTransferred > totalBytes {
				pkgTransferred = totalBytes
			}
			curBytes := pkgTransferred
			shouldEmit := force || time.Since(lastReportAt) >= 250*time.Millisecond
			if shouldEmit {
				lastReportAt = time.Now()
			}
			progMu.Unlock()

			if traffic && delta > 0 {
				pkgMeter.Add(delta)
				m.meter.Add(delta)
			}
			if shouldEmit {
				prog := 0.0
				if totalBytes > 0 {
					prog = float64(curBytes) / float64(totalBytes)
				}
				spd := pkgMeter.Speed()
				m.cloud.UpdateUploadState(row.ID, func(st *UploadTaskState) {
					st.Status = "uploading"
					st.TransferredBytes = curBytes
					st.TotalBytes = totalBytes
					st.Progress = prog
					st.SpeedBytesPerSecond = spd
					if fileRel != "" {
						st.CurrentFile = fileRel
					}
					if plan != nil {
						st.PartSize = plan.PartSize
						st.PartCount = plan.PartCount
						st.PartParallel = plan.Parallel
					}
				}, false)
				// 高频上传进度仅走轻量 event: progress 通道，避免触发全量 event: state 重发 tasks
				m.sse.NotifyProgress()
			}
		}
	}

	// 包内文件并行受全局 DynamicLimiter 控制，按文件大小自动计算分片与并发计划；
	// 已拿到 STS 授权进入 OSS 直传阶段后采用 checkTransferActive，避免控制面短时网络抖动误杀在途分片。
	checkTransferActive := func() error {
		return m.checkEpisodeTransferActive(ctx, row.ID)
	}
	fileLimiter := m.fileLimiter
	var errMu sync.Mutex
	var firstErr error
	var wg sync.WaitGroup

	for _, entry := range diskManifest {
		if err := checkTransferActive(); err != nil {
			errMu.Lock()
			if firstErr == nil {
				firstErr = err
			}
			errMu.Unlock()
			break
		}
		if err := fileLimiter.Acquire(ctx); err != nil {
			errMu.Lock()
			if firstErr == nil {
				firstErr = err
			}
			errMu.Unlock()
			break
		}
		errMu.Lock()
		failed := firstErr != nil
		errMu.Unlock()
		if failed {
			fileLimiter.Release()
			break
		}

		wg.Add(1)
		go func(item ManifestEntry) {
			defer wg.Done()
			defer fileLimiter.Release()

			if err := checkTransferActive(); err != nil {
				errMu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				errMu.Unlock()
				return
			}
			if _, ferr := os.Stat(filepath.Join(row.Directory, failMarkerFile)); ferr == nil {
				errMu.Lock()
				if firstErr == nil {
					firstErr = fmt.Errorf("发现不合格标记，上传已停止")
				}
				errMu.Unlock()
				return
			}
			validatedPath, verr := ValidateUploadPath(row.Directory, item.Path)
			if verr != nil {
				errMu.Lock()
				if firstErr == nil {
					firstErr = verr
				}
				errMu.Unlock()
				return
			}
			stInfo, serr := os.Stat(validatedPath)
			if serr != nil || stInfo.Size() != item.Size {
				errMu.Lock()
				if firstErr == nil {
					firstErr = fmt.Errorf("上传前文件已改变，请重新质检后上传")
				}
				errMu.Unlock()
				return
			}
			curSHA, herr := ComputeFileSHA256(ctx, validatedPath, m.hashCache)
			if herr != nil || curSHA != item.SHA256 {
				errMu.Lock()
				if firstErr == nil {
					firstErr = fmt.Errorf("上传前文件已改变，请重新质检后上传")
				}
				errMu.Unlock()
				return
			}

			objectKey := cleanPrefix + "/" + item.Path
			// 仅在续传或重试场景下发 HeadObject 校验远端是否已存在一致对象；全新上传直接省掉每文件 1 次 RTT
			if authResp.Resumed || prevState.RetryCount > 0 || prevState.UploadID != "" {
				if matched, headErr := ossCli.CheckRemoteFileMatches(ctx, objectKey, item.Size, item.SHA256); headErr == nil && matched {
					updatePkgProgress(item.Size, false, item.Path, nil, true)
					return
				}
			}

			var filePlan atomic.Pointer[UploadPartPlan]
			var lastPartRetryLogNs atomic.Int64
			partParallelLimit := CalcPerFileParallelLimit(settings.Concurrency)
			if m.isBatchQCActive() && partParallelLimit > 6 {
				partParallelLimit = 6
			}
			uploadReq := UploadFileRequest{
				LocalPath:     validatedPath,
				Key:           objectKey,
				Size:          item.Size,
				SHA256:        item.SHA256,
				CheckpointDir: ckptDir,
				ParallelLimit: partParallelLimit,
				OnPlan: func(plan UploadPartPlan) {
					planCopy := plan
					filePlan.Store(&planCopy)
					m.mu.Lock()
					handle.plan = plan
					m.mu.Unlock()
				},
				OnProgress: func(delta int64) {
					updatePkgProgress(delta, false, item.Path, filePlan.Load(), false)
				},
				OnTraffic: func(delta int64) {
					if delta > 0 {
						pkgMeter.Add(delta)
						m.meter.Add(delta)
					}
				},
				OnPartRetry: func(partNum string, statusCode int, retryErr error) {
					nowNs := time.Now().UnixNano()
					prevNs := lastPartRetryLogNs.Load()
					if nowNs-prevNs < int64(5*time.Second) || !lastPartRetryLogNs.CompareAndSwap(prevNs, nowNs) {
						return
					}
					reason := fmt.Sprintf("HTTP %d", statusCode)
					if retryErr != nil {
						reason = retryErr.Error()
					}
					m.appendLog(fmt.Sprintf("⚠ [%s] %s 分片 #%s 超时或抖动，自动快速重传：%s", row.ID, item.Path, partNum, reason))
				},
			}
			uerr := ossCli.UploadFile(ctx, uploadReq)

			// 若走内网端点发生网络/超时错误，立即进入冷却并自动回退公网端点重试当前文件（对齐 1.2.18）
			if uerr != nil && endpointHost == InternalOSSEndpoint && m.opts.OverrideOSSEndpoint == "" && LooksNetwork(uerr) {
				m.deferInternalEndpoint()
				m.appendLog(fmt.Sprintf("⚠ [%s] OSS 内网端点不可用，已自动切换公网端点重试：%s", row.ID, item.Path))
				if pubCli, cerr := m.newOSSClientForAuth(authResp, m.Settings(), row.ID, PublicOSSEndpoint); cerr == nil {
					uerr = pubCli.UploadFile(ctx, uploadReq)
				}
			}

			// 若遇 STS 临时凭据过期，自动刷新授权并重试一次当前文件
			if errors.Is(uerr, ErrCredentialsExpired) {
				if refreshedRes, rerr := m.authorizeEpisodeUpload(ctx, row, metaBundle, diskManifest, checkActive); rerr == nil && !refreshedRes.completed && refreshedRes.authResp.Credentials != nil {
					retryHost := m.resolveUploadEndpoint(ctx, m.Settings().UseInternalEndpoint)
					if newCli, cerr := m.newOSSClientForAuth(refreshedRes.authResp, m.Settings(), row.ID, retryHost); cerr == nil {
						uerr = newCli.UploadFile(ctx, uploadReq)
					}
				}
			}

			if uerr != nil {
				errMu.Lock()
				if firstErr == nil {
					firstErr = uerr
				}
				errMu.Unlock()
				return
			}
		}(entry)
	}
	wg.Wait()
	transferDur := time.Since(transferStart)

	if firstErr != nil {
		m.persistUploadRecord(row, authResp, diskManifest, metaBundle, nil, "error", firstErr.Error(), totalBytes, startedAt, "")
		return nil, firstErr
	}
	if err := checkTransferActive(); err != nil {
		m.persistUploadRecord(row, authResp, diskManifest, metaBundle, nil, "paused", err.Error(), totalBytes, startedAt, "")
		return nil, err
	}

	m.cloud.UpdateUploadState(row.ID, func(st *UploadTaskState) {
		st.Status = "verifying"
		st.Progress = 1
		st.TransferredBytes = totalBytes
		st.SpeedBytesPerSecond = 0
	}, true)

	return &episodeFinalizeJob{
		row:                row,
		metaBundle:         metaBundle,
		authResp:           authResp,
		diskManifest:       diskManifest,
		fullFolderManifest: authRes.fullFolderManifest,
		totalBytes:         totalBytes,
		startedAt:          startedAt,
		prepStart:          prepStart,
		transferDur:        transferDur,
	}, nil
}

// isRegisteredManifestMismatchError 判断云端授权是否因本地过滤清单与云端已登记全目录清单不一致而被拒
func isRegisteredManifestMismatchError(err error) bool {
	if err == nil {
		return false
	}
	var apiErr *CloudAPIError
	if errors.As(err, &apiErr) {
		switch strings.ToUpper(strings.TrimSpace(apiErr.Code)) {
		case "MANIFEST_MISMATCH", "RESUME_MANIFEST_MISMATCH", "UPLOAD_MANIFEST_MISMATCH":
			return true
		}
	}
	msg := err.Error()
	return strings.Contains(msg, "已登记清单不同") || strings.Contains(msg, "与已登记清单")
}

func (m *Manager) authorizeEpisodeUpload(ctx context.Context, row EpisodeRow, metaBundle EpisodeMetadataBundle, diskManifest []ManifestEntry, checkActive func() error) (episodeAuthResult, error) {
	if err := m.cloud.FlushReviews(ctx); err != nil {
		return episodeAuthResult{}, err
	}
	if err := m.cloud.AssertReviewSynced(row.ID); err != nil {
		return episodeAuthResult{}, err
	}
	review, ok := m.cloud.HasReview(row.ID, row.UUID)
	if !ok || review.Status != "pass" {
		return episodeAuthResult{}, fmt.Errorf("云端尚未确认合格质检记录，请恢复网络后重试")
	}

	fullFolderManifest := false
	for _, entry := range diskManifest {
		if isExcludedUploadMcap(entry.Path) {
			fullFolderManifest = true
			break
		}
	}

	authorize := func(metaRaw json.RawMessage) (UploadAuthorizeResponse, error) {
		return m.cloud.AuthorizeUpload(ctx, UploadAuthorizeRequest{
			ReviewID:          review.ID,
			RelativeDirectory: row.ID,
			Manifest:          diskManifest,
			Resume:            true,
			Meta:              metaRaw,
			MetadataPolicy:    "cloud-original",
		})
	}

	authResp, err := authorize(metaBundle.Meta)
	if err != nil && !fullFolderManifest && isRegisteredManifestMismatchError(err) {
		if actErr := checkActive(); actErr != nil {
			return episodeAuthResult{}, actErr
		}
		m.activeHashWaiters.Add(1)
		fullManifest, _, fullErr := createFullManifestWithGate(ctx, row.Directory, m.hashCache, m.acquireDiskHashGate(row.Directory))
		m.activeHashWaiters.Add(-1)
		if fullErr == nil && !ManifestEqual(fullManifest, diskManifest) {
			m.appendLog(fmt.Sprintf("ℹ [%s] 云端已登记清单与过滤清单不一致，自动尝试单条数据文件夹全量清单上传（%d -> %d 个文件）", row.ID, len(diskManifest), len(fullManifest)))
			diskManifest = fullManifest
			fullFolderManifest = true
			authResp, err = authorize(metaBundle.Meta)
		}
	}
	if err != nil {
		var apiErr *CloudAPIError
		if errors.As(err, &apiErr) && apiErr.Code == "RESUME_METADATA_MISMATCH" {
			var details struct {
				Recovery *ResumeMetadataRecovery `json:"recovery"`
			}
			_ = json.Unmarshal(apiErr.Details, &details)
			rec := details.Recovery
			if rec != nil && rec.Kind == "original-pass-metadata" && len(rec.Meta) > 0 {
				var metaUUID struct {
					EpisodeUUID string `json:"episode-uuid"`
				}
				_ = json.Unmarshal(rec.Meta, &metaUUID)
				if metaUUID.EpisodeUUID == row.UUID {
					if err := checkActive(); err != nil {
						return episodeAuthResult{}, err
					}
					var metaExpected *ManifestEntry
					for i := range diskManifest {
						if diskManifest[i].Path == metaJSONFile {
							cp := diskManifest[i]
							metaExpected = &cp
							break
						}
					}
					if restErr := RestoreCloudMetadata(RestoreMetadataRequest{
						Store:     m.store,
						Directory: row.Directory,
						MetaRaw:   rec.Meta,
						Expected:  metaExpected,
						ReviewID:  review.ID,
						Fields:    rec.Fields,
					}); restErr != nil {
						return episodeAuthResult{}, restErr
					}
					var newManifest []ManifestEntry
					var merr error
					if fullFolderManifest {
						newManifest, _, merr = createFullManifestWithGate(ctx, row.Directory, m.hashCache, m.acquireDiskHashGate(row.Directory))
					} else {
						newManifest, merr = CreateManifest(ctx, row.Directory, m.hashCache)
					}
					if merr != nil {
						return episodeAuthResult{}, merr
					}
					if !manifestEqualIgnoringMeta(diskManifest, newManifest) {
						return episodeAuthResult{}, fmt.Errorf("修复采集信息期间原始文件发生变化，已保留备份，请重试")
					}
					diskManifest = newManifest
					metaBundle.Meta = rec.Meta
					authResp, err = authorize(rec.Meta)
					if err == nil {
						m.cloud.UpdateUploadState(row.ID, func(st *UploadTaskState) {
							st.RecoveryNote = "已按云端原合格记录修正本地采集信息，原文件已备份；继续恢复上传。"
						}, true)
					}
				}
			}
		}
		if err != nil {
			return episodeAuthResult{}, err
		}
	}

	if err := checkActive(); err != nil {
		return episodeAuthResult{}, err
	}

	if authResp.Status == "complete" {
		receipt, err := m.completeLocalReceipt(row, authResp.UploadID, authResp.Prefix, authResp.CompletedAt)
		if err != nil {
			return episodeAuthResult{}, err
		}
		var totalBytes int64
		for _, entry := range diskManifest {
			totalBytes += entry.Size
		}
		m.persistUploadRecord(row, authResp, diskManifest, metaBundle, receipt, "completed", "", totalBytes, time.Time{}, authResp.CompletedAt)
		return episodeAuthResult{authResp: authResp, manifest: diskManifest, metaRaw: metaBundle.Meta, completed: true, fullFolderManifest: fullFolderManifest}, nil
	}

	if authResp.Bucket != AllowedBucket || authResp.Region != AllowedRegion || !allowedCloudOSSEndpoint(authResp.Endpoint) || !ValidUploadPrefix(authResp.Prefix) {
		return episodeAuthResult{}, fmt.Errorf("云端上传目标配置无效")
	}
	if authResp.Credentials == nil || authResp.Credentials.AccessKeyID == "" || authResp.Credentials.AccessKeySecret == "" {
		return episodeAuthResult{}, fmt.Errorf("上传凭据无效")
	}
	if strings.ContainsAny(authResp.Credentials.AccessKeyID+authResp.Credentials.AccessKeySecret+authResp.Credentials.SecurityToken, "\r\n") {
		return episodeAuthResult{}, fmt.Errorf("上传凭据无效")
	}

	m.recordLastOSSAuth(row.ID, authResp)
	return episodeAuthResult{
		authResp:           authResp,
		manifest:           diskManifest,
		metaRaw:            metaBundle.Meta,
		fullFolderManifest: fullFolderManifest,
	}, nil
}

// FetchOSSCredentials 按需向云端申请临时 OSS STS 凭据并缓存（仅获取凭据，不上传任何文件）
func (m *Manager) FetchOSSCredentials(ctx context.Context, episodeID string) (LiveStateSnapshot, error) {
	if err := m.cloud.AssertAllowed(); err != nil {
		return LiveStateSnapshot{}, err
	}
	sess, ok := m.cloud.CurrentSessionCopy()
	if !ok {
		return LiveStateSnapshot{}, fmt.Errorf("请先登录云端账号")
	}

	targetID := strings.ReplaceAll(strings.TrimSpace(episodeID), "\\", "/")
	pickCandidates := func() ([]EpisodeRow, error) {
		libSnap := m.library.Snapshot()
		if libSnap.Root == "" {
			return nil, fmt.Errorf("尚未选择上传目录，请先打开包含待传合格数据的目录")
		}
		if targetID != "" {
			row, err := m.library.Locate(targetID)
			if err != nil {
				return nil, err
			}
			if row.Status != "pass" {
				return nil, fmt.Errorf("只有已标为 pass 的合格数据才能申请 OSS 上传凭据")
			}
			if row.Uploaded {
				return nil, fmt.Errorf("该条数据已完成上传，请刷新目录或选择未上传的合格数据")
			}
			return []EpisodeRow{row}, nil
		}
		var out []EpisodeRow
		for _, ep := range libSnap.Episodes {
			if ep.Status == "pass" && !ep.Uploaded && ep.Error == "" {
				out = append(out, ep)
			}
		}
		return out, nil
	}

	candidates, err := pickCandidates()
	if err != nil {
		return LiveStateSnapshot{}, err
	}
	if len(candidates) == 0 {
		return LiveStateSnapshot{}, fmt.Errorf("当前目录暂无待上传的合格数据，无法向云端申请临时 OSS 凭据（请先选择包含合格数据的目录，或发起一次上传）")
	}

	// 若首个候选条目尚无云端合格 review 缓存，先执行一次只读核对（不入队、不自动上传）
	firstID := strings.ReplaceAll(candidates[0].ID, "\\", "/")
	if _, hasRev := m.cloud.HasReview(firstID, candidates[0].UUID); !hasRev {
		if _, recErr := m.Reconcile(ctx, ReconcileOptions{Retry: false, Enqueue: false}); recErr == nil {
			candidates, err = pickCandidates()
			if err != nil {
				return LiveStateSnapshot{}, err
			}
			if len(candidates) == 0 {
				return LiveStateSnapshot{}, fmt.Errorf("当前目录的合格数据已全部完成上传，无待授权条目可签发新的 STS 凭据")
			}
		}
	}

	checkActive := func() error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return m.cloud.AssertAllowed()
	}

	recRoot := m.legacyRecoveryRoot()
	var lastErr error
	allAlreadyCompleted := true

	for _, row := range candidates {
		if err := checkActive(); err != nil {
			return LiveStateSnapshot{}, err
		}
		if err := ValidateEpisodeForUpload(row); err != nil {
			allAlreadyCompleted = false
			lastErr = err
			continue
		}

		metaBundle, merr := LoadEpisodeMetadataWithStore(m.store, recRoot, row.Directory)
		if merr != nil || len(metaBundle.Meta) == 0 || metaBundle.Inspection == nil || metaBundle.Inspection.Status != "pass" || (metaBundle.Inspection.EpisodeUUID != "" && metaBundle.Inspection.EpisodeUUID != row.UUID) {
			metaBundle, merr = m.recoverCloudRecord(ctx, row)
		}
		if merr != nil {
			allAlreadyCompleted = false
			lastErr = merr
			continue
		}
		if metaBundle.Inspection == nil || metaBundle.Inspection.Status != "pass" {
			allAlreadyCompleted = false
			lastErr = fmt.Errorf("云端质检状态非 pass：%s", row.ID)
			continue
		}

		sourceID := strings.ReplaceAll(row.ID, "\\", "/")
		if _, hasRev := m.cloud.HasReview(sourceID, row.UUID); !hasRev {
			insp := metaBundle.Inspection.Inspector
			if insp == nil || (insp.ID != "" && insp.ID != sess.User.ID) || (insp.ID == "" && insp.Username != sess.User.Username) {
				name := "（未知）"
				if insp != nil && insp.Username != "" {
					name = insp.Username
				}
				allAlreadyCompleted = false
				lastErr = fmt.Errorf("条目 %s 需使用原质检账号 %s 才能授权 OSS 凭据", row.ID, name)
				continue
			}
			if syncErr := m.cloud.RecordReview(ctx, buildReviewSubmission(row, metaBundle, "pass")); syncErr != nil {
				allAlreadyCompleted = false
				lastErr = syncErr
				continue
			}
		}

		diskManifest, manErr := CreateManifest(ctx, row.Directory, m.hashCache)
		if manErr != nil {
			allAlreadyCompleted = false
			lastErr = manErr
			continue
		}
		finCount := 0
		var hasMeta, hasQC bool
		for _, entry := range diskManifest {
			if isFinMcapName(entry.Path) {
				finCount++
			}
			if entry.Path == metaJSONFile {
				hasMeta = true
			}
			if entry.Path == qcRecordFile {
				hasQC = true
			}
		}
		if finCount != 1 || !hasMeta || !hasQC {
			allAlreadyCompleted = false
			lastErr = fmt.Errorf("条目 %s 缺少唯一 FIN.mcap、meta.json 或 qc_record.json", row.ID)
			continue
		}

		authRes, aerr := m.authorizeEpisodeUpload(ctx, row, metaBundle, diskManifest, checkActive)
		var apiErr *CloudAPIError
		if errors.As(aerr, &apiErr) && (apiErr.Code == "PASS_REQUIRED" || apiErr.Code == "REVIEW_NOT_FOUND" || apiErr.Code == "RESUME_METADATA_MISMATCH") {
			if recBundle, recErr := m.recoverCloudRecord(ctx, row); recErr == nil && recBundle.Inspection != nil && recBundle.Inspection.Status == "pass" {
				if freshManifest, ferr := CreateManifest(ctx, row.Directory, m.hashCache); ferr == nil {
					authRes, aerr = m.authorizeEpisodeUpload(ctx, row, recBundle, freshManifest, checkActive)
				}
			}
		}
		if aerr != nil {
			allAlreadyCompleted = false
			lastErr = aerr
			continue
		}
		if authRes.completed {
			continue
		}

		m.appendLog(fmt.Sprintf("已按需获取 OSS 临时凭据（参考条目：%s）", row.ID))
		return m.State(), nil
	}

	if allAlreadyCompleted && lastErr == nil {
		return LiveStateSnapshot{}, fmt.Errorf("当前目录的合格数据已全部完成上传，无待授权条目可签发新的 STS 凭据")
	}
	if lastErr != nil {
		return LiveStateSnapshot{}, lastErr
	}
	return LiveStateSnapshot{}, fmt.Errorf("未能从云端获取到有效 OSS 凭据")
}

// defaultProbeInternalEndpoint 对阿里云北京 OSS 内网端点执行无签名 HEAD 探测（4s 超时）
func defaultProbeInternalEndpoint(ctx context.Context) bool {
	probeCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(probeCtx, http.MethodHead, "https://"+AllowedBucket+"."+InternalOSSEndpoint+"/", nil)
	if err != nil {
		return false
	}
	cli := &http.Client{
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	resp, err := cli.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	okStatus := (resp.StatusCode >= 200 && resp.StatusCode < 300) || resp.StatusCode == http.StatusForbidden
	return okStatus && strings.TrimSpace(resp.Header.Get("X-Oss-Request-Id")) != ""
}

// deferInternalEndpoint 标记内网端点异常，清空健康缓存并进入 10 分钟公网回退冷却
func (m *Manager) deferInternalEndpoint() {
	m.internalMu.Lock()
	m.internalHealthyUntil = time.Time{}
	m.internalRetryAt = time.Now().Add(InternalRetryDelay)
	m.internalMu.Unlock()
}

// resolveUploadEndpoint 在启用内网开关时自动探测内网可达性，不可达则回退公网端点
func (m *Manager) resolveUploadEndpoint(ctx context.Context, useInternal bool) string {
	if !useInternal || m.opts.OverrideOSSEndpoint != "" {
		return PublicOSSEndpoint
	}
	for {
		now := time.Now()
		m.internalMu.Lock()
		if now.Before(m.internalRetryAt) {
			m.internalMu.Unlock()
			return PublicOSSEndpoint
		}
		if now.Before(m.internalHealthyUntil) {
			m.internalMu.Unlock()
			return InternalOSSEndpoint
		}
		if m.internalProbeCh != nil {
			ch := m.internalProbeCh
			m.internalMu.Unlock()
			select {
			case <-ch:
				continue
			case <-ctx.Done():
				return PublicOSSEndpoint
			}
		}
		ch := make(chan struct{})
		m.internalProbeCh = ch
		m.internalMu.Unlock()

		probeFn := m.opts.ProbeInternalEndpoint
		if probeFn == nil {
			probeFn = defaultProbeInternalEndpoint
		}
		reachable := probeFn(ctx)

		m.internalMu.Lock()
		if !reachable {
			m.internalHealthyUntil = time.Time{}
			m.internalRetryAt = time.Now().Add(InternalRetryDelay)
		} else if !time.Now().Before(m.internalRetryAt) {
			// 并发传输失败触发的冷却优先于本次 HEAD 成功结果
			m.internalHealthyUntil = time.Now().Add(InternalProbeTTL)
		}
		close(ch)
		m.internalProbeCh = nil
		useHost := PublicOSSEndpoint
		if time.Now().Before(m.internalHealthyUntil) {
			useHost = InternalOSSEndpoint
		}
		m.internalMu.Unlock()
		return useHost
	}
}

func (m *Manager) newOSSClientForAuth(auth UploadAuthorizeResponse, settings UploadSettings, episodeID string, endpointHost string) (*OSSTransferClient, error) {
	if strings.TrimSpace(endpointHost) == "" {
		endpointHost = PublicOSSEndpoint
		if settings.UseInternalEndpoint {
			endpointHost = InternalOSSEndpoint
		}
	}
	endpoint := "https://" + strings.TrimPrefix(strings.TrimPrefix(endpointHost, "https://"), "http://")
	if m.opts.OverrideOSSEndpoint != "" {
		endpoint = m.opts.OverrideOSSEndpoint
	}
	return NewOSSTransferClient(OSSClientOptions{
		Endpoint:        endpoint,
		Region:          AllowedRegion,
		Bucket:          auth.Bucket,
		AccessKeyID:     auth.Credentials.AccessKeyID,
		AccessKeySecret: auth.Credentials.AccessKeySecret,
		SecurityToken:   auth.Credentials.SecurityToken,
		NetWaitMinutes:  settings.NetWaitMinutes,
		UsePathStyle:    m.opts.UseOSSPathStyle,
		HTTPClient:      m.opts.OSSHTTPClient,
		NetWaitCallback: func(ev string, waited float64, errText string) {
			switch ev {
			case "down":
				m.mu.Lock()
				if _, alive := m.active[episodeID]; alive {
					m.setNetWaitNoticeLocked(episodeID, fmt.Sprintf("网络中断（%s），等待恢复后自动续传…", episodeID))
				}
				m.mu.Unlock()
				m.appendLog(fmt.Sprintf("⚠ [%s] 网络中断，等待恢复后自动续传：%s", episodeID, errText))
			case "tick":
				m.mu.Lock()
				if _, alive := m.active[episodeID]; alive {
					m.setNetWaitNoticeLocked(episodeID, fmt.Sprintf("网络中断，已等待 %d 秒（恢复后自动续传）", int(waited)))
				}
				m.mu.Unlock()
			default:
				m.mu.Lock()
				m.setNetWaitNoticeLocked(episodeID, "")
				m.mu.Unlock()
				switch ev {
				case "up":
					m.appendLog(fmt.Sprintf("✔ [%s] 网络已恢复（等待 %d 秒），继续传输", episodeID, int(waited)))
				case "giveup":
					m.appendLog(fmt.Sprintf("✘ [%s] 网络等待超时，已保留断点", episodeID))
				}
			}
			m.sse.Notify()
		},
	})
}

// setNetWaitNoticeLocked 持锁更新或清除指定任务的断网等待提示
func (m *Manager) setNetWaitNoticeLocked(episodeID, notice string) {
	if episodeID == "" {
		return
	}
	if notice == "" {
		delete(m.netWaitNotices, episodeID)
		return
	}
	if m.netWaitNotices == nil {
		m.netWaitNotices = make(map[string]string)
	}
	m.netWaitNotices[episodeID] = notice
}

// currentNetWaitNoticeLocked 持锁汇总当前仍在传输中的断网等待提示，并顺带剔除已退出 m.active 的陈旧条目
func (m *Manager) currentNetWaitNoticeLocked() string {
	if len(m.active) == 0 || len(m.netWaitNotices) == 0 {
		if len(m.active) == 0 && len(m.netWaitNotices) > 0 {
			clear(m.netWaitNotices)
		}
		return ""
	}
	var chosenID, chosenMsg string
	for id, msg := range m.netWaitNotices {
		if _, alive := m.active[id]; !alive {
			delete(m.netWaitNotices, id)
			continue
		}
		if chosenID == "" || id < chosenID {
			chosenID = id
			chosenMsg = msg
		}
	}
	return chosenMsg
}

func (m *Manager) persistUploadRecord(
	row EpisodeRow,
	authResp UploadAuthorizeResponse,
	manifest []ManifestEntry,
	metaBundle EpisodeMetadataBundle,
	receipt *UploadReceipt,
	status string,
	errText string,
	totalBytes int64,
	startedAt time.Time,
	completedAt string,
) {
	if m.store == nil {
		return
	}
	userID := ""
	if sess, ok := m.cloud.CurrentSessionCopy(); ok {
		userID = sess.User.ID
	}
	reviewID := ""
	qcRaw := ""
	if metaBundle.Inspection != nil {
		qcRaw = string(metaBundle.Inspection.Raw)
	}
	if rev, ok := m.cloud.HasReview(strings.ReplaceAll(row.ID, "\\", "/"), row.UUID); ok {
		reviewID = rev.ID
	}
	manifestBytes, _ := json.Marshal(manifest)
	receiptText := ""
	if receipt != nil {
		if raw, err := json.Marshal(receipt); err == nil {
			receiptText = string(raw)
		}
	}
	var elapsedMS int64
	startedText := ""
	if !startedAt.IsZero() {
		startedText = startedAt.Format(time.RFC3339)
		if status == "completed" {
			elapsedMS = time.Since(startedAt).Milliseconds()
		}
	}
	effEndpoint := PublicOSSEndpoint
	if m.Settings().UseInternalEndpoint {
		effEndpoint = InternalOSSEndpoint
	}
	if m.opts.OverrideOSSEndpoint != "" {
		effEndpoint = m.opts.OverrideOSSEndpoint
	}
	if strings.TrimSpace(authResp.Endpoint) != "" && m.opts.OverrideOSSEndpoint == "" {
		effEndpoint = authResp.Endpoint
	}
	bucket := authResp.Bucket
	if bucket == "" {
		bucket = AllowedBucket
	}
	region := authResp.Region
	if region == "" {
		region = AllowedRegion
	}
	_ = m.store.UpsertUploadRecord(statsdb.UploadRecordEntry{
		SourceID:        strings.ReplaceAll(row.ID, "\\", "/"),
		EpisodeID:       row.UUID,
		TaskDir:         row.Task,
		UserID:          userID,
		UploadID:        authResp.UploadID,
		ReviewID:        reviewID,
		Bucket:          bucket,
		Region:          region,
		Endpoint:        effEndpoint,
		Prefix:          authResp.Prefix,
		Status:          status,
		Resumed:         authResp.Resumed,
		FileCount:       len(manifest),
		TotalBytes:      totalBytes,
		DurationSeconds: row.DurationSeconds,
		ElapsedMS:       elapsedMS,
		MetaJSON:        string(metaBundle.Meta),
		QCRecordJSON:    qcRaw,
		ManifestJSON:    string(manifestBytes),
		ReceiptJSON:     receiptText,
		ErrorMessage:    errText,
		StartedAt:       startedText,
		CompletedAt:     completedAt,
	})
}

func parseDecimalUnixNS(nsStr, secStr string) uint64 {
	if s := strings.TrimSpace(nsStr); s != "" {
		if v, err := strconv.ParseUint(s, 10, 64); err == nil {
			return v
		}
	}
	s := strings.TrimSpace(secStr)
	if s == "" {
		return 0
	}
	if before, after, ok := strings.Cut(s, "."); ok {
		secPart := before
		fracPart := after
		if len(fracPart) > 9 {
			fracPart = fracPart[:9]
		} else if len(fracPart) < 9 {
			fracPart += strings.Repeat("0", 9-len(fracPart))
		}
		secVal, err1 := strconv.ParseUint(secPart, 10, 64)
		nsecVal, err2 := strconv.ParseUint(fracPart, 10, 64)
		if err1 == nil && err2 == nil {
			return secVal*1_000_000_000 + nsecVal
		}
	}
	if f, err := strconv.ParseFloat(s, 64); err == nil && f > 0 {
		return uint64(f * 1e9)
	}
	return 0
}

func (m *Manager) notifyActualUploadCompleted(
	row EpisodeRow,
	authResp UploadAuthorizeResponse,
	manifest []ManifestEntry,
	metaBundle EpisodeMetadataBundle,
	receipt *UploadReceipt,
	completedAt string,
) {
	if m.opts.OnActualUploadCompleted == nil {
		return
	}
	var mcapBytes int64
	mcapName := row.FileName
	if mcapName == "" {
		mcapName = filepath.Base(row.File)
	}
	var finFiles []string
	for _, entry := range manifest {
		if isFinMcapName(entry.Path) {
			finFiles = append(finFiles, filepath.Base(entry.Path))
		}
		if entry.Path == mcapName || isFinMcapName(entry.Path) {
			if mcapBytes == 0 {
				mcapBytes = entry.Size
			}
		}
	}
	if mcapBytes == 0 {
		mcapBytes = row.Size
	}
	if len(finFiles) == 0 && mcapName != "" {
		finFiles = []string{mcapName}
	}
	qcRaw := ""
	if metaBundle.Inspection != nil {
		qcRaw = string(metaBundle.Inspection.Raw)
	}
	var rec UploadReceipt
	if receipt != nil {
		rec = *receipt
	} else {
		rec = UploadReceipt{
			Status:      "complete",
			UploadID:    authResp.UploadID,
			Prefix:      authResp.Prefix,
			CompletedAt: completedAt,
			Identity: RecordingIdentity{
				FinalFile: mcapName,
				Size:      mcapBytes,
				MtimeMs:   row.MtimeMs,
			},
		}
	}
	if rec.CompletedAt == "" {
		rec.CompletedAt = completedAt
	}
	var startNS, endNS uint64
	durSec := row.DurationSeconds
	if metaBundle.Timing != nil {
		startNS = parseDecimalUnixNS(metaBundle.Timing.StartTimeNs, metaBundle.Timing.StartTimeUnix)
		endNS = parseDecimalUnixNS(metaBundle.Timing.EndTimeNs, metaBundle.Timing.EndTimeUnix)
		if durSec <= 0 && metaBundle.Timing.DurationSeconds > 0 {
			durSec = metaBundle.Timing.DurationSeconds
		}
	}
	if startNS == 0 {
		startNS = parseDecimalUnixNS("", row.StartTimeUnix)
	}
	if endNS == 0 {
		endNS = parseDecimalUnixNS("", row.EndTimeUnix)
	}
	var durNS uint64
	if endNS > startNS && startNS > 0 {
		durNS = endNS - startNS
	} else if durSec > 0 {
		durNS = uint64(durSec * 1e9)
	}
	finMtimeNS := int64(row.MtimeMs * 1e6)
	m.opts.OnActualUploadCompleted(ActualUploadCompletedInfo{
		EpisodeID:        row.UUID,
		SourceID:         strings.ReplaceAll(row.ID, "\\", "/"),
		Directory:        row.Directory,
		TaskDir:          row.Task,
		PrimaryFinFile:   mcapName,
		FinFileSize:      mcapBytes,
		FinMtimeNS:       finMtimeNS,
		GlobalStartNS:    startNS,
		GlobalEndNS:      endNS,
		GlobalDurationNS: durNS,
		MetaJSONRaw:      string(metaBundle.Meta),
		QCRecordRaw:      qcRaw,
		FinFiles:         finFiles,
		Receipt:          rec,
	})
}

// maybeDispatchBatchCompleted 在整批 OSS 队列完全空闲（无在途、无收尾、无排队）时汇总本批已完成的任务子目录并触发回调
func (m *Manager) maybeDispatchBatchCompleted() {
	m.mu.Lock()
	if m.ctx.Err() != nil || m.paused || m.pauseDraining || m.batchQCActive {
		m.mu.Unlock()
		return
	}
	if len(m.active) > 0 || len(m.finalizing) > 0 || len(m.queue) > 0 {
		m.mu.Unlock()
		return
	}
	cb := m.onBatchCompleted
	if cb == nil || len(m.batchCompleted) == 0 {
		m.mu.Unlock()
		return
	}
	completed := make([]EpisodeRow, 0, len(m.batchCompleted))
	completedIDs := make(map[string]struct{}, len(m.batchCompleted))
	for id, row := range m.batchCompleted {
		completed = append(completed, row)
		completedIDs[id] = struct{}{}
	}
	failedCount := len(m.batchFailed)
	clear(m.batchCompleted)
	clear(m.batchFailed)
	m.mu.Unlock()

	m.bgWG.Go(func() {
		info := m.buildBatchCompletedInfo(completed, completedIDs, failedCount)
		cb(info)
	})
}

func (m *Manager) buildBatchCompletedInfo(completed []EpisodeRow, completedIDs map[string]struct{}, failedCount int) BatchCompletedInfo {
	type taskDirAgg struct {
		path          string
		name          string
		uploadedCount int
		excludeSet    map[string]struct{}
	}
	byKey := make(map[string]*taskDirAgg)
	for _, row := range completed {
		dir := strings.TrimSpace(row.Directory)
		if dir == "" {
			continue
		}
		taskDirPath := filepath.Clean(filepath.Dir(dir))
		key := pathCompareKey(taskDirPath)
		agg, ok := byKey[key]
		if !ok {
			name := strings.TrimSpace(row.Task)
			if name == "" {
				name = filepath.Base(taskDirPath)
			}
			agg = &taskDirAgg{
				path:       taskDirPath,
				name:       name,
				excludeSet: make(map[string]struct{}),
			}
			byKey[key] = agg
		}
		agg.uploadedCount++
	}

	// 扫描当前库中同任务目录下的其余条目：凡尚未完成 OSS 上传的（待质检/不合格/失败），统一加入排除清单，防止网盘提前传走
	libSnap := m.library.Snapshot()
	for _, ep := range libSnap.Episodes {
		epDir := strings.TrimSpace(ep.Directory)
		if epDir == "" {
			continue
		}
		taskKey := pathCompareKey(filepath.Clean(filepath.Dir(epDir)))
		agg, ok := byKey[taskKey]
		if !ok {
			continue
		}
		if ep.Uploaded {
			continue
		}
		if _, doneInBatch := completedIDs[ep.ID]; doneInBatch {
			continue
		}
		subName := filepath.Base(filepath.Clean(epDir))
		if subName != "" && subName != "." && subName != ".." {
			agg.excludeSet[subName] = struct{}{}
		}
	}

	taskDirs := make([]BatchCompletedTaskDir, 0, len(byKey))
	for _, agg := range byKey {
		excludes := make([]string, 0, len(agg.excludeSet))
		for name := range agg.excludeSet {
			excludes = append(excludes, name)
		}
		sort.Strings(excludes)
		taskDirs = append(taskDirs, BatchCompletedTaskDir{
			TaskDirPath:    agg.path,
			TaskDirName:    agg.name,
			UploadedCount:  agg.uploadedCount,
			ExcludeSubdirs: excludes,
		})
	}
	sort.Slice(taskDirs, func(i, j int) bool {
		return taskDirs[i].TaskDirPath < taskDirs[j].TaskDirPath
	})

	return BatchCompletedInfo{
		CompletedEpisodes: len(completed),
		FailedEpisodes:    failedCount,
		TaskDirs:          taskDirs,
	}
}

// notifyManualReviewed 在手动质检（pass / fail / pending）落盘成功后触发统计同步回调
func (m *Manager) notifyManualReviewed(
	row EpisodeRow,
	status string,
	metaBundle EpisodeMetadataBundle,
	timing *RecordingTiming,
) {
	if m.opts.OnManualReviewed == nil || strings.TrimSpace(row.UUID) == "" {
		return
	}
	mcapName := row.FileName
	if mcapName == "" && row.File != "" {
		mcapName = filepath.Base(row.File)
	}
	var finFiles []string
	if mcapName != "" {
		finFiles = []string{mcapName}
	}
	metaRaw := strings.TrimSpace(string(metaBundle.Meta))
	if metaRaw == "" && row.Directory != "" {
		if raw, err := os.ReadFile(filepath.Join(row.Directory, metaJSONFile)); err == nil {
			metaRaw = strings.TrimSpace(string(raw))
		}
	}
	qcRaw := ""
	if metaBundle.Inspection != nil {
		qcRaw = strings.TrimSpace(string(metaBundle.Inspection.Raw))
	}
	if qcRaw == "" && row.Directory != "" {
		if raw, err := os.ReadFile(filepath.Join(row.Directory, qcRecordFile)); err == nil {
			qcRaw = strings.TrimSpace(string(raw))
		}
	}

	var startNS, endNS uint64
	durSec := row.DurationSeconds
	if timing == nil && row.StartTimeUnix == "" && row.DurationSeconds <= 0 {
		if t, terr := m.library.TimingForRow(row); terr == nil && t.DurationSeconds > 0 {
			tc := t
			timing = &tc
		}
	}
	if timing != nil {
		startNS = parseDecimalUnixNS(timing.StartTimeNs, timing.StartTimeUnix)
		endNS = parseDecimalUnixNS(timing.EndTimeNs, timing.EndTimeUnix)
		if durSec <= 0 && timing.DurationSeconds > 0 {
			durSec = timing.DurationSeconds
		}
	}
	if metaBundle.Timing != nil {
		if startNS == 0 {
			startNS = parseDecimalUnixNS(metaBundle.Timing.StartTimeNs, metaBundle.Timing.StartTimeUnix)
		}
		if endNS == 0 {
			endNS = parseDecimalUnixNS(metaBundle.Timing.EndTimeNs, metaBundle.Timing.EndTimeUnix)
		}
		if durSec <= 0 && metaBundle.Timing.DurationSeconds > 0 {
			durSec = metaBundle.Timing.DurationSeconds
		}
	}
	if startNS == 0 {
		startNS = parseDecimalUnixNS("", row.StartTimeUnix)
	}
	if endNS == 0 {
		endNS = parseDecimalUnixNS("", row.EndTimeUnix)
	}
	var durNS uint64
	if endNS > startNS && startNS > 0 {
		durNS = endNS - startNS
	} else if durSec > 0 {
		durNS = uint64(durSec * 1e9)
	}
	finMtimeNS := int64(row.MtimeMs * 1e6)

	m.opts.OnManualReviewed(ManualReviewedInfo{
		EpisodeID:        row.UUID,
		SourceID:         strings.ReplaceAll(row.ID, "\\", "/"),
		Directory:        row.Directory,
		TaskDir:          row.Task,
		QCStatus:         status,
		PrimaryFinFile:   mcapName,
		FinFileSize:      row.Size,
		FinMtimeNS:       finMtimeNS,
		GlobalStartNS:    startNS,
		GlobalEndNS:      endNS,
		GlobalDurationNS: durNS,
		MetaJSONRaw:      metaRaw,
		QCRecordRaw:      qcRaw,
		FinFiles:         finFiles,
	})
}

// inferEpisodeBucket 根据相对路径推断数据所属目录桶
func inferEpisodeBucket(relPath string) string {
	if strings.Contains(relPath, "/fail_data/") || strings.HasPrefix(relPath, "fail_data/") {
		return "fail_data"
	}
	if strings.Contains(relPath, "/data_original/") || strings.HasPrefix(relPath, "data_original/") {
		return "data_original"
	}
	return "upload"
}

// extractRowTiming 从 EpisodeRow / Timing / Metadata 中提取统一的采集起止纳秒与总时长
func (m *Manager) extractRowTiming(row EpisodeRow, metaBundle EpisodeMetadataBundle, timing *RecordingTiming) (uint64, uint64, uint64) {
	var startNS, endNS uint64
	durSec := row.DurationSeconds
	if timing != nil {
		startNS = parseDecimalUnixNS(timing.StartTimeNs, timing.StartTimeUnix)
		endNS = parseDecimalUnixNS(timing.EndTimeNs, timing.EndTimeUnix)
		if durSec <= 0 && timing.DurationSeconds > 0 {
			durSec = timing.DurationSeconds
		}
	}
	if metaBundle.Timing != nil {
		if startNS == 0 {
			startNS = parseDecimalUnixNS(metaBundle.Timing.StartTimeNs, metaBundle.Timing.StartTimeUnix)
		}
		if endNS == 0 {
			endNS = parseDecimalUnixNS(metaBundle.Timing.EndTimeNs, metaBundle.Timing.EndTimeUnix)
		}
		if durSec <= 0 && metaBundle.Timing.DurationSeconds > 0 {
			durSec = metaBundle.Timing.DurationSeconds
		}
	}
	if startNS == 0 {
		startNS = parseDecimalUnixNS("", row.StartTimeUnix)
	}
	if endNS == 0 {
		endNS = parseDecimalUnixNS("", row.EndTimeUnix)
	}
	var durNS uint64
	if endNS > startNS && startNS > 0 {
		durNS = endNS - startNS
	} else if durSec > 0 {
		durNS = uint64(durSec * 1e9)
	}
	return startNS, endNS, durNS
}

// syncLibraryToStatsStore 将上传页挂载或刷新后的目录快照批量同步到本地 SQLite（零额外磁盘 I/O）
func (m *Manager) syncLibraryToStatsStore(snap LibrarySnapshot) {
	if m.store == nil || !m.opts.SyncLibraryToStats || len(snap.Episodes) == 0 {
		return
	}
	items := make([]statsdb.UploadLibrarySyncItem, 0, len(snap.Episodes))
	for _, row := range snap.Episodes {
		if strings.TrimSpace(row.UUID) == "" {
			continue
		}
		relPath := schedule.StripDriveToRelativePath(row.Directory)
		startNS, endNS, durNS := m.extractRowTiming(row, EpisodeMetadataBundle{}, nil)
		mcapName := row.FileName
		if mcapName == "" && row.File != "" {
			mcapName = filepath.Base(row.File)
		}
		items = append(items, statsdb.UploadLibrarySyncItem{
			EpisodeID:        row.UUID,
			RelativePath:     relPath,
			SourceBucket:     inferEpisodeBucket(relPath),
			TaskDir:          row.Task,
			PrimaryFinFile:   mcapName,
			FinFileSize:      row.Size,
			FinMtimeNS:       int64(row.MtimeMs * 1e6),
			GlobalStartNS:    startNS,
			GlobalEndNS:      endNS,
			GlobalDurationNS: durNS,
			QCStatus:         row.Status,
			Uploaded:         row.Uploaded,
			ValidationError:  row.Error,
		})
	}
	if len(items) > 0 {
		_ = m.store.SyncUploadLibraryBatch(items)
	}
	m.notifyLibrarySynced(snap)
}

// syncManualReviewToStore 将手动质检状态与 review_sync 错误实时写入本地 SQLite
func (m *Manager) syncManualReviewToStore(
	row EpisodeRow,
	status string,
	metaBundle EpisodeMetadataBundle,
	timing *RecordingTiming,
	reviewSyncErr string,
	clearReviewSyncFail bool,
) {
	if m.store == nil || strings.TrimSpace(row.UUID) == "" {
		return
	}
	mcapName := row.FileName
	if mcapName == "" && row.File != "" {
		mcapName = filepath.Base(row.File)
	}
	finFilesJSON := "[]"
	if mcapName != "" {
		if b, err := json.Marshal([]string{mcapName}); err == nil {
			finFilesJSON = string(b)
		}
	}
	metaRaw := strings.TrimSpace(string(metaBundle.Meta))
	if metaRaw == "" && row.Directory != "" {
		if raw, err := os.ReadFile(filepath.Join(row.Directory, metaJSONFile)); err == nil {
			metaRaw = strings.TrimSpace(string(raw))
		}
	}
	qcRaw := ""
	if metaBundle.Inspection != nil {
		qcRaw = strings.TrimSpace(string(metaBundle.Inspection.Raw))
	}
	if qcRaw == "" && row.Directory != "" {
		if raw, err := os.ReadFile(filepath.Join(row.Directory, qcRecordFile)); err == nil {
			qcRaw = strings.TrimSpace(string(raw))
		}
	}
	startNS, endNS, durNS := m.extractRowTiming(row, metaBundle, timing)
	relPath := schedule.StripDriveToRelativePath(row.Directory)
	_ = m.store.SyncManualReviewState(statsdb.ManualReviewSyncRequest{
		EpisodeID:           row.UUID,
		RelativePath:        relPath,
		SourceBucket:        inferEpisodeBucket(relPath),
		TaskDir:             row.Task,
		PrimaryFinFile:      mcapName,
		FinFileSize:         row.Size,
		FinMtimeNS:          int64(row.MtimeMs * 1e6),
		GlobalStartNS:       startNS,
		GlobalEndNS:         endNS,
		GlobalDurationNS:    durNS,
		QCStatus:            status,
		ReviewSyncError:     reviewSyncErr,
		ClearReviewSyncFail: clearReviewSyncFail,
		MetaJSONRaw:         metaRaw,
		QCRecordRaw:         qcRaw,
		FinFilesJSON:        finFilesJSON,
	})
}

// syncReviewErrorToStore 在云端质检记录后台同步成功或失败时更新本地 SQLite 的 review_sync 错误状态
func (m *Manager) syncReviewErrorToStore(sourceID, syncErr string) {
	if m.store == nil || m.library == nil || strings.TrimSpace(sourceID) == "" {
		return
	}
	row, err := m.library.Locate(sourceID)
	if err != nil || strings.TrimSpace(row.UUID) == "" {
		return
	}
	_ = m.store.SyncManualReviewState(statsdb.ManualReviewSyncRequest{
		EpisodeID:           row.UUID,
		ReviewSyncError:     syncErr,
		ClearReviewSyncFail: syncErr == "",
	})
}

// syncTaskStateToStore 在上传任务持久状态跃迁时实时写入本地 SQLite，并触发云端 PG 增量同步
func (m *Manager) syncTaskStateToStore(id string) {
	if m.store == nil || !m.opts.SyncLibraryToStats || m.cloud == nil || m.library == nil || strings.TrimSpace(id) == "" {
		return
	}
	row, rowErr := m.library.Locate(id)
	st, ok := m.cloud.GetUploadState(id)
	epID := ""
	if rowErr == nil && strings.TrimSpace(row.UUID) != "" {
		epID = row.UUID
	} else if ok && strings.TrimSpace(st.UUID) != "" {
		epID = st.UUID
	} else if idx := strings.LastIndex(id, "/"); idx >= 0 && idx+1 < len(id) {
		epID = id[idx+1:]
	} else {
		epID = id
	}

	upd := statsdb.LiveUploadStateUpdate{
		EpisodeID: epID,
	}
	if rowErr == nil {
		relPath := schedule.StripDriveToRelativePath(row.Directory)
		upd.RelativePath = relPath
		upd.SourceBucket = inferEpisodeBucket(relPath)
		upd.TaskDir = row.Task
		upd.PrimaryFinFile = row.FileName
		upd.FinFileSize = row.Size
		upd.FinMtimeNS = int64(row.MtimeMs * 1e6)
		upd.GlobalStartNS, upd.GlobalEndNS, upd.GlobalDurationNS = m.extractRowTiming(row, EpisodeMetadataBundle{}, nil)
		upd.QCStatus = row.Status
	}
	if !ok {
		upd.LiveStatus = "idle"
	} else {
		upd.LiveStatus = st.Status
		upd.UploadProgress = st.Progress
		upd.TransferredBytes = st.TransferredBytes
		upd.UploadTotalBytes = st.TotalBytes
		upd.UploadSpeedBPS = st.SpeedBytesPerSecond
		upd.CurrentUploadFile = st.CurrentFile
		upd.ErrorMessage = st.Error
		upd.UploadID = st.UploadID
		upd.UploadPrefix = st.Prefix
		upd.UploadCompletedAt = st.CompletedAt
	}
	_ = m.store.UpdateEpisodeLiveUploadState(upd)
}

// CaptureLiveTransferReport 采集当前客户端登录账号、实测全局速率与在途数据包实时进度（供云端 PG 每 3 秒批量刷新）
func (m *Manager) CaptureLiveTransferReport() LiveTransferReport {
	var report LiveTransferReport
	if m == nil {
		return report
	}
	if m.cloud != nil {
		if sess, ok := m.cloud.CurrentSessionCopy(); ok {
			report.Account = CloudAccountBrief{
				UserID:       sess.User.ID,
				Username:     sess.User.Username,
				Supplier:     sess.User.Supplier,
				SupplierAbbr: sess.User.SupplierAbbr,
			}
		}
	}

	type activeEntry struct {
		id         string
		meter      *Meter
		finalizing bool
	}
	m.mu.Lock()
	paused := m.paused
	netNotice := m.currentNetWaitNoticeLocked()
	report.QueuedUploads = len(m.queue)
	activeEntries := make([]activeEntry, 0, len(m.active)+len(m.finalizing))
	uploadingActiveCount := 0
	for id, h := range m.active {
		var pm *Meter
		if h != nil {
			pm = h.meter.Load()
		}
		activeEntries = append(activeEntries, activeEntry{id: id, meter: pm})
		uploadingActiveCount++
	}
	for id := range m.finalizing {
		if _, dup := m.active[id]; !dup {
			activeEntries = append(activeEntries, activeEntry{id: id, finalizing: true})
		}
	}
	m.mu.Unlock()

	report.ActiveUploads = len(activeEntries)
	// 无活跃传输任务、仅剩收尾校验、已暂停或断网等待时强制归零，避免 5 秒滑窗残留速度被上报并停留
	if uploadingActiveCount == 0 || paused || netNotice != "" {
		report.TotalSpeedBPS = 0
	} else if m.meter != nil {
		report.TotalSpeedBPS = m.meter.SpeedWindow(5.0)
	}

	if len(activeEntries) == 0 || m.cloud == nil {
		return report
	}
	report.Items = make([]LiveTransferItem, 0, len(activeEntries))
	for _, entry := range activeEntries {
		id := entry.id
		st, ok := m.cloud.GetUploadState(id)
		if !ok {
			continue
		}
		epID := st.UUID
		if m.library != nil {
			if row, err := m.library.Locate(id); err == nil && row.UUID != "" {
				epID = row.UUID
			}
		}
		if epID == "" {
			if idx := strings.LastIndex(id, "/"); idx >= 0 && idx+1 < len(id) {
				epID = id[idx+1:]
			} else {
				epID = id
			}
		}
		status := st.Status
		if status == "" {
			if entry.finalizing {
				status = "verifying"
			} else {
				status = "uploading"
			}
		}
		// 实时读取单包 Meter（停滞超 5 秒自动归零）；非 uploading 阶段、暂停或断网等待时直接上报 0
		itemSpeed := 0.0
		if !paused && netNotice == "" && !entry.finalizing && status == "uploading" && entry.meter != nil {
			itemSpeed = entry.meter.Speed()
		}
		report.Items = append(report.Items, LiveTransferItem{
			EpisodeID:           epID,
			Status:              status,
			Progress:            st.Progress,
			TransferredBytes:    st.TransferredBytes,
			TotalBytes:          st.TotalBytes,
			SpeedBytesPerSecond: itemSpeed,
			CurrentFile:         st.CurrentFile,
		})
	}
	return report
}

func (m *Manager) completeLocalReceipt(row EpisodeRow, uploadID, prefix, completedAt string) (*UploadReceipt, error) {
	return m.completeLocalReceiptWithLog(row, uploadID, prefix, completedAt, "")
}

func (m *Manager) completeLocalReceiptWithLog(row EpisodeRow, uploadID, prefix, completedAt, logSuffix string) (*UploadReceipt, error) {
	if completedAt == "" {
		completedAt = time.Now().UTC().Format(time.RFC3339Nano)
	}
	receipt, err := m.library.ConfirmUploaded(row.ID, UploadConfirmation{
		UploadID:    uploadID,
		Prefix:      prefix,
		CompletedAt: completedAt,
		Persisted:   false,
	})
	if err != nil {
		return nil, err
	}
	m.cloud.UpdateUploadState(row.ID, func(st *UploadTaskState) {
		if st.UUID == "" {
			st.UUID = row.UUID
		}
		if uploadID != "" {
			st.UploadID = uploadID
		}
		if prefix != "" {
			st.Prefix = prefix
		}
		st.Status = "completed"
		st.Progress = 1
		if st.TotalBytes > 0 && st.TransferredBytes < st.TotalBytes {
			st.TransferredBytes = st.TotalBytes
		}
		st.CompletedAt = completedAt
		st.CurrentFile = ""
		st.Error = ""
		st.RetryAtUnixMs = 0
		st.RetryCount = 0
		st.ManualRetryOnly = false
		st.SpeedBytesPerSecond = 0
	}, true)
	if receipt != nil && m.opts.OnUploaded != nil {
		m.opts.OnUploaded(row.UUID, *receipt)
	}
	if m.sse != nil {
		m.sse.NotifyEpisodePatch(row.ID)
	}
	m.appendLog(fmt.Sprintf("✔ 上传完成并写入回执：%s%s", row.ID, logSuffix))
	return receipt, nil
}

func manifestEqualIgnoringMeta(a, b []ManifestEntry) bool {
	filter := func(in []ManifestEntry) []ManifestEntry {
		out := make([]ManifestEntry, 0, len(in))
		for _, item := range in {
			if item.Path != metaJSONFile {
				out = append(out, item)
			}
		}
		return out
	}
	return ManifestEqual(filter(a), filter(b))
}

func formatByteSize(n int64) string {
	switch {
	case n >= 1<<30:
		return fmt.Sprintf("%.2f GiB", float64(n)/float64(1<<30))
	case n >= 1<<20:
		return fmt.Sprintf("%.2f MiB", float64(n)/float64(1<<20))
	case n >= 1<<10:
		return fmt.Sprintf("%.1f KiB", float64(n)/float64(1<<10))
	default:
		return fmt.Sprintf("%d B", n)
	}
}

// ActiveCount 返回当前正在传输或收尾确认的活跃上传任务数（O(1) 轻量查询，不构造全量快照）
func (m *Manager) ActiveCount() int {
	if m == nil {
		return 0
	}
	m.mu.Lock()
	n := len(m.active) + len(m.finalizing)
	m.mu.Unlock()
	return n
}

// BusyStatus 返回上传模块当前是否处于忙碌状态及原因（用于更新前校验，避免深拷贝全量快照）
func (m *Manager) BusyStatus() (bool, string) {
	if m == nil {
		return false, ""
	}
	m.mu.Lock()
	activeCount := len(m.active) + len(m.finalizing)
	scanning := m.scanProgress != nil && m.scanProgress.Active
	m.mu.Unlock()
	if activeCount > 0 {
		return true, fmt.Sprintf("当前有 %d 条数据正在上传", activeCount)
	}
	if scanning {
		return true, "正在扫描上传目录"
	}
	return false, ""
}

// State 返回当前上传面板全量状态快照（含最近日志尾）
func (m *Manager) State() LiveStateSnapshot {
	snap, _ := m.captureSnapshotForSSE()
	logs, logSeq := m.logBuf.Tail(sseInitialLogLimit)
	snap.Logs = logs
	snap.LogSeq = logSeq
	snap.LogsReset = true
	return snap
}

func cloudTaskStandardOf(t CloudTask) CloudTaskStandard {
	instruction := strings.TrimSpace(t.Instruction)
	if instruction == "" {
		instruction = strings.TrimSpace(t.TaskInstruction)
	}
	if instruction == "" {
		instruction = strings.TrimSpace(t.TaskInstructionAlt)
	}
	if instruction == "" {
		instruction = strings.TrimSpace(t.Description)
	}
	sceneName := strings.TrimSpace(t.SceneName)
	if sceneName == "" {
		sceneName = strings.TrimSpace(t.SceneNameAlt)
	}
	return CloudTaskStandard{
		ID:                taskIdent(t),
		Name:              taskLabel(t),
		Instruction:       instruction,
		SceneName:         sceneName,
		SuggestedDuration: strings.TrimSpace(t.SuggestedDuration),
		ReviewStatus:      strings.TrimSpace(t.ReviewStatus),
		ReviewNotes:       strings.TrimSpace(t.ReviewNotes),
	}
}

// CloudTaskHints 按当前本地目录中的任务目录名匹配云端任务清单标准（仅返回已加载目录涉及的任务，保持低开销）
func (m *Manager) CloudTaskHints() CloudTaskHintsResponse {
	return m.SearchCloudTasks("", false)
}

// SearchCloudTasks 返回当前目录任务标准映射，并按需附带按编号/名称/场景筛选后的云端任务清单
func (m *Manager) SearchCloudTasks(query string, includeAll bool) CloudTaskHintsResponse {
	cSnap := m.cloud.Snapshot()
	tasks, _, _ := m.cloud.TasksAndDefaults()
	libSnap := m.library.Snapshot()
	byTaskDir := make(map[string]CloudTaskStandard)
	if len(tasks) > 0 {
		taskIndex := make(map[string]CloudTask, len(tasks))
		for _, t := range tasks {
			if id := taskIdent(t); id != "" {
				taskIndex[id] = t
			}
		}
		seen := make(map[string]struct{})
		for _, ep := range libSnap.Episodes {
			dir := strings.TrimSpace(ep.Task)
			if dir == "" {
				continue
			}
			if _, ok := seen[dir]; ok {
				continue
			}
			seen[dir] = struct{}{}
			inferred := InferCollection(dir, tasks)
			if inferred.TaskID != "" {
				if matched, ok := taskIndex[inferred.TaskID]; ok {
					byTaskDir[dir] = cloudTaskStandardOf(matched)
				}
			}
		}
	}
	trimmedQuery := strings.TrimSpace(query)
	resp := CloudTaskHintsResponse{
		LoggedIn:   cSnap.LoggedIn,
		TasksCount: len(tasks),
		ByTaskDir:  byTaskDir,
	}
	if includeAll || trimmedQuery != "" {
		resp.Query = trimmedQuery
		resp.Tasks = filterCloudTasks(tasks, trimmedQuery)
	}
	return resp
}

func buildOSSConfigSnapshot(cSnap CloudStateSnapshot, settings UploadSettings, lastAuth lastOSSAuthSummary) OSSConfigSnapshot {
	effEndpoint := PublicOSSEndpoint
	if settings.UseInternalEndpoint {
		effEndpoint = InternalOSSEndpoint
	}
	var supplier, abbr string
	if cSnap.Session != nil {
		supplier = cSnap.Session.Supplier
		abbr = cSnap.Session.SupplierAbbr
	}
	autoAccept := cSnap.Policy != nil && cSnap.Policy.AutomaticAcceptance
	return OSSConfigSnapshot{
		LoggedIn:                cSnap.LoggedIn,
		CloudAPIURL:             cSnap.APIURL,
		Bucket:                  AllowedBucket,
		Region:                  AllowedRegion,
		EffectiveEndpoint:       effEndpoint,
		PublicEndpoint:          PublicOSSEndpoint,
		InternalEndpoint:        InternalOSSEndpoint,
		UseInternalEndpoint:     settings.UseInternalEndpoint,
		Supplier:                supplier,
		SupplierAbbr:            abbr,
		AuthMode:                "云端下发临时 STS Token（x-oss-meta-sha256 校验）",
		AutomaticAcceptance:     autoAccept,
		Concurrency:             settings.Concurrency,
		MultipartThresholdBytes: MultipartThreshold,
		PartAllocationRule:      "< 16 MiB 直传；>= 16 MiB 采用 8 MiB 标准分片，按并发包数自动平摊总流数（单文件 1~12 路，总计约 24~32 路）",
		NetWaitMinutes:          settings.NetWaitMinutes,
		LastAuthorizedAt:        lastAuth.AuthorizedAt,
		LastEpisodeID:           lastAuth.EpisodeID,
		LastUploadID:            lastAuth.UploadID,
		LastPrefix:              lastAuth.Prefix,
		LastAccessKeyID:         lastAuth.AccessKeyID,
		LastAccessKeySecret:     lastAuth.AccessKeySecret,
		LastSecurityToken:       lastAuth.SecurityToken,
	}
}

type summaryBaselineKey struct {
	libVersion   uint64
	tasksVersion uint64
	summaryEpoch uint64
	queueEpoch   uint64
}

type summaryActiveItem struct {
	id     string
	epSize int64
}

// summaryBaseline 保存不随单次字节进度 tick 变化的整库静态汇总基线，
// 500ms progress 推送直接复用，仅按活跃任务 ID O(1) 叠加实时已传字节。
type summaryBaseline struct {
	totalCount              int
	passCount               int
	failCount               int
	pendingCount            int
	uploadedCount           int
	retryingCount           int
	passDurationSeconds     float64
	uploadedDurationSeconds float64
	pendingUploadDuration   float64
	sizeRatio               float64
	basePendingTotal        int64
	basePendingTransferred  int64
	baseInFlightTotal       int64
	baseInFlightTransferred int64
	activeItems             []summaryActiveItem
}

type summaryBaselineCache struct {
	valid    bool
	key      summaryBaselineKey
	baseline summaryBaseline
}

// summaryBaselineBuildInput 封装整库基线构建所需的无锁副本，避免函数签名传入 map
type summaryBaselineBuildInput struct {
	stateByID  map[string]UploadTaskState
	taskStates []UploadTaskState
	activeIDs  map[string]struct{}
	queueIDs   map[string]struct{}
}

// summaryDynamicInput 封装 500ms 实时叠加所需的轻量运行时参数
type summaryDynamicInput struct {
	activeCount     int
	queuedCount     int
	batchDoneBytes  int64
	paused          bool
	netNotice       string
	activeFileSlots int
	fileSlotLimit   int
	partPlans       []UploadPartPlan
}

func buildSummaryBaseline(in summaryBaselineBuildInput, visit func(fn func(ep EpisodeRow))) summaryBaseline {
	var base summaryBaseline
	var sampleManifestBytes, sampleFinBytes int64
	visit(func(ep EpisodeRow) {
		if ep.Size <= 0 {
			return
		}
		if st, ok := in.stateByID[ep.ID]; ok && st.TotalBytes >= ep.Size {
			sampleManifestBytes += st.TotalBytes
			sampleFinBytes += ep.Size
		}
	})
	sizeRatio := 1.0
	if sampleFinBytes > 0 && sampleManifestBytes > sampleFinBytes {
		sizeRatio = float64(sampleManifestBytes) / float64(sampleFinBytes)
		if sizeRatio > 2.5 {
			sizeRatio = 2.5
		}
	}
	base.sizeRatio = sizeRatio

	hasBatch := len(in.activeIDs) > 0 || len(in.queueIDs) > 0
	if len(in.activeIDs) > 0 {
		base.activeItems = make([]summaryActiveItem, 0, len(in.activeIDs))
	}

	visit(func(ep EpisodeRow) {
		base.totalCount++
		switch ep.Status {
		case "pass":
			base.passCount++
			base.passDurationSeconds += ep.DurationSeconds
			if ep.Uploaded {
				base.uploadedCount++
				base.uploadedDurationSeconds += ep.DurationSeconds
			} else {
				base.pendingUploadDuration += ep.DurationSeconds
				if _, isAct := in.activeIDs[ep.ID]; isAct {
					base.activeItems = append(base.activeItems, summaryActiveItem{
						id:     ep.ID,
						epSize: ep.Size,
					})
					return
				}
				var itemTotal, itemDone int64
				if st, hasSt := in.stateByID[ep.ID]; hasSt && st.TotalBytes > 0 {
					itemTotal = st.TotalBytes
					itemDone = min(max(st.TransferredBytes, 0), itemTotal)
				} else if ep.Size > 0 {
					itemTotal = int64(float64(ep.Size) * sizeRatio)
				}
				base.basePendingTotal += itemTotal
				base.basePendingTransferred += itemDone
				if hasBatch {
					if _, isQ := in.queueIDs[ep.ID]; isQ {
						base.baseInFlightTotal += itemTotal
						base.baseInFlightTransferred += itemDone
					}
				}
			}
		case "fail":
			base.failCount++
		default:
			base.pendingCount++
		}
	})

	for _, st := range in.taskStates {
		if st.Status == "error" || st.Status == "paused" {
			base.retryingCount++
		}
	}
	return base
}

func (m *Manager) finalizeSummaryFromBaseline(
	base summaryBaseline,
	dyn summaryDynamicInput,
	lookupState func(id string) (UploadTaskState, bool),
) UploadSummaryStats {
	var activeTotal, activeTransferred int64
	for _, item := range base.activeItems {
		var itemTotal, itemDone int64
		if st, hasSt := lookupState(item.id); hasSt && st.TotalBytes > 0 {
			itemTotal = st.TotalBytes
			itemDone = min(max(st.TransferredBytes, 0), itemTotal)
		} else if item.epSize > 0 {
			itemTotal = int64(float64(item.epSize) * base.sizeRatio)
		}
		activeTotal += itemTotal
		activeTransferred += itemDone
	}

	hasBatch := dyn.activeCount > 0 || dyn.queuedCount > 0
	var batchTransferred, batchTotal, remainingBytes int64
	if hasBatch {
		// 上传执行期间仅围绕当前批次（已完成 + 活跃 + 排队）汇总总进度与总剩余时间，
		// 避免单条完成时进度回跳，也不把未入队或报错待修的条目混入剩余时间
		inFlightTotal := base.baseInFlightTotal + activeTotal
		inFlightTransferred := base.baseInFlightTransferred + activeTransferred
		batchTotal = dyn.batchDoneBytes + inFlightTotal
		batchTransferred = dyn.batchDoneBytes + inFlightTransferred
		remainingBytes = max(inFlightTotal-inFlightTransferred, 0)
	} else {
		pendingTotal := base.basePendingTotal + activeTotal
		pendingTransferred := base.basePendingTransferred + activeTransferred
		batchTotal = pendingTotal
		batchTransferred = pendingTransferred
		remainingBytes = max(pendingTotal-pendingTransferred, 0)
	}

	sum := UploadSummaryStats{
		TotalCount:              base.totalCount,
		PassCount:               base.passCount,
		FailCount:               base.failCount,
		PendingCount:            base.pendingCount,
		UploadedCount:           base.uploadedCount,
		PassDurationSeconds:     base.passDurationSeconds,
		UploadedDurationSeconds: base.uploadedDurationSeconds,
		PendingUploadDuration:   base.pendingUploadDuration,
		ActiveCount:             dyn.activeCount,
		QueuedCount:             dyn.queuedCount,
		RetryingCount:           base.retryingCount,
		ActiveFileSlots:         dyn.activeFileSlots,
		FileSlotLimit:           dyn.fileSlotLimit,
		TransferredBytes:        batchTransferred,
		TotalBatchBytes:         batchTotal,
		RemainingBytes:          remainingBytes,
		NetworkWaitNotice:       dyn.netNotice,
	}
	if batchTotal > 0 {
		p := float64(batchTransferred) / float64(batchTotal)
		if p < 0 {
			p = 0
		} else if p > 1 {
			p = 1
		}
		sum.LiveProgress = p
	} else if sum.PassCount > 0 && sum.UploadedCount == sum.PassCount {
		sum.LiveProgress = 1
	}

	spd := m.meter.SpeedWindow(5.0)
	sum.SpeedBytesPerSecond = spd
	sum.SpeedMbps = spd * 8 / 1e6
	if hasBatch && !dyn.paused && dyn.netNotice == "" && remainingBytes > 0 {
		// 优先使用 30 秒平滑窗估算总剩余时间，吸收包间哈希与授权空隙；刚起步时回退 5 秒瞬时速率
		etaSpd := m.meter.SpeedWindow(30.0)
		if etaSpd <= 0 {
			etaSpd = spd
		}
		if etaSpd > 0 {
			etaSec := float64(remainingBytes) / etaSpd
			sum.ETASeconds = etaSec
			sum.ETAFinishUnixMs = time.Now().Add(time.Duration(etaSec * float64(time.Second))).UnixMilli()
		}
	}
	if len(dyn.partPlans) > 0 {
		best := dyn.partPlans[0]
		for _, p := range dyn.partPlans[1:] {
			if p.PartCount > best.PartCount {
				best = p
			}
		}
		sum.PartSummary = fmt.Sprintf("分片 %s × %d 片（单文件并发 %d）", formatByteSize(best.PartSize), best.PartCount, best.Parallel)
	}
	return sum
}

func (m *Manager) loadOrBuildSummaryBaseline(queueEpoch uint64) summaryBaseline {
	key := summaryBaselineKey{
		libVersion:   m.library.Version(),
		tasksVersion: m.cloud.TasksVersion(),
		summaryEpoch: m.summaryEpoch.Load(),
		queueEpoch:   queueEpoch,
	}
	m.summaryCacheMu.Lock()
	if m.summaryCache.valid && m.summaryCache.key == key {
		base := m.summaryCache.baseline
		m.summaryCacheMu.Unlock()
		return base
	}
	m.summaryCacheMu.Unlock()

	// 缓存未命中时按当前队列与任务快照重建一次基线（仅在结构/队列/持久化任务状态变化时发生）
	m.mu.Lock()
	curQueueEpoch := m.queueEpoch
	activeIDs := make(map[string]struct{}, len(m.active)+len(m.finalizing))
	for id := range m.active {
		activeIDs[id] = struct{}{}
	}
	for id := range m.finalizing {
		activeIDs[id] = struct{}{}
	}
	queueIDs := make(map[string]struct{}, len(m.queue))
	for id := range m.queue {
		queueIDs[id] = struct{}{}
	}
	m.mu.Unlock()

	buildKey := summaryBaselineKey{
		libVersion:   m.library.Version(),
		tasksVersion: m.cloud.TasksVersion(),
		summaryEpoch: m.summaryEpoch.Load(),
		queueEpoch:   curQueueEpoch,
	}
	taskStates := m.cloud.UploadStateSnapshots()
	stateByID := make(map[string]UploadTaskState, len(taskStates))
	for _, st := range taskStates {
		stateByID[st.ID] = st
	}
	base := buildSummaryBaseline(summaryBaselineBuildInput{
		stateByID:  stateByID,
		taskStates: taskStates,
		activeIDs:  activeIDs,
		queueIDs:   queueIDs,
	}, m.library.VisitEpisodes)

	// 仅当重建期间版本未漂移时写入缓存，避免旧快照覆盖新状态
	if m.library.Version() == buildKey.libVersion &&
		m.cloud.TasksVersion() == buildKey.tasksVersion &&
		m.summaryEpoch.Load() == buildKey.summaryEpoch {
		m.summaryCacheMu.Lock()
		m.summaryCache = summaryBaselineCache{
			valid:    true,
			key:      buildKey,
			baseline: base,
		}
		m.summaryCacheMu.Unlock()
	}
	return base
}

type runtimeSummarySnapshot struct {
	summary       UploadSummaryStats
	activeIDs     []string
	paused        bool
	pauseDraining bool
	scanProg      *UploadScanProgress
	active        bool
}

// captureRuntimeSummary 统一采集当前汇总指标与活跃任务 ID（命中基线缓存时零全量遍历，仅按活跃 ID O(1) 定位）
func (m *Manager) captureRuntimeSummary(includeScanProgress bool) runtimeSummarySnapshot {
	activeFileSlots, fileSlotLimit := m.fileLimiter.Stats()

	m.mu.Lock()
	activeCount := len(m.active) + len(m.finalizing)
	queuedCount := len(m.queue)
	queueEpoch := m.queueEpoch
	var activeIDs []string
	if activeCount > 0 {
		activeIDs = make([]string, 0, activeCount)
		for id := range m.active {
			activeIDs = append(activeIDs, id)
		}
		for id := range m.finalizing {
			activeIDs = append(activeIDs, id)
		}
	}
	batchDoneBytes := m.batchDoneBytes
	paused := m.paused
	pauseDraining := m.pauseDraining
	netNotice := m.currentNetWaitNoticeLocked()
	scanActive := m.scanProgress != nil && m.scanProgress.Active
	var scanProg *UploadScanProgress
	if includeScanProgress && m.scanProgress != nil {
		cp := *m.scanProgress
		if len(m.scanProgress.Disks) > 0 {
			cp.Disks = append([]UploadDiskScanProgress(nil), m.scanProgress.Disks...)
		}
		scanProg = &cp
	}
	var partPlans []UploadPartPlan
	for _, h := range m.active {
		if h.plan.PartSize > 0 {
			partPlans = append(partPlans, h.plan)
		}
	}
	m.mu.Unlock()

	base := m.loadOrBuildSummaryBaseline(queueEpoch)
	sum := m.finalizeSummaryFromBaseline(base, summaryDynamicInput{
		activeCount:     activeCount,
		queuedCount:     queuedCount,
		batchDoneBytes:  batchDoneBytes,
		paused:          paused,
		netNotice:       netNotice,
		activeFileSlots: activeFileSlots,
		fileSlotLimit:   fileSlotLimit,
		partPlans:       partPlans,
	}, m.cloud.GetUploadState)

	return runtimeSummarySnapshot{
		summary:       sum,
		activeIDs:     activeIDs,
		paused:        paused,
		pauseDraining: pauseDraining,
		scanProg:      scanProg,
		active:        activeCount > 0 || scanActive,
	}
}

// captureProgressForSSE 构造高频轻量进度快照（命中基线缓存时零全量遍历，仅按活跃任务 ID O(1) 查询实时进度）
func (m *Manager) captureProgressForSSE() (LiveProgressSnapshot, bool) {
	rt := m.captureRuntimeSummary(true)

	var activeTasks []ActiveTaskProgress
	if len(rt.activeIDs) > 0 {
		activeTasks = make([]ActiveTaskProgress, 0, len(rt.activeIDs))
		for _, id := range rt.activeIDs {
			st, ok := m.cloud.GetUploadState(id)
			if !ok {
				continue
			}
			activeTasks = append(activeTasks, ActiveTaskProgress{
				ID:                  st.ID,
				Status:              st.Status,
				Progress:            st.Progress,
				TransferredBytes:    st.TransferredBytes,
				TotalBytes:          st.TotalBytes,
				SpeedBytesPerSecond: st.SpeedBytesPerSecond,
				CurrentFile:         st.CurrentFile,
			})
		}
		sort.Slice(activeTasks, func(i, j int) bool {
			return activeTasks[i].ID < activeTasks[j].ID
		})
	}

	return LiveProgressSnapshot{
		Summary:       rt.summary,
		ActiveTasks:   activeTasks,
		Paused:        rt.paused,
		PauseDraining: rt.pauseDraining,
		ScanProgress:  rt.scanProg,
	}, rt.active
}

// NotifyPGSynced 在云端 PostgreSQL 批次同步回写完成后，推送对应上传列表条目的轻量增量补丁
func (m *Manager) NotifyPGSynced(episodeUUIDs []string) {
	if m == nil || m.library == nil || m.sse == nil || len(episodeUUIDs) == 0 {
		return
	}
	ids := m.library.EpisodeIDsByUUIDs(episodeUUIDs)
	for _, id := range ids {
		m.sse.NotifyEpisodePatch(id)
	}
}

func (m *Manager) enrichEpisodesPGSync(rows []EpisodeRow) {
	if m == nil || m.store == nil || len(rows) == 0 {
		return
	}
	uuids := make([]string, 0, len(rows))
	for _, row := range rows {
		if u := strings.TrimSpace(row.UUID); u != "" {
			uuids = append(uuids, u)
		}
	}
	if len(uuids) == 0 {
		return
	}
	states := m.store.LoadEpisodePGSyncStates(uuids)
	if len(states) == 0 {
		return
	}
	for i := range rows {
		if st, ok := states[strings.TrimSpace(rows[i].UUID)]; ok {
			rows[i].PGSynced = st.PGSynced
			rows[i].PGSyncedAt = st.PGSyncedAt
		}
	}
}

// capturePatchForSSE 构造单条状态跃迁的轻量增量补丁（仅按脏 ID O(1) 定位完整对象与最新汇总）
func (m *Manager) capturePatchForSSE(episodeIDs, taskIDs []string) (LivePatchSnapshot, bool) {
	rt := m.captureRuntimeSummary(false)

	var episodes []EpisodeRow
	if len(episodeIDs) > 0 {
		episodes = make([]EpisodeRow, 0, len(episodeIDs))
		for _, id := range episodeIDs {
			if ep, ok := m.library.EpisodeByID(id); ok {
				episodes = append(episodes, ep)
			}
		}
		m.enrichEpisodesPGSync(episodes)
	}
	var tasks []UploadTaskState
	var removedTaskIDs []string
	if len(taskIDs) > 0 {
		tasks = make([]UploadTaskState, 0, len(taskIDs))
		for _, id := range taskIDs {
			if st, ok := m.cloud.GetUploadState(id); ok {
				tasks = append(tasks, st)
			} else {
				removedTaskIDs = append(removedTaskIDs, id)
			}
		}
	}

	return LivePatchSnapshot{
		Summary:        rt.summary,
		Episodes:       episodes,
		Tasks:          tasks,
		RemovedTaskIDs: removedTaskIDs,
		Paused:         rt.paused,
		PauseDraining:  rt.pauseDraining,
	}, rt.active
}

func (m *Manager) captureSnapshotForSSE() (LiveStateSnapshot, bool) {
	cSnap := m.cloud.Snapshot()
	libSnap := m.library.Snapshot()
	m.enrichEpisodesPGSync(libSnap.Episodes)
	settings := m.Settings()
	activeFileSlots, fileSlotLimit := m.fileLimiter.Stats()
	taskStates := m.cloud.UploadStateSnapshots()
	stateByID := make(map[string]UploadTaskState, len(taskStates))
	for _, st := range taskStates {
		stateByID[st.ID] = st
	}

	m.mu.Lock()
	activeCount := len(m.active) + len(m.finalizing)
	queuedCount := len(m.queue)
	activeIDs := make(map[string]struct{}, activeCount)
	for id := range m.active {
		activeIDs[id] = struct{}{}
	}
	for id := range m.finalizing {
		activeIDs[id] = struct{}{}
	}
	queueIDs := make(map[string]struct{}, queuedCount)
	for id := range m.queue {
		queueIDs[id] = struct{}{}
	}
	batchDoneBytes := m.batchDoneBytes
	paused := m.paused
	pauseDraining := m.pauseDraining
	batchQCActive := m.batchQCActive
	netNotice := m.currentNetWaitNoticeLocked()
	lastAuth := m.lastAuth
	var lastRec *ReconcileResult
	if m.lastReconcile != nil {
		cp := *m.lastReconcile
		lastRec = &cp
	}
	var scanProg *UploadScanProgress
	if m.scanProgress != nil {
		cp := *m.scanProgress
		if len(m.scanProgress.Disks) > 0 {
			cp.Disks = append([]UploadDiskScanProgress(nil), m.scanProgress.Disks...)
		}
		scanProg = &cp
	}
	var partPlans []UploadPartPlan
	for _, h := range m.active {
		if h.plan.PartSize > 0 {
			partPlans = append(partPlans, h.plan)
		}
	}
	m.mu.Unlock()

	base := buildSummaryBaseline(summaryBaselineBuildInput{
		stateByID:  stateByID,
		taskStates: taskStates,
		activeIDs:  activeIDs,
		queueIDs:   queueIDs,
	}, func(fn func(ep EpisodeRow)) {
		for _, ep := range libSnap.Episodes {
			fn(ep)
		}
	})
	sum := m.finalizeSummaryFromBaseline(base, summaryDynamicInput{
		activeCount:     activeCount,
		queuedCount:     queuedCount,
		batchDoneBytes:  batchDoneBytes,
		paused:          paused,
		netNotice:       netNotice,
		activeFileSlots: activeFileSlots,
		fileSlotLimit:   fileSlotLimit,
		partPlans:       partPlans,
	}, func(id string) (UploadTaskState, bool) {
		st, ok := stateByID[id]
		return st, ok
	})

	sort.Slice(taskStates, func(i, j int) bool {
		return taskStates[i].ID < taskStates[j].ID
	})

	return LiveStateSnapshot{
		Cloud:        cSnap,
		Settings:     settings,
		OSSConfig:    buildOSSConfigSnapshot(cSnap, settings, lastAuth),
		Library:      libSnap,
		Summary:      sum,
		TasksVersion: m.cloud.TasksVersion(),
		Tasks:         taskStates,
		Paused:        paused,
		PauseDraining: pauseDraining,
		BatchQCActive: batchQCActive,
		ScanProgress:  scanProg,
		Reconcile:    lastRec,
	}, activeCount > 0 || (scanProg != nil && scanProg.Active)
}
