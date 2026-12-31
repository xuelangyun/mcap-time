package netdisk

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"mcap-time/internal/statsdb"
)

// ManagerOptions 定义网盘上传管理器的启动配置
type ManagerOptions struct {
	Store        *statsdb.Store // 共享 SQLite 数据库存储
	StateDir     string         // 状态与日志目录（用于可选守护进程日志目录）
	DaemonBin    string         // 可选指定的 file-sync 可执行文件路径（留空自动探测）
	AutoStart    bool           // 启动时若启用了自动托管且未检测到在线守护进程，是否自动拉起
	DisableProxy bool           // 测试场景可禁用本地回环路由代理监听
}

// DaemonSettingsUpdate 描述保存网盘守护进程、I/O 与线路设置的请求结构
type DaemonSettingsUpdate struct {
	DaemonHost          string                       `json:"daemonHost"`
	DaemonPort          int                          `json:"daemonPort"`
	AuthToken           string                       `json:"authToken"`
	AutoManage          bool                         `json:"autoManage"`
	AutoLogin           *bool                        `json:"autoLogin"`
	LowDiskWrite        *bool                        `json:"lowDiskWrite"`
	UploadOnlyMode      *bool                        `json:"uploadOnlyMode"`
	SDKTotalWorkers     *int                         `json:"sdkTotalWorkers"`
	SDKSQLiteCacheKB    *int                         `json:"sdkSqliteCacheKb"`
	UploadConcLimit     *int                         `json:"uploadConcLimit"`
	HostsMappingEnabled *bool                        `json:"hostsMappingEnabled"`
	UploadRouteMode         *string                      `json:"uploadRouteMode"`
	HostsMappings           []statsdb.NetdiskHostMapping `json:"hostsMappings"`
	DefaultScheduler        *string                      `json:"defaultScheduler"`
	AutoUploadAfterOSS      *bool                        `json:"autoUploadAfterOss"`
	AutoUploadAllowFailures *bool                        `json:"autoUploadAllowFailures"`
	AutoSwitchToNetdisk     *bool                        `json:"autoSwitchToNetdisk"`
	AutoStartAndLoginOnOSS  *bool                        `json:"autoStartAndLoginOnOss"`
	HashDedupEnabled        *bool                        `json:"hashDedupEnabled"`
	AutoDestSpace           *string                      `json:"autoDestSpace"`
	AutoDestPath            *string                      `json:"autoDestPath"`
	AutoDestFileID          *int64                       `json:"autoDestFileId"`
}

// AutoUploadSettingsUpdate 描述单独更新 OSS 完成后自动接力网盘上传配置的请求体
type AutoUploadSettingsUpdate struct {
	AutoUploadAfterOSS      *bool   `json:"autoUploadAfterOss"`
	AutoUploadAllowFailures *bool   `json:"autoUploadAllowFailures"`
	AutoSwitchToNetdisk     *bool   `json:"autoSwitchToNetdisk"`
	AutoStartAndLoginOnOSS  *bool   `json:"autoStartAndLoginOnOss"`
	HashDedupEnabled        *bool   `json:"hashDedupEnabled"`
	AutoDestSpace           *string `json:"autoDestSpace"`
	AutoDestPath            *string `json:"autoDestPath"`
	AutoDestFileID          *int64  `json:"autoDestFileId"`
}

// AuthInitRequest 描述登录并初始化网盘 SDK 会话的请求参数
type AuthInitRequest struct {
	AccountID   string `json:"accountId"`
	AccountName string `json:"accountName"`
	SaveAccount bool   `json:"saveAccount"`
	AuthMode    string `json:"authMode"`
	Endpoint    string `json:"endpoint"`
	Username    string `json:"username"`
	Password    string `json:"password"`
	TenantCode  string `json:"tenantCode"`
	TenantID    int    `json:"tenantId"`
	AccountType string `json:"accountType"`
	CountryCode string `json:"countryCode"`
	AccessKey   string `json:"accessKey"`
	SecretKey   string `json:"secretKey"`
	ClientUUID  string `json:"clientUuid"`
	ProxyHTTP   string `json:"proxyHttp"`
	ProxyHTTPS  string `json:"proxyHttps"`
	NoProxy     string `json:"noProxy"`
	ProxyUser   string `json:"proxyUser"`
	ProxyPass   string `json:"proxyPass"`
}

// BatchFolderItem 描述单组本地到云端的同步/单向备份映射
type BatchFolderItem struct {
	SyncMode         int      `json:"syncMode"`
	LocalRootPath    string   `json:"localRootPath"`
	RemoteRootPath   string   `json:"remoteRootPath"`
	RemoteRootPathID int64    `json:"remoteRootPathId"`
	RemoteParentID   int64    `json:"remoteParentId"`
	RemoteParentPath string   `json:"remoteParentPath"`
	RemoteSubdir     string   `json:"remoteSubdir"`
	RemoteSpace      string   `json:"remoteSpace"`
	ExcludePaths     []string `json:"excludePaths"`
	Scheduler        string   `json:"scheduler"`
	AutoBackup       bool     `json:"autoBackup"`
	AutoCreatePath   bool     `json:"autoCreatePath"`
	AutoStart        bool     `json:"autoStart"`
	FilterByNames    []string `json:"filterByNames"`
	FilterBySize     int64    `json:"filterBySize"`
}

// BatchFolderResult 描述单组目录任务创建结果
type BatchFolderResult struct {
	Index          int           `json:"index"`
	LocalRootPath  string        `json:"localRootPath"`
	RemoteRootPath string        `json:"remoteRootPath"`
	RemoteID       int64         `json:"remoteRootPathId"`
	OK             bool          `json:"ok"`
	Message        string        `json:"message"`
	Response       *BaseResponse `json:"response,omitempty"`
}

// BatchUploadDest 描述单次批量上传的单个云端目的目录
type BatchUploadDest struct {
	RemoteFileID int64  `json:"remoteFileId"`
	RemotePath   string `json:"remotePath"`
	RemoteSpace  string `json:"remoteSpace"`
	IsLibrary    bool   `json:"isLibrary"`
}

// BatchUploadRequest 描述单次批量上传请求
type BatchUploadRequest struct {
	LocalPaths      []string          `json:"localPaths"`
	DestList        []BatchUploadDest `json:"destList"`
	EncryptPassword string            `json:"encryptPassword"`
}

// BatchUploadResult 描述单次批量上传对单个云端目的目录的提交结果
type BatchUploadResult struct {
	RemoteFileID int64         `json:"remoteFileId"`
	OK           bool          `json:"ok"`
	Message      string        `json:"message"`
	Response     *BaseResponse `json:"response,omitempty"`
}

// OverlapCheckItem 描述单个本地目录的重叠校验结果
type OverlapCheckItem struct {
	Path    string `json:"path"`
	Overlap bool   `json:"overlap"`
	Message string `json:"message,omitempty"`
}

// Manager 统一编排网盘上传守护进程、直连云端浏览、本地路由代理、实时监控 Hub 与 SQLite 持久化
type Manager struct {
	ctx    context.Context
	cancel context.CancelFunc

	store       *statsdb.Store
	daemonCli   *DaemonClient
	daemonMgr   *DaemonManager
	cloudCli    *CloudClient
	uploadProxy *UploadRouteProxy
	hub         *Hub

	assignedMu       sync.RWMutex
	assigned         map[string]*AssignedEpisodeItem // 自动分配到网盘的已上传数据（key: task/uuid）
	unuploadedByTask map[string][]string             // 各任务目录下尚未上传 OSS 的排除子目录名

	leaseMu          sync.RWMutex
	leaseCoord       IntranetLeaseCoordinator // 可选 PostgreSQL 内网独占互斥锁协调器
	leaseStatus      IntranetLeaseStatus      // 当前内网独占租约状态快照
	effectiveRoute   string                   // 经 PG 租约仲裁后的实际生效路由（public | hosts）
	lastPushedRoute  string                   // 最近一次已成功推送给 file-sync 守护进程的路由，避免无变化时频繁调 SetNetworkProxy
	leaseLoopStarted bool

	exitMu     sync.Mutex
	safeExited bool
}

// NewManager 初始化网盘上传管理器（未找到 file-sync 二进制时优雅降级，不影响主程序启动）
func NewManager(opts ManagerOptions) (*Manager, error) {
	if opts.Store == nil {
		return nil, fmt.Errorf("netdisk.NewManager 需要有效的 SQLite Store")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cfg := opts.Store.GetNetdiskConfig()

	daemonCli := NewDaemonClient(cfg.DaemonHost, cfg.DaemonPort, cfg.AuthToken)
	logDir := filepath.Join(opts.StateDir, "daemon-logs")
	if strings.TrimSpace(opts.StateDir) == "" {
		logDir = filepath.Join("mcap-time-upload", "daemon-logs")
	}
	daemonMgr := NewDaemonManager(opts.DaemonBin, logDir, cfg.DaemonPort, IOOptions{
		LowDiskWrite:   cfg.LowDiskWrite,
		UploadOnlyMode: cfg.UploadOnlyMode,
		TotalWorkers:   cfg.SDKTotalWorkers,
		SQLiteCacheKB:  cfg.SDKSQLiteCacheKB,
	})

	var uploadProxy *UploadRouteProxy
	if !opts.DisableProxy {
		initHosts := cfg.HostsMappings
		if len(initHosts) == 0 {
			initHosts = statsdb.DefaultNetdiskHostMappings()
		}
		// 若已配置为手动固定内网 Hosts，则启动即生效 hosts；否则默认先按 public 建代理，待注入 PG 租约协调器或开传后由 auto 仲裁。
		// 登录初始化阶段由 BeginPreferHostsForEndpoint 自动对 Endpoint 域名优先走 Hosts。
		initProxyMode := "public"
		if normalizeUploadRouteMode(cfg.UploadRouteMode) == "hosts" {
			initProxyMode = "hosts"
		}
		p, err := NewUploadRouteProxy(ctx, initProxyMode, initHosts)
		if err != nil {
			log.Printf("[网盘上传] 启动内置上传路由代理失败: %v", err)
		} else {
			p.SetUpstreamProxy(cfg.ProxyHTTP, cfg.ProxyHTTPS, cfg.NoProxy, "", "")
			uploadProxy = p
		}
	}

	m := &Manager{
		ctx:              ctx,
		cancel:           cancel,
		store:            opts.Store,
		daemonCli:        daemonCli,
		daemonMgr:        daemonMgr,
		cloudCli:         NewCloudClient(),
		uploadProxy:      uploadProxy,
		assigned:         make(map[string]*AssignedEpisodeItem),
		unuploadedByTask: make(map[string][]string),
	}

	m.hub = NewHub(daemonCli, daemonMgr, m.hubMetaSnapshot)
	m.hub.SetOnFoldersUpdate(m.OnFoldersSnapshotUpdated)
	m.hub.SetOnFileCompleted(m.OnFileSyncCompleted)
	m.hub.SetUploadOnly(cfg.UploadOnlyMode)
	m.hub.Start(ctx)

	if opts.AutoStart && cfg.AutoManage && daemonMgr.Status().Managed {
		go m.startupBootstrap()
	}

	return m, nil
}

func (m *Manager) startupBootstrap() {
	cfg := m.store.GetNetdiskConfig()
	pingCtx, cancel := context.WithTimeout(m.ctx, 1200*time.Millisecond)
	reachable, _, _, _ := m.daemonCli.Ping(pingCtx)
	cancel()
	if !reachable {
		if err := m.daemonMgr.Start(cfg.DaemonPort, cfg.AuthToken); err != nil {
			log.Printf("[网盘上传] 未自动拉起守护进程: %v", err)
		} else {
			log.Printf("[网盘上传] 已自动启动 file-sync 守护进程 (port=%d, lowIO=%v, uploadOnly=%v)",
				cfg.DaemonPort, cfg.LowDiskWrite, cfg.UploadOnlyMode)
		}
	}
	if cfg.AutoLogin {
		m.AutoLoginAndResume(m.ctx)
	}
}

func (m *Manager) hubMetaSnapshot() HubMeta {
	cfg := m.store.GetNetdiskConfig()
	effMode, leaseSt := m.IntranetLeaseSnapshot()
	if m.uploadProxy != nil {
		effMode = m.uploadProxy.Mode()
	}
	if effMode == "" {
		effMode = cfg.UploadRouteMode
	}
	accName := cfg.Username
	endpoint := cfg.Endpoint
	if accounts, err := m.store.ListNetdiskAccounts(); err == nil {
		for _, a := range accounts {
			if a.IsActive {
				accName = a.Name
				endpoint = a.Endpoint
				break
			}
		}
	}
	items, sum := m.snapshotAssigned()
	return HubMeta{
		RouteMode:          cfg.UploadRouteMode,
		EffectiveRouteMode: effMode,
		IntranetLease:      leaseSt,
		ActiveAccount:      accName,
		ActiveEndpoint:     endpoint,
		AutoDestLabel:      formatAutoDestLabel(cfg),
		AutoUploadAfterOSS: cfg.AutoUploadAfterOSS,
		HashDedupEnabled:   cfg.HashDedupEnabled,
		HashCacheCount:     m.store.CountNetdiskFileHashes(),
		AssignedSummary:    sum,
		AssignedItems:      items,
	}
}

// Store 返回底层 SQLite Store
func (m *Manager) Store() *statsdb.Store { return m.store }

// Hub 返回实时监控 Hub
func (m *Manager) Hub() *Hub { return m.hub }

// DaemonClient 返回守护进程 HTTP 客户端
func (m *Manager) DaemonClient() *DaemonClient { return m.daemonCli }

// DaemonManager 返回守护进程托管器
func (m *Manager) DaemonManager() *DaemonManager { return m.daemonMgr }

// GetConfig 返回最新网盘配置与书签
func (m *Manager) GetConfig() statsdb.NetdiskConfig {
	return m.store.GetNetdiskConfig()
}

// ActiveTransferCount 返回当前活跃的网盘传输目录/任务数（供顶栏徽标与安全退出提示使用）
func (m *Manager) ActiveTransferCount() int {
	if m == nil || m.hub == nil {
		return 0
	}
	snap := m.hub.GetSnapshot()
	if !snap.DaemonReachable || !snap.DaemonInit {
		return 0
	}
	count := snap.Summary.TransferringCount
	if snap.UploadRunning.TransferDetail.RemainFiles > 0 || len(snap.UploadRunning.TaskList) > 0 {
		count += max(len(snap.UploadRunning.TaskList), 1)
	}
	return count
}

// BusyStatus 返回网盘上传是否处于活跃传输中（供自我更新判断是否延后重启）
func (m *Manager) BusyStatus() (bool, string) {
	n := m.ActiveTransferCount()
	if n > 0 {
		return true, fmt.Sprintf("当前有 %d 个网盘上传任务正在传输", n)
	}
	return false, ""
}

// Cancel 立即取消后台监控与 SSE 连接（安全退出前先断开长连接）
func (m *Manager) Cancel() {
	if m == nil {
		return
	}
	m.hub.StopWS()
	m.hub.CloseAllSubscribers()
	m.cancel()
}

// Close 释放网盘管理器资源（若尚未执行安全退出则先释放 PG 内网租约并优雅停止守护进程与本地路由代理）
func (m *Manager) Close() {
	if m == nil {
		return
	}
	exitCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	m.releaseIntranetLeaseOnExit(exitCtx)
	_ = m.SafeExitWithOptions(exitCtx, SafeExitOptions{LogoutSDK: true})
	cancel()
	m.Cancel()
	if m.uploadProxy != nil {
		_ = m.uploadProxy.Close()
	}
}

func (m *Manager) effectiveHostsMappings(cfg statsdb.NetdiskConfig) []statsdb.NetdiskHostMapping {
	if len(cfg.HostsMappings) > 0 {
		return cfg.HostsMappings
	}
	return statsdb.DefaultNetdiskHostMappings()
}

// ensureDaemonOnlineForAuth 登录/切号前检查守护进程是否在线；若离线且开启自动托管则自动拉起并短等待就绪
func (m *Manager) ensureDaemonOnlineForAuth(ctx context.Context, cfg statsdb.NetdiskConfig) {
	pingCtx, cancel := context.WithTimeout(ctx, 1200*time.Millisecond)
	reachable, _, _, _ := m.daemonCli.Ping(pingCtx)
	cancel()
	if reachable || !cfg.AutoManage || !m.daemonMgr.Status().Managed {
		return
	}
	if err := m.daemonMgr.Start(cfg.DaemonPort, cfg.AuthToken); err != nil {
		return
	}
	for i := 0; i < 10; i++ {
		select {
		case <-ctx.Done():
			return
		case <-time.After(300 * time.Millisecond):
		}
		pCtx, pCancel := context.WithTimeout(ctx, 800*time.Millisecond)
		r, _, _, _ := m.daemonCli.Ping(pCtx)
		pCancel()
		if r {
			return
		}
	}
}

// initDaemonPreferHosts 执行 file-sync 守护进程登录初始化，登录期间自动让 Endpoint 域名优先走内网 Hosts（不可达自动回退公网）
func (m *Manager) initDaemonPreferHosts(ctx context.Context, input InitInput) (*BaseResponse, error) {
	if m.uploadProxy != nil {
		cfg := m.store.GetNetdiskConfig()
		release := m.uploadProxy.BeginPreferHostsForEndpoint(input.Endpoint, m.effectiveHostsMappings(cfg))
		defer release()
	}
	return m.daemonCli.Init(ctx, input)
}

func (m *Manager) daemonNetworkProxy(httpProxy, httpsProxy, noProxy, user, pass string) NetworkProxy {
	if m.uploadProxy != nil {
		m.uploadProxy.SetUpstreamProxy(httpProxy, httpsProxy, noProxy, user, pass)
		if u := m.uploadProxy.ProxyURL(); u != "" {
			return NetworkProxy{
				HTTP:    u,
				HTTPS:   u,
				NoProxy: "127.0.0.1,localhost",
			}
		}
	}
	return NetworkProxy{
		HTTP:     strings.TrimSpace(httpProxy),
		HTTPS:    strings.TrimSpace(httpsProxy),
		NoProxy:  strings.TrimSpace(noProxy),
		Username: strings.TrimSpace(user),
		Password: pass,
	}
}

// ApplyUploadRouteToDaemon 结合当前上传状态与 PostgreSQL 内网独占互斥租约，将实际生效路由实时推送至本地路由代理和守护进程
func (m *Manager) ApplyUploadRouteToDaemon(ctx context.Context) (bool, string) {
	return m.applyUploadRouteWithOptions(ctx, false, true)
}

// ApplyUploadRouteForUpload 在即将启动或恢复网盘上传时调用：
// 使用紧凑超时（1.8s）抢占 PG 1G 内网槽位；若带宽跑满导致 PG 慢响应则不卡开传，先走 2G 公网启动上传，后台协程再择机切入 1G 内网。
func (m *Manager) ApplyUploadRouteForUpload(ctx context.Context) (bool, string) {
	frontCtx, cancel := context.WithTimeout(ctx, intranetLeaseFrontTimeout)
	defer cancel()
	return m.applyUploadRouteWithOptions(frontCtx, true, true)
}

func formatEffectiveRouteLabel(effMode string) string {
	if effMode == "hosts" {
		return "内网 1G (Hosts)"
	}
	return "公网 2G (DNS)"
}

func formatConfiguredRouteLabel(cfgMode string) string {
	switch normalizeUploadRouteMode(cfgMode) {
	case "hosts":
		return "手动内网 1G"
	case "public":
		return "手动公网 2G"
	default:
		return "自动分流"
	}
}

func (m *Manager) applyUploadRouteWithOptions(ctx context.Context, forceAcquire bool, forcePushDaemon bool) (bool, string) {
	cfg := m.store.GetNetdiskConfig()
	normCfgMode := normalizeUploadRouteMode(cfg.UploadRouteMode)
	srcHosts := cfg.HostsMappings
	if len(srcHosts) == 0 {
		srcHosts = statsdb.DefaultNetdiskHostMappings()
	}
	prevEffMode := ""
	if m.uploadProxy != nil {
		prevEffMode = m.uploadProxy.Mode()
	}
	effectiveMode, leaseSt := m.resolveEffectiveUploadRoute(ctx, normCfgMode, forceAcquire)
	closedTunnels := 0
	if m.uploadProxy != nil {
		closedTunnels = m.uploadProxy.UpdateRouting(effectiveMode, srcHosts)
	}
	if m.hub != nil && (closedTunnels > 0 || (prevEffMode != "" && prevEffMode != effectiveMode)) {
		if closedTunnels > 0 {
			m.hub.AppendLog(fmt.Sprintf("⇄ 上传线路切换：%s → %s（模式：%s，已断开 %d 条旧长连接强制切流）",
				formatEffectiveRouteLabel(prevEffMode), formatEffectiveRouteLabel(effectiveMode), formatConfiguredRouteLabel(normCfgMode), closedTunnels))
		} else {
			m.hub.AppendLog(fmt.Sprintf("⇄ 上传线路切换：%s → %s（模式：%s）",
				formatEffectiveRouteLabel(prevEffMode), formatEffectiveRouteLabel(effectiveMode), formatConfiguredRouteLabel(normCfgMode)))
		}
	}
	if m.daemonCli == nil || m.uploadProxy == nil {
		if leaseSt.Message != "" {
			return false, leaseSt.Message
		}
		return false, "本地路由代理未启用"
	}

	m.leaseMu.RLock()
	alreadyPushed := m.lastPushedRoute == effectiveMode
	m.leaseMu.RUnlock()

	if forcePushDaemon || !alreadyPushed {
		acc, _ := m.store.GetActiveNetdiskAccountWithSecrets()
		var pHTTP, pHTTPS, pNoProxy string
		if acc != nil {
			pHTTP, pHTTPS, pNoProxy = acc.ProxyHTTP, acc.ProxyHTTPS, acc.NoProxy
		} else {
			pHTTP, pHTTPS, pNoProxy = cfg.ProxyHTTP, cfg.ProxyHTTPS, cfg.NoProxy
		}
		dProxy := m.daemonNetworkProxy(pHTTP, pHTTPS, pNoProxy, "", "")

		pCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
		defer cancel()
		resp, err := m.daemonCli.SetNetworkProxy(pCtx, dProxy)
		if err != nil {
			if leaseSt.Message != "" {
				return false, leaseSt.Message
			}
			return false, "已保存配置，守护进程未连接（启动/登录后将自动生效）"
		}
		if resp != nil && resp.Code != 0 {
			return false, resp.Message
		}
		m.leaseMu.Lock()
		m.lastPushedRoute = effectiveMode
		m.leaseMu.Unlock()
	}

	tunnelNote := ""
	if closedTunnels > 0 {
		tunnelNote = fmt.Sprintf("，已断开 %d 条旧连接立即切流", closedTunnels)
	}
	if normCfgMode == "hosts" {
		return true, "已手动固定内网 1G（Hosts 路由，不受自动分流限制" + tunnelNote + "）"
	}
	if normCfgMode == "public" {
		return true, "已手动固定公网 2G（公网 DNS 路由，绕过系统 hosts" + tunnelNote + "）"
	}
	if leaseSt.FallbackPublic && leaseSt.Message != "" {
		return true, leaseSt.Message + tunnelNote
	}
	if effectiveMode == "hosts" {
		if leaseSt.Enabled && leaseSt.Message != "" {
			return true, leaseSt.Message + tunnelNote
		}
		if leaseSt.Enabled {
			return true, "上传中 · 本机已占用 1G 内网 Hosts 出口（其余机器自动分流 2G 公网）" + tunnelNote
		}
		return true, "上传已切换为内网 Hosts 路由（无需重启守护进程" + tunnelNote + "）"
	}
	if wantsIntranetSlot(normCfgMode) && leaseSt.Enabled && leaseSt.Message != "" {
		return true, leaseSt.Message + tunnelNote
	}
	return true, "上传已切换为公网 DNS 路由（2G 公网出口，绕过系统 hosts" + tunnelNote + "）"
}

// UpdateDaemonSettings 更新守护进程连接、低 I/O 调优与 Hosts 映射设置
func (m *Manager) UpdateDaemonSettings(ctx context.Context, req DaemonSettingsUpdate) (statsdb.NetdiskConfig, bool, string, error) {
	if req.DaemonPort <= 0 || req.DaemonPort > 65535 {
		return statsdb.NetdiskConfig{}, false, "", fmt.Errorf("守护进程端口必须在 1-65535 之间")
	}
	host := strings.TrimSpace(req.DaemonHost)
	if host == "" {
		host = "127.0.0.1"
	}

	cfg, err := m.store.UpdateNetdiskConfig(func(c *statsdb.NetdiskConfig) {
		c.DaemonHost = host
		c.DaemonPort = req.DaemonPort
		c.AuthToken = req.AuthToken
		c.AutoManage = req.AutoManage
		if req.AutoLogin != nil {
			c.AutoLogin = *req.AutoLogin
		}
		if req.LowDiskWrite != nil {
			c.LowDiskWrite = *req.LowDiskWrite
		}
		if req.UploadOnlyMode != nil {
			c.UploadOnlyMode = *req.UploadOnlyMode
		}
		if req.SDKTotalWorkers != nil && *req.SDKTotalWorkers >= 1 && *req.SDKTotalWorkers <= 16 {
			c.SDKTotalWorkers = *req.SDKTotalWorkers
		}
		if req.SDKSQLiteCacheKB != nil && *req.SDKSQLiteCacheKB >= 2048 && *req.SDKSQLiteCacheKB <= 262144 {
			c.SDKSQLiteCacheKB = *req.SDKSQLiteCacheKB
		}
		if req.UploadConcLimit != nil && *req.UploadConcLimit >= 1 && *req.UploadConcLimit <= 16 {
			c.UploadConcLimit = *req.UploadConcLimit
		}
		if req.HostsMappingEnabled != nil {
			c.HostsMappingEnabled = *req.HostsMappingEnabled
		}
		if req.UploadRouteMode != nil {
			c.UploadRouteMode = normalizeUploadRouteMode(*req.UploadRouteMode)
		}
		if req.HostsMappings != nil {
			cleaned := make([]statsdb.NetdiskHostMapping, 0, len(req.HostsMappings))
			for _, hm := range req.HostsMappings {
				ip := strings.TrimSpace(hm.IP)
				h := strings.ToLower(strings.TrimSpace(hm.Host))
				if ip != "" && h != "" {
					cleaned = append(cleaned, statsdb.NetdiskHostMapping{IP: ip, Host: h})
				}
			}
			c.HostsMappings = cleaned
		}
		if req.DefaultScheduler != nil && strings.TrimSpace(*req.DefaultScheduler) != "" {
			c.DefaultScheduler = strings.TrimSpace(*req.DefaultScheduler)
		}
		if req.AutoUploadAfterOSS != nil {
			c.AutoUploadAfterOSS = *req.AutoUploadAfterOSS
		}
		if req.AutoUploadAllowFailures != nil {
			c.AutoUploadAllowFailures = *req.AutoUploadAllowFailures
		}
		if req.AutoSwitchToNetdisk != nil {
			c.AutoSwitchToNetdisk = *req.AutoSwitchToNetdisk
		}
		if req.AutoStartAndLoginOnOSS != nil {
			c.AutoStartAndLoginOnOSS = *req.AutoStartAndLoginOnOSS
		}
		if req.HashDedupEnabled != nil {
			c.HashDedupEnabled = *req.HashDedupEnabled
		}
		if req.AutoDestSpace != nil {
			c.AutoDestSpace = normalizeSpace(*req.AutoDestSpace)
		}
		if req.AutoDestPath != nil {
			trimmed := strings.TrimSpace(*req.AutoDestPath)
			if trimmed == "" {
				c.AutoDestPath = ""
			} else {
				c.AutoDestPath = CleanCloudPath(trimmed)
			}
		}
		if req.AutoDestFileID != nil {
			if *req.AutoDestFileID <= 0 {
				c.AutoDestFileID = -1
			} else {
				c.AutoDestFileID = *req.AutoDestFileID
			}
		}
	})
	if err != nil {
		return cfg, false, "", err
	}

	m.daemonMgr.SetIOOptions(IOOptions{
		LowDiskWrite:   cfg.LowDiskWrite,
		UploadOnlyMode: cfg.UploadOnlyMode,
		TotalWorkers:   cfg.SDKTotalWorkers,
		SQLiteCacheKB:  cfg.SDKSQLiteCacheKB,
	})
	m.hub.SetUploadOnly(cfg.UploadOnlyMode)
	m.cloudCli.Reset()
	m.daemonCli.SetTarget(cfg.DaemonHost, cfg.DaemonPort, cfg.AuthToken)
	applied, msg := m.ApplyUploadRouteToDaemon(ctx)
	m.hub.RestartWS(m.ctx)
	m.hub.TriggerRefresh()
	return cfg, applied, msg, nil
}

func normalizeUploadRouteMode(mode string) string {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "public":
		return "public"
	case "hosts":
		return "hosts"
	default:
		return "auto"
	}
}

// SwitchUploadRoute 秒级热切换上传线路模式（auto | public | hosts）
func (m *Manager) SwitchUploadRoute(ctx context.Context, mode string, hosts []statsdb.NetdiskHostMapping) (statsdb.NetdiskConfig, bool, string, error) {
	normMode := normalizeUploadRouteMode(mode)
	cfg, err := m.store.UpdateNetdiskConfig(func(c *statsdb.NetdiskConfig) {
		c.UploadRouteMode = normMode
		if hosts != nil {
			cleaned := make([]statsdb.NetdiskHostMapping, 0, len(hosts))
			for _, hm := range hosts {
				ip := strings.TrimSpace(hm.IP)
				h := strings.ToLower(strings.TrimSpace(hm.Host))
				if ip != "" && h != "" {
					cleaned = append(cleaned, statsdb.NetdiskHostMapping{IP: ip, Host: h})
				}
			}
			c.HostsMappings = cleaned
		}
	})
	if err != nil {
		return cfg, false, "", err
	}
	applied, msg := m.ApplyUploadRouteToDaemon(ctx)
	m.hub.TriggerRefresh()
	return cfg, applied, msg, nil
}

// BuildCloudCredentials 构建直连网盘 REST API 所需的认证凭据
func (m *Manager) BuildCloudCredentials() (AccountCredentials, error) {
	acc, err := m.store.GetActiveNetdiskAccountWithSecrets()
	if err != nil {
		return AccountCredentials{}, err
	}
	if acc == nil {
		return AccountCredentials{}, fmt.Errorf("请先在「网盘设置」中保存并登录一个网盘账号，才能浏览云端目录")
	}
	sdkCID, sdkCSec := m.store.GetNetdiskSDKClientCredentials()
	cfg := m.store.GetNetdiskConfig()
	uuid := acc.ClientUUID
	if uuid == "" {
		uuid = cfg.ClientUUID
	}
	srcHosts := m.effectiveHostsMappings(cfg)
	return AccountCredentials{
		Endpoint:            acc.Endpoint,
		ClientUUID:          uuid,
		ClientID:            sdkCID,
		ClientSecret:        sdkCSec,
		AuthMode:            acc.AuthMode,
		Username:            acc.Username,
		Password:            acc.Password,
		TenantCode:          acc.TenantCode,
		TenantID:            acc.TenantID,
		AccountType:         acc.AccountType,
		CountryCode:         acc.CountryCode,
		AccessKey:           acc.AccessKey,
		SecretKey:           acc.SecretKey,
		ProxyHTTP:           acc.ProxyHTTP,
		ProxyHTTPS:          acc.ProxyHTTPS,
		NoProxy:             acc.NoProxy,
		HostsMappingEnabled: len(srcHosts) > 0,
		HostsMappings:       srcHosts,
	}, nil
}

// TestConnection 直接测试表单或已保存账号与网盘服务端的连通性和登录鉴权（优先走内网 Hosts，不可达自动回退公网；不改动当前守护进程会话）
func (m *Manager) TestConnection(ctx context.Context, req AuthInitRequest) (int64, error) {
	cfg := m.store.GetNetdiskConfig()
	sdkCID, sdkCSec := m.store.GetNetdiskSDKClientCredentials()
	srcHosts := m.effectiveHostsMappings(cfg)

	creds := AccountCredentials{
		Endpoint:            strings.TrimSpace(req.Endpoint),
		ClientUUID:          strings.TrimSpace(req.ClientUUID),
		ClientID:            sdkCID,
		ClientSecret:        sdkCSec,
		AuthMode:            strings.TrimSpace(req.AuthMode),
		Username:            strings.TrimSpace(req.Username),
		Password:            req.Password,
		TenantCode:          strings.TrimSpace(req.TenantCode),
		TenantID:            req.TenantID,
		AccountType:         strings.TrimSpace(req.AccountType),
		CountryCode:         strings.TrimSpace(req.CountryCode),
		AccessKey:           strings.TrimSpace(req.AccessKey),
		SecretKey:           strings.TrimSpace(req.SecretKey),
		ProxyHTTP:           strings.TrimSpace(req.ProxyHTTP),
		ProxyHTTPS:          strings.TrimSpace(req.ProxyHTTPS),
		NoProxy:             strings.TrimSpace(req.NoProxy),
		HostsMappingEnabled: len(srcHosts) > 0,
		HostsMappings:       srcHosts,
	}

	// 若未传密码/密钥且存在已保存账号，则自动复用已加密保存的凭据做连通性验证
	if creds.Endpoint == "" || (creds.AuthMode != "aksk" && creds.Password == "") || (creds.AuthMode == "aksk" && creds.SecretKey == "") {
		var saved *statsdb.NetdiskAccount
		if strings.TrimSpace(req.AccountID) != "" {
			saved, _ = m.store.GetNetdiskAccountWithSecrets(strings.TrimSpace(req.AccountID))
		} else {
			saved, _ = m.store.GetActiveNetdiskAccountWithSecrets()
		}
		if saved != nil {
			if creds.Endpoint == "" {
				creds.Endpoint = saved.Endpoint
			}
			if creds.AuthMode == "" {
				creds.AuthMode = saved.AuthMode
			}
			if creds.Username == "" {
				creds.Username = saved.Username
			}
			if creds.Password == "" && strings.EqualFold(creds.Endpoint, saved.Endpoint) && strings.EqualFold(creds.Username, saved.Username) {
				creds.Password = saved.Password
			}
			if creds.AccessKey == "" {
				creds.AccessKey = saved.AccessKey
			}
			if creds.SecretKey == "" && strings.EqualFold(creds.Endpoint, saved.Endpoint) && creds.AccessKey == saved.AccessKey {
				creds.SecretKey = saved.SecretKey
			}
			if creds.TenantCode == "" {
				creds.TenantCode = saved.TenantCode
			}
			if creds.ClientUUID == "" {
				creds.ClientUUID = saved.ClientUUID
			}
		}
	}

	if creds.Endpoint == "" {
		return 0, fmt.Errorf("请填写网盘服务端地址 Endpoint（需以 /v8 结尾）")
	}
	if !strings.Contains(creds.Endpoint, "/v8") {
		return 0, fmt.Errorf("网盘服务端地址必须包含 /v8 前缀（例如 https://disk.simiyun.cn/v8）")
	}
	if creds.ClientUUID == "" {
		creds.ClientUUID = cfg.ClientUUID
	}
	if creds.AccountType == "" {
		creds.AccountType = "account"
	}
	if creds.CountryCode == "" {
		creds.CountryCode = "+86"
	}
	return m.cloudCli.TestConnection(ctx, creds)
}

// InitAuth 登录网盘并初始化守护进程会话，可选自动加密保存账号
func (m *Manager) InitAuth(ctx context.Context, req AuthInitRequest) (*BaseResponse, []statsdb.NetdiskAccount, error) {
	req.Endpoint = strings.TrimSpace(req.Endpoint)
	if req.Endpoint == "" {
		return nil, nil, fmt.Errorf("服务端地址 Endpoint 不能为空（例如 https://disk.simiyun.cn/v8）")
	}
	if !strings.Contains(req.Endpoint, "/v8") {
		return nil, nil, fmt.Errorf("服务端地址必须包含 /v8 前缀，例如 https://disk.simiyun.cn/v8")
	}

	// 若未填明文密码/密钥但指定了已保存账号（或匹配当前活跃账号），自动回填解密凭据避免脱敏空值阻断登录
	if req.Password == "" && req.SecretKey == "" {
		var saved *statsdb.NetdiskAccount
		if strings.TrimSpace(req.AccountID) != "" {
			saved, _ = m.store.GetNetdiskAccountWithSecrets(strings.TrimSpace(req.AccountID))
		} else {
			saved, _ = m.store.GetActiveNetdiskAccountWithSecrets()
		}
		if saved != nil && strings.EqualFold(saved.Endpoint, req.Endpoint) {
			if req.AuthMode == "aksk" && req.AccessKey == saved.AccessKey {
				req.SecretKey = saved.SecretKey
			} else if req.AuthMode != "aksk" && strings.EqualFold(strings.TrimSpace(req.Username), saved.Username) {
				req.Password = saved.Password
			}
		}
	}

	cfg := m.store.GetNetdiskConfig()
	uuid := strings.TrimSpace(req.ClientUUID)
	if uuid == "" {
		uuid = cfg.ClientUUID
	}
	upConc := max(cfg.UploadConcLimit, 1)
	downConc := 2
	if cfg.UploadOnlyMode {
		downConc = 1
	}

	// 如果守护进程未在线且启用了自动托管，尝试先自动启动守护进程再执行初始化
	m.ensureDaemonOnlineForAuth(ctx, cfg)

	input := InitInput{
		Endpoint:    req.Endpoint,
		ClientUUID:  uuid,
		Username:    strings.TrimSpace(req.Username),
		Password:    req.Password,
		TenantCode:  strings.TrimSpace(req.TenantCode),
		TenantID:    req.TenantID,
		AccountType: strings.TrimSpace(req.AccountType),
		CountryCode: strings.TrimSpace(req.CountryCode),
		AccessKey:   strings.TrimSpace(req.AccessKey),
		SecretKey:   strings.TrimSpace(req.SecretKey),
		Lang:        "zh-CN",
		AppVersion:  "8.3.0",
		ProjectName: "netdisk-file-sync",
		TransferConcurrentLimit: TransferConcurrentLimit{
			UploadConcurrentLimit:   upConc,
			DownloadConcurrentLimit: downConc,
		},
		NetworkProxy: m.daemonNetworkProxy(req.ProxyHTTP, req.ProxyHTTPS, req.NoProxy, req.ProxyUser, req.ProxyPass),
	}

	resp, err := m.initDaemonPreferHosts(ctx, input)
	if err != nil {
		return nil, nil, fmt.Errorf("连接 file-sync 守护进程失败: %w", err)
	}

	_, _ = m.store.UpdateNetdiskConfig(func(c *statsdb.NetdiskConfig) {
		c.Endpoint = req.Endpoint
		c.Username = strings.TrimSpace(req.Username)
		c.TenantCode = strings.TrimSpace(req.TenantCode)
		c.TenantID = req.TenantID
		if req.AccountType != "" {
			c.AccountType = req.AccountType
		}
		if req.CountryCode != "" {
			c.CountryCode = req.CountryCode
		}
		c.ClientUUID = uuid
		c.ProxyHTTP = strings.TrimSpace(req.ProxyHTTP)
		c.ProxyHTTPS = strings.TrimSpace(req.ProxyHTTPS)
		c.NoProxy = strings.TrimSpace(req.NoProxy)
	})

	ok := resp.Code == 0
	if req.SaveAccount {
		authMode := req.AuthMode
		if authMode == "" {
			if req.AccessKey != "" && req.Username == "" {
				authMode = "aksk"
			} else {
				authMode = "pwd"
			}
		}
		_, _ = m.store.SaveNetdiskAccount(statsdb.NetdiskAccount{
			ID:          strings.TrimSpace(req.AccountID),
			Name:        req.AccountName,
			Endpoint:    req.Endpoint,
			AuthMode:    authMode,
			Username:    strings.TrimSpace(req.Username),
			Password:    req.Password,
			TenantCode:  strings.TrimSpace(req.TenantCode),
			TenantID:    req.TenantID,
			AccountType: strings.TrimSpace(req.AccountType),
			CountryCode: strings.TrimSpace(req.CountryCode),
			AccessKey:   strings.TrimSpace(req.AccessKey),
			SecretKey:   strings.TrimSpace(req.SecretKey),
			ClientUUID:  uuid,
			ProxyHTTP:   strings.TrimSpace(req.ProxyHTTP),
			ProxyHTTPS:  strings.TrimSpace(req.ProxyHTTPS),
			NoProxy:     strings.TrimSpace(req.NoProxy),
			IsActive:    ok,
			LastUsedAt:  time.Now().Unix(),
		})
	}

	if ok {
		m.cloudCli.Reset()
		_, _ = m.ApplyUploadRouteToDaemon(ctx)
		if cfg.UploadSpeedLimitMB > 0 {
			_, _ = m.daemonCli.SetSpeedLimit(ctx, SpeedLimit{
				UploadLimit: uint64(cfg.UploadSpeedLimitMB * 1024 * 1024),
			})
		}
	}
	m.hub.TriggerRefresh()
	accounts, _ := m.store.ListNetdiskAccounts()
	return resp, accounts, nil
}

// ActivateAccount 使用 SQLite 中加密保存的网盘账号一键切换并初始化守护进程
func (m *Manager) ActivateAccount(ctx context.Context, accountID string) (*BaseResponse, []statsdb.NetdiskAccount, error) {
	acc, err := m.store.GetNetdiskAccountWithSecrets(strings.TrimSpace(accountID))
	if err != nil {
		return nil, nil, err
	}
	if acc.AuthMode == "pwd" && acc.Password == "" {
		return nil, nil, fmt.Errorf("该账号未保存密码，请在网盘设置表单中输入密码登录")
	}
	if acc.AuthMode == "aksk" && acc.SecretKey == "" {
		return nil, nil, fmt.Errorf("该账号未保存 SecretKey，请在网盘设置表单中输入后登录")
	}

	cfg := m.store.GetNetdiskConfig()
	upConc := max(cfg.UploadConcLimit, 1)
	downConc := 2
	if cfg.UploadOnlyMode {
		downConc = 1
	}

	m.ensureDaemonOnlineForAuth(ctx, cfg)

	resp, err := m.initDaemonPreferHosts(ctx, InitInput{
		Endpoint:    acc.Endpoint,
		ClientUUID:  acc.ClientUUID,
		Username:    acc.Username,
		Password:    acc.Password,
		TenantCode:  acc.TenantCode,
		TenantID:    acc.TenantID,
		AccountType: acc.AccountType,
		CountryCode: acc.CountryCode,
		AccessKey:   acc.AccessKey,
		SecretKey:   acc.SecretKey,
		Lang:        "zh-CN",
		AppVersion:  "8.3.0",
		ProjectName: "netdisk-file-sync",
		TransferConcurrentLimit: TransferConcurrentLimit{
			UploadConcurrentLimit:   upConc,
			DownloadConcurrentLimit: downConc,
		},
		NetworkProxy: m.daemonNetworkProxy(acc.ProxyHTTP, acc.ProxyHTTPS, acc.NoProxy, "", ""),
	})
	if err != nil {
		return nil, nil, fmt.Errorf("连接 file-sync 守护进程失败: %w", err)
	}

	if resp.Code == 0 {
		m.cloudCli.Reset()
		_ = m.store.MarkNetdiskAccountActive(acc.ID)
		_, _ = m.store.UpdateNetdiskConfig(func(c *statsdb.NetdiskConfig) {
			c.Endpoint = acc.Endpoint
			c.Username = acc.Username
			c.TenantCode = acc.TenantCode
			c.TenantID = acc.TenantID
			c.AccountType = acc.AccountType
			c.CountryCode = acc.CountryCode
			c.ClientUUID = acc.ClientUUID
			c.ProxyHTTP = acc.ProxyHTTP
			c.ProxyHTTPS = acc.ProxyHTTPS
			c.NoProxy = acc.NoProxy
		})
		_, _ = m.ApplyUploadRouteToDaemon(ctx)
		if cfg.UploadSpeedLimitMB > 0 {
			_, _ = m.daemonCli.SetSpeedLimit(ctx, SpeedLimit{
				UploadLimit: uint64(cfg.UploadSpeedLimitMB * 1024 * 1024),
			})
		}
	}
	m.hub.TriggerRefresh()
	accounts, _ := m.store.ListNetdiskAccounts()
	return resp, accounts, nil
}

// LogoutAuth 注销当前网盘守护进程会话并清除直连缓存
func (m *Manager) LogoutAuth(ctx context.Context) (*BaseResponse, error) {
	resp, err := m.daemonCli.Logout(ctx)
	if err != nil {
		return nil, err
	}
	m.cloudCli.Reset()
	m.hub.TriggerRefresh()
	return resp, nil
}

// AutoLoginAndResume 等待守护进程就绪后自动登录已保存的活跃网盘账号并续传上次安全退出保存的任务
func (m *Manager) AutoLoginAndResume(ctx context.Context) {
	cfg := m.store.GetNetdiskConfig()
	if !cfg.AutoLogin {
		return
	}

	var reachable, initialized bool
	for i := 0; i < 16; i++ {
		if ctx.Err() != nil {
			return
		}
		pingCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
		r, initFlag, _, _ := m.daemonCli.Ping(pingCtx)
		cancel()
		reachable, initialized = r, initFlag
		if reachable {
			break
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(500 * time.Millisecond):
		}
	}
	if !reachable {
		return
	}

	if !initialized {
		acc, err := m.store.GetActiveNetdiskAccountWithSecrets()
		if err != nil || acc == nil {
			return
		}
		if (acc.AuthMode == "pwd" && acc.Password == "") || (acc.AuthMode == "aksk" && acc.SecretKey == "") {
			return
		}
		upConc := max(cfg.UploadConcLimit, 1)
		downConc := 2
		if cfg.UploadOnlyMode {
			downConc = 1
		}
		initCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
		resp, err := m.initDaemonPreferHosts(initCtx, InitInput{
			Endpoint:    acc.Endpoint,
			ClientUUID:  acc.ClientUUID,
			Username:    acc.Username,
			Password:    acc.Password,
			TenantCode:  acc.TenantCode,
			TenantID:    acc.TenantID,
			AccountType: acc.AccountType,
			CountryCode: acc.CountryCode,
			AccessKey:   acc.AccessKey,
			SecretKey:   acc.SecretKey,
			Lang:        "zh-CN",
			AppVersion:  "8.3.0",
			ProjectName: "netdisk-file-sync",
			TransferConcurrentLimit: TransferConcurrentLimit{
				UploadConcurrentLimit:   upConc,
				DownloadConcurrentLimit: downConc,
			},
			NetworkProxy: m.daemonNetworkProxy(acc.ProxyHTTP, acc.ProxyHTTPS, acc.NoProxy, "", ""),
		})
		cancel()
		if err != nil || resp == nil || resp.Code != 0 {
			log.Printf("[网盘上传] 自动登录账号 %s 失败: err=%v", acc.Name, err)
			return
		}
		initialized = true
		log.Printf("[网盘上传] 已自动登录网盘账号: %s (%s)", acc.Name, acc.Endpoint)
	}

	if initialized {
		_, _ = m.ApplyUploadRouteToDaemon(ctx)
		if cfg.UploadSpeedLimitMB > 0 {
			limCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
			_, _ = m.daemonCli.SetSpeedLimit(limCtx, SpeedLimit{
				UploadLimit: uint64(cfg.UploadSpeedLimitMB * 1024 * 1024),
			})
			cancel()
		}
		m.resumeAfterLogin(ctx)
		m.hub.TriggerRefresh()
	}
}

func (m *Manager) resumeAfterLogin(ctx context.Context) {
	resumeSt, err := m.store.LoadNetdiskResumeState()
	if err != nil || resumeSt == nil {
		return
	}

	select {
	case <-ctx.Done():
		return
	case <-time.After(600 * time.Millisecond):
	}

	if len(resumeSt.ActiveFolders) > 0 || resumeSt.ResumeUpload || resumeSt.ResumeSessionUp {
		// 恢复上次未完成的网盘上传前，先抢占 1G 内网槽位（抢不到自动走 2G 公网），避免首波续传分片空等后台周期
		_, _ = m.ApplyUploadRouteForUpload(ctx)
	}

	for _, localPath := range resumeSt.ActiveFolders {
		localPath = strings.TrimSpace(localPath)
		if localPath == "" {
			continue
		}
		opCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
		_, _ = m.daemonCli.StartFolder(opCtx, localPath)
		cancel()
	}
	if resumeSt.ResumeUpload {
		opCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		_, _ = m.daemonCli.FileDirectionAction(opCtx, "startAllTask", "up")
		cancel()
	}
	if resumeSt.ResumeDownload {
		opCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		_, _ = m.daemonCli.FileDirectionAction(opCtx, "startAllTask", "down")
		cancel()
	}
	if resumeSt.ResumeSessionUp {
		opCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		_, _ = m.daemonCli.StartAllSessionTasks(opCtx, 0)
		cancel()
	}
	if resumeSt.ResumeSessionDown {
		opCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		_, _ = m.daemonCli.StartAllSessionTasks(opCtx, 1)
		cancel()
	}
	_ = m.store.ClearNetdiskResumeState()
}

// SafeExitWithOptions 优雅停止网盘 SDK：检查本地编辑锁 → 暂停同步与队列 → 落盘续传点 → 注销会话 → 优雅停进程 → WAL 截断
func (m *Manager) SafeExitWithOptions(ctx context.Context, opts SafeExitOptions) SafeExitSummary {
	m.exitMu.Lock()
	if m.safeExited {
		m.exitMu.Unlock()
		return SafeExitSummary{
			DaemonStopped:   true,
			GracefulStop:    true,
			WALCheckpointed: true,
			Steps:           []SafeExitStep{{Name: "状态检查", OK: true, Detail: "网盘 SDK 已完成安全退出"}},
			Message:         "网盘 SDK 已完成安全退出",
		}
	}
	m.exitMu.Unlock()

	summary := SafeExitSummary{
		PausedFolders: []string{},
		Steps:         make([]SafeExitStep, 0, 7),
	}
	addStep := func(name string, ok bool, detail string) {
		summary.Steps = append(summary.Steps, SafeExitStep{Name: name, OK: ok, Detail: detail})
	}

	pingCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	reachable, initialized, _, _ := m.daemonCli.Ping(pingCtx)
	cancel()

	if !reachable {
		addStep("SDK 状态检查", true, "file-sync 守护进程当前未运行")
		summary.DaemonStopped = true
		summary.GracefulStop = true
	} else if initialized {
		editCtx, eCancel := context.WithTimeout(ctx, 3*time.Second)
		editRes, eErr := m.daemonCli.EditLocalLogout(editCtx, opts.DiscardLocalEdit)
		eCancel()
		if eErr == nil && editRes != nil {
			if !editRes.Ready && len(editRes.Outstanding) > 0 && !opts.DiscardLocalEdit {
				summary.Blocked = true
				summary.OutstandingEdit = editRes.Outstanding
				addStep("SDK 本地编辑检查", false, fmt.Sprintf("存在 %d 个未关闭的本地编辑文件，已暂停退出", len(editRes.Outstanding)))
				summary.Message = fmt.Sprintf("检测到 %d 个未关闭的本地编辑文件，请先关闭或勾选强制退出", len(editRes.Outstanding))
				return summary
			}
			addStep("SDK 本地编辑检查", true, "无阻塞的本地编辑锁")
		}

		listCtx, lCancel := context.WithTimeout(ctx, 4*time.Second)
		folders, fErr := m.daemonCli.ListFolders(listCtx, []int{0, 1, 2})
		lCancel()
		if fErr == nil {
			for _, f := range folders {
				isActive := f.StoppedBy == "" && (f.IsTransferring || f.FolderStatus == "scanning" || f.FolderStatus == "transferring" || f.FolderStatus == "listening")
				if !isActive {
					continue
				}
				stopCtx, sCancel := context.WithTimeout(ctx, 4*time.Second)
				resp, sErr := m.daemonCli.StopFolder(stopCtx, f.LocalRootPath)
				sCancel()
				if sErr == nil && resp != nil && resp.Code == 0 {
					summary.PausedFolders = append(summary.PausedFolders, f.LocalRootPath)
				}
			}
			addStep("暂停同步/备份目录", true, fmt.Sprintf("已暂停 %d 个活跃目录并记录续传点", len(summary.PausedFolders)))
		} else {
			addStep("暂停同步/备份目录", false, "获取目录列表失败: "+fErr.Error())
		}

		qCtx, qCancel := context.WithTimeout(ctx, 4*time.Second)
		if up, err := m.daemonCli.ListFiles(qCtx, "up", "running", 0, 5); err == nil && up != nil && (up.TransferDetail.RemainFiles > 0 || len(up.TaskList) > 0) {
			summary.PausedUpload = true
			_, _ = m.daemonCli.FileDirectionAction(qCtx, "stopAllTask", "up")
		}
		if down, err := m.daemonCli.ListFiles(qCtx, "down", "running", 0, 5); err == nil && down != nil && (down.TransferDetail.RemainFiles > 0 || len(down.TaskList) > 0) {
			summary.PausedDownload = true
			_, _ = m.daemonCli.FileDirectionAction(qCtx, "stopAllTask", "down")
		}
		if upSess, err := m.daemonCli.ListRunningSessions(qCtx, 0); err == nil && upSess > 0 {
			summary.PausedSessionUp = true
			_, _ = m.daemonCli.StopAllSessionTasks(qCtx, 0)
		}
		if dnSess, err := m.daemonCli.ListRunningSessions(qCtx, 1); err == nil && dnSess > 0 {
			summary.PausedSessionDn = true
			_, _ = m.daemonCli.StopAllSessionTasks(qCtx, 1)
		}
		qCancel()
		addStep("暂停 SDK 传输队列", true, fmt.Sprintf("单文件(up=%v, down=%v) · 批次会话(up=%v, down=%v)",
			summary.PausedUpload, summary.PausedDownload, summary.PausedSessionUp, summary.PausedSessionDn))

		_ = m.store.SaveNetdiskResumeState(statsdb.NetdiskResumeState{
			SavedAt:           time.Now().Unix(),
			ActiveFolders:     summary.PausedFolders,
			ResumeUpload:      summary.PausedUpload,
			ResumeDownload:    summary.PausedDownload,
			ResumeSessionUp:   summary.PausedSessionUp,
			ResumeSessionDown: summary.PausedSessionDn,
			CleanExit:         true,
		})

		if len(summary.PausedFolders) > 0 || summary.PausedUpload || summary.PausedDownload || summary.PausedSessionUp || summary.PausedSessionDn {
			drainDeadline := time.Now().Add(3 * time.Second)
			for time.Now().Before(drainDeadline) {
				select {
				case <-ctx.Done():
					drainDeadline = time.Now()
				case <-time.After(400 * time.Millisecond):
				}
				chkCtx, cCancel := context.WithTimeout(ctx, 1500*time.Millisecond)
				curFolders, err := m.daemonCli.ListFolders(chkCtx, []int{0, 1, 2})
				cCancel()
				if err != nil {
					break
				}
				anyBusy := false
				for _, f := range curFolders {
					if f.IsTransferring {
						anyBusy = true
						break
					}
				}
				if !anyBusy {
					break
				}
			}
			addStep("等待分片断点落盘", true, "活跃传输已平滑排空")
		}

		if opts.LogoutSDK {
			logoutCtx, loCancel := context.WithTimeout(ctx, 5*time.Second)
			loResp, loErr := m.daemonCli.Logout(logoutCtx)
			loCancel()
			if loErr == nil && loResp != nil && loResp.Code == 0 {
				summary.SDKLoggedOut = true
				addStep("SDK 会话安全注销", true, "SDK 同步/传输模块已刷盘并注销会话")
			} else {
				errDetail := "注销请求异常"
				if loErr != nil {
					errDetail = loErr.Error()
				} else if loResp != nil {
					errDetail = fmt.Sprintf("code %d: %s", loResp.Code, loResp.Message)
				}
				addStep("SDK 会话安全注销", false, errDetail)
			}
		}
	} else {
		addStep("SDK 状态检查", true, "SDK 在线但未登录，直接停止进程")
	}

	m.cloudCli.Reset()
	m.releaseIntranetLeaseOnExit(ctx)

	if reachable || m.daemonMgr.Status().Running {
		// 使用独立超时上下文执行守护进程停止，避免前面注销步骤耗尽外层 ctx 导致守护进程未退出
		stopCtx, sCancel := context.WithTimeout(context.Background(), 8*time.Second)
		stopRes := m.daemonMgr.StopGraceful(stopCtx, m.daemonCli)
		sCancel()
		summary.DaemonStopped = stopRes.Stopped
		summary.GracefulStop = stopRes.Graceful
		modeDesc := "托管进程"
		if !stopRes.WasManaged {
			modeDesc = "外部进程"
		}
		if stopRes.Stopped && stopRes.Graceful {
			addStep("守护进程优雅退出", true, fmt.Sprintf("%s已安全退出 (%dms)", modeDesc, stopRes.ElapsedMs))
		} else if stopRes.Stopped && stopRes.ForcedKill {
			addStep("守护进程优雅退出", true, fmt.Sprintf("%s超时后已强制结束 (%dms)", modeDesc, stopRes.ElapsedMs))
		} else {
			addStep("守护进程优雅退出", false, fmt.Sprintf("已发送 /api/stop，但 %s 尚未完全退出", modeDesc))
		}
	}

	if err := m.store.CheckpointWAL(); err == nil {
		summary.WALCheckpointed = true
		addStep("SQLite WAL 归档截断", true, "网盘配置、续传点与历史记录已安全落盘")
	} else {
		addStep("SQLite WAL 归档截断", false, err.Error())
	}

	m.exitMu.Lock()
	m.safeExited = true
	m.exitMu.Unlock()

	summary.Message = fmt.Sprintf("网盘 SDK 安全退出完成（暂停 %d 个目录，下次启动自动登录续传）", len(summary.PausedFolders))
	m.hub.TriggerRefresh()
	return summary
}

// StartDaemon 启动受托管的 file-sync 守护进程并在启用自动登录时触发自动续传
func (m *Manager) StartDaemon() (ProcessStatus, error) {
	m.exitMu.Lock()
	m.safeExited = false
	m.exitMu.Unlock()

	cfg := m.store.GetNetdiskConfig()
	m.daemonMgr.SetIOOptions(IOOptions{
		LowDiskWrite:   cfg.LowDiskWrite,
		UploadOnlyMode: cfg.UploadOnlyMode,
		TotalWorkers:   cfg.SDKTotalWorkers,
		SQLiteCacheKB:  cfg.SDKSQLiteCacheKB,
	})
	m.hub.SetUploadOnly(cfg.UploadOnlyMode)
	if err := m.daemonMgr.Start(cfg.DaemonPort, cfg.AuthToken); err != nil {
		return m.daemonMgr.Status(), err
	}
	m.daemonCli.SetTarget(cfg.DaemonHost, cfg.DaemonPort, cfg.AuthToken)
	m.hub.RestartWS(m.ctx)
	m.hub.TriggerRefresh()
	if cfg.AutoLogin {
		go m.AutoLoginAndResume(m.ctx)
	}
	return m.daemonMgr.Status(), nil
}

// RestartDaemon 优雅停止后重新拉起守护进程
func (m *Manager) RestartDaemon() (ProcessStatus, error) {
	_ = m.daemonMgr.Stop(m.daemonCli)
	return m.StartDaemon()
}

// StopDaemon 停止守护进程
func (m *Manager) StopDaemon() ProcessStatus {
	_ = m.daemonMgr.Stop(m.daemonCli)
	m.hub.TriggerRefresh()
	return m.daemonMgr.Status()
}

// ListCloudDir 浏览网盘云端目录
func (m *Manager) ListCloudDir(ctx context.Context, space string, parentID int64, currentPath string, includeFiles bool, keyword string) (*ListDirResult, error) {
	creds, err := m.BuildCloudCredentials()
	if err != nil {
		return nil, err
	}
	return m.cloudCli.ListSpaceDir(ctx, creds, space, parentID, currentPath, includeFiles, keyword)
}

// MkdirCloud 在云端指定父目录下创建新文件夹
func (m *Manager) MkdirCloud(ctx context.Context, parentID int64, currentPath, name string) (*CloudEntry, error) {
	creds, err := m.BuildCloudCredentials()
	if err != nil {
		return nil, err
	}
	return m.cloudCli.Mkdir(ctx, creds, parentID, currentPath, name)
}

// ResolveCloudPath 解析云端路径
func (m *Manager) ResolveCloudPath(ctx context.Context, space, rawPath string) (*ResolvePathResult, error) {
	creds, err := m.BuildCloudCredentials()
	if err != nil {
		return nil, err
	}
	return m.cloudCli.ResolvePath(ctx, creds, space, rawPath)
}

// CheckOverlaps 批量检测本地目录与已有同步规则是否存在父子重叠
func (m *Manager) CheckOverlaps(ctx context.Context, paths []string) []OverlapCheckItem {
	results := make([]OverlapCheckItem, 0, len(paths))
	for _, p := range paths {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		resp, err := m.daemonCli.CheckOverlap(ctx, p)
		if err != nil {
			results = append(results, OverlapCheckItem{Path: p, Message: err.Error()})
			continue
		}
		results = append(results, OverlapCheckItem{
			Path:    p,
			Overlap: resp.Code != 0,
			Message: resp.Message,
		})
	}
	return results
}

// FormatCloudRecordPath 格式化落库展示的云端目的路径（附带空间前缀与 FileId）
func FormatCloudRecordPath(space, remotePath string, remoteID int64) string {
	p := strings.TrimSpace(remotePath)
	prefix := ""
	switch strings.ToLower(strings.TrimSpace(space)) {
	case "org", "department":
		prefix = "[部门空间] "
	case "group":
		prefix = "[群组空间] "
	case "shared", "share":
		prefix = "[共享空间] "
	}
	if p == "" {
		if remoteID > 0 {
			return fmt.Sprintf("%s云端目录 #%d", prefix, remoteID)
		}
		return strings.TrimSpace(prefix)
	}
	if prefix != "" && !strings.HasPrefix(p, "[") {
		p = prefix + p
	}
	if remoteID > 0 {
		return fmt.Sprintf("%s (#%d)", p, remoteID)
	}
	return p
}

// BatchCreateFolders 批量创建并可选启动同步/单向备份任务（自动为部门/ID 目录预建子目录并绑定精确 FileId）
func (m *Manager) BatchCreateFolders(ctx context.Context, items []BatchFolderItem) ([]BatchFolderResult, int) {
	results := make([]BatchFolderResult, 0, len(items))
	succeeded := 0

	for i, item := range items {
		localPath := strings.TrimSpace(item.LocalRootPath)
		remotePath := strings.TrimSpace(item.RemoteRootPath)
		remoteID := item.RemoteRootPathID
		if remoteID == 0 {
			remoteID = -1
		}

		res := BatchFolderResult{
			Index:          i,
			LocalRootPath:  localPath,
			RemoteRootPath: remotePath,
			RemoteID:       remoteID,
		}

		taskType := "sync_up"
		if item.SyncMode == 0 {
			taskType = "sync_both"
		} else if item.SyncMode == 2 {
			taskType = "sync_down"
		}

		if localPath == "" {
			res.Message = "本地路径不能为空"
			results = append(results, res)
			continue
		}
		if remotePath == "" && remoteID <= 0 && item.RemoteParentID <= 0 {
			res.Message = "云端路径和云端目录 ID 不能同时为空"
			results = append(results, res)
			continue
		}

		if remoteID <= 0 && item.RemoteParentID > 0 {
			sub := strings.TrimSpace(item.RemoteSubdir)
			if sub == "" {
				remoteID = item.RemoteParentID
				if remotePath == "" {
					remotePath = strings.TrimSpace(item.RemoteParentPath)
				}
			} else {
				creds, credErr := m.BuildCloudCredentials()
				if credErr != nil {
					res.Message = "准备云端目标子目录失败: " + credErr.Error()
					results = append(results, res)
					continue
				}
				ensured, ensureErr := m.cloudCli.EnsureSubdir(ctx, creds, item.RemoteSpace, item.RemoteParentID, item.RemoteParentPath, sub)
				if ensureErr != nil {
					res.Message = "创建/定位云端目标子目录失败: " + ensureErr.Error()
					results = append(results, res)
					continue
				}
				remoteID = ensured.ID
				remotePath = ensured.Path
			}
			res.RemoteID = remoteID
			res.RemoteRootPath = remotePath
		}

		cleanedLocal := filepath.Clean(localPath)
		input := CreateFolderInput{
			SyncMode:         item.SyncMode,
			LocalRootPath:    cleanedLocal,
			RemoteRootPath:   remotePath,
			RemoteRootPathID: remoteID,
			ExcludePaths:     item.ExcludePaths,
			Scheduler:        item.Scheduler,
			AutoBackup:       item.AutoBackup,
			AutoCreatePath:   item.AutoCreatePath,
			FilterByNames:    item.FilterByNames,
			FilterBySize:     item.FilterBySize,
		}

		var resp *BaseResponse
		var err error
		if item.AutoStart {
			resp, err = m.daemonCli.CreateAndStartFolder(ctx, input)
		} else {
			resp, err = m.daemonCli.CreateFolder(ctx, input)
		}

		recStatus := "failed"
		if err != nil {
			res.Message = err.Error()
		} else {
			res.Response = resp
			if resp.Code == 0 {
				res.OK = true
				recStatus = "created"
				res.Message = "已创建"
				if item.AutoStart {
					recStatus = "scanning"
					res.Message = "已创建并启动"
				}
				succeeded++
			} else {
				res.Message = fmt.Sprintf("错误码 %d: %s", resp.Code, resp.Message)
			}
		}

		srcPath, dstPath := cleanedLocal, FormatCloudRecordPath(item.RemoteSpace, remotePath, remoteID)
		if taskType == "sync_down" {
			srcPath, dstPath = dstPath, cleanedLocal
		}
		_, _ = m.store.InsertNetdiskTaskRecord(statsdb.NetdiskTaskRecord{
			TaskType:     taskType,
			SourcePath:   srcPath,
			DestPath:     dstPath,
			RemoteFileID: remoteID,
			Status:       recStatus,
			Message:      res.Message,
		})
		results = append(results, res)
	}

	m.hub.TriggerRefresh()
	return results, succeeded
}

// BatchUpload 提交单次批量文件/文件夹上传任务并写入历史记录
func (m *Manager) BatchUpload(ctx context.Context, req BatchUploadRequest) ([]BatchUploadResult, int, error) {
	if len(req.LocalPaths) == 0 || len(req.DestList) == 0 {
		return nil, 0, fmt.Errorf("请至少选择一个本地源路径和一个云端目的目录 ID")
	}

	srcs := make([]TransferFileSource, 0, len(req.LocalPaths))
	cleanPaths := make([]string, 0, len(req.LocalPaths))
	for _, p := range req.LocalPaths {
		p = strings.TrimSpace(p)
		if p != "" {
			cp := filepath.Clean(p)
			cleanPaths = append(cleanPaths, cp)
			srcs = append(srcs, TransferFileSource{Path: cp})
		}
	}
	if len(srcs) == 0 {
		return nil, 0, fmt.Errorf("有效的本地源路径为空")
	}

	var enc TransferEncrypt
	if strings.TrimSpace(req.EncryptPassword) != "" {
		enc.Scheme = "ETF"
		enc.Password = req.EncryptPassword
	}

	results := make([]BatchUploadResult, 0, len(req.DestList))
	succeeded := 0

	for _, d := range req.DestList {
		if d.RemoteFileID <= 0 {
			results = append(results, BatchUploadResult{
				RemoteFileID: d.RemoteFileID,
				Message:      "单次上传需要有效的云端目录 ID（>0）",
			})
			continue
		}
		resp, err := m.daemonCli.UploadFiles(ctx, FileTransferRequest{
			Src: srcs,
			Dest: TransferFileDest{
				RemoteFileID:  d.RemoteFileID,
				IsLibraryFile: d.IsLibrary,
			},
			Encrypt: enc,
		})
		ok := err == nil && resp != nil && resp.Code == 0
		msg := ""
		if err != nil {
			msg = err.Error()
		} else if resp != nil {
			msg = resp.Message
		}
		if ok {
			succeeded++
		}
		recStatus := "failed"
		if ok {
			recStatus = "transferring"
		}
		destLabel := FormatCloudRecordPath(d.RemoteSpace, d.RemotePath, d.RemoteFileID)
		for _, cp := range cleanPaths {
			_, _ = m.store.InsertNetdiskTaskRecord(statsdb.NetdiskTaskRecord{
				TaskType:     "upload",
				SourcePath:   cp,
				DestPath:     destLabel,
				RemoteFileID: d.RemoteFileID,
				Status:       recStatus,
				Message:      msg,
			})
		}
		results = append(results, BatchUploadResult{
			RemoteFileID: d.RemoteFileID,
			OK:           ok,
			Message:      msg,
			Response:     resp,
		})
	}

	m.hub.TriggerRefresh()
	return results, succeeded, nil
}

// TransferAction 执行受白名单校验的单次传输队列控制指令
func (m *Manager) TransferAction(ctx context.Context, action string, rawPayload json.RawMessage) (*BaseResponse, error) {
	switch action {
	case "startTask", "stopTask", "cancelTask", "startAllTask", "stopAllTask", "cancelAllTask", "clear", "resolveConflict":
	default:
		return nil, fmt.Errorf("不支持的传输控制操作: %s", action)
	}
	resp, err := m.daemonCli.FileAction(ctx, action, rawPayload)
	if err != nil {
		return nil, err
	}
	m.hub.TriggerRefresh()
	return resp, nil
}

// UpdateAutoUploadSettings 更新「OSS 完成后自动上传网盘」相关开关与默认云端目标目录
func (m *Manager) UpdateAutoUploadSettings(req AutoUploadSettingsUpdate) (statsdb.NetdiskConfig, error) {
	cfg, err := m.store.UpdateNetdiskConfig(func(c *statsdb.NetdiskConfig) {
		if req.AutoUploadAfterOSS != nil {
			c.AutoUploadAfterOSS = *req.AutoUploadAfterOSS
		}
		if req.AutoUploadAllowFailures != nil {
			c.AutoUploadAllowFailures = *req.AutoUploadAllowFailures
		}
		if req.AutoSwitchToNetdisk != nil {
			c.AutoSwitchToNetdisk = *req.AutoSwitchToNetdisk
		}
		if req.AutoStartAndLoginOnOSS != nil {
			c.AutoStartAndLoginOnOSS = *req.AutoStartAndLoginOnOSS
		}
		if req.HashDedupEnabled != nil {
			c.HashDedupEnabled = *req.HashDedupEnabled
		}
		if req.AutoDestSpace != nil {
			c.AutoDestSpace = normalizeSpace(*req.AutoDestSpace)
		}
		if req.AutoDestPath != nil {
			trimmed := strings.TrimSpace(*req.AutoDestPath)
			if trimmed == "" {
				c.AutoDestPath = ""
			} else {
				c.AutoDestPath = CleanCloudPath(trimmed)
			}
		}
		if req.AutoDestFileID != nil {
			if *req.AutoDestFileID <= 0 {
				c.AutoDestFileID = -1
			} else {
				c.AutoDestFileID = *req.AutoDestFileID
			}
		}
	})
	if err == nil {
		m.hub.TriggerRefresh()
	}
	return cfg, err
}

// ensureDaemonReadyForHandoff 在自动接力前确保守护进程在线且网盘账号已登录；若未开启自动拉起/登录则仅返回引导提示
func (m *Manager) ensureDaemonReadyForHandoff(ctx context.Context, cfg statsdb.NetdiskConfig) (ready bool, autoLoggedIn bool, reason string) {
	pingCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	reachable, initialized, _, _ := m.daemonCli.Ping(pingCtx)
	cancel()

	if !reachable {
		if !cfg.AutoStartAndLoginOnOSS {
			return false, false, "网盘守护进程未运行（未开启自动拉起），请打开「网盘设置」启动守护进程后重试"
		}
		if _, err := m.StartDaemon(); err != nil {
			return false, false, "自动启动网盘守护进程失败：" + err.Error()
		}
		for i := 0; i < 14; i++ {
			select {
			case <-ctx.Done():
				return false, false, "等待网盘守护进程启动已取消"
			case <-time.After(300 * time.Millisecond):
			}
			pCtx, pCancel := context.WithTimeout(ctx, 1200*time.Millisecond)
			r, initFlag, _, _ := m.daemonCli.Ping(pCtx)
			pCancel()
			if r {
				reachable = true
				initialized = initFlag
				break
			}
		}
		if !reachable {
			return false, false, "已尝试启动网盘守护进程，但端口尚未就绪，请检查「网盘设置」中的守护进程日志"
		}
	}

	if !initialized {
		if !cfg.AutoStartAndLoginOnOSS {
			return false, false, "网盘账号尚未登录（未开启自动登录），请前往「网盘设置」完成登录"
		}
		acc, err := m.store.GetActiveNetdiskAccountWithSecrets()
		if err != nil {
			return false, false, "读取已保存网盘账号失败：" + err.Error()
		}
		if acc == nil {
			return false, false, "尚未保存任何网盘账号，请先在「网盘设置」中登录并保存账号"
		}
		if (acc.AuthMode == "pwd" && acc.Password == "") || (acc.AuthMode == "aksk" && acc.SecretKey == "") {
			return false, false, fmt.Sprintf("网盘账号「%s」未保存加密凭据，请前往「网盘设置」重新登录", acc.Name)
		}

		upConc := max(cfg.UploadConcLimit, 1)
		downConc := 2
		if cfg.UploadOnlyMode {
			downConc = 1
		}
		initCtx, iCancel := context.WithTimeout(ctx, 20*time.Second)
		resp, initErr := m.initDaemonPreferHosts(initCtx, InitInput{
			Endpoint:    acc.Endpoint,
			ClientUUID:  acc.ClientUUID,
			Username:    acc.Username,
			Password:    acc.Password,
			TenantCode:  acc.TenantCode,
			TenantID:    acc.TenantID,
			AccountType: acc.AccountType,
			CountryCode: acc.CountryCode,
			AccessKey:   acc.AccessKey,
			SecretKey:   acc.SecretKey,
			Lang:        "zh-CN",
			AppVersion:  "8.3.0",
			ProjectName: "netdisk-file-sync",
			TransferConcurrentLimit: TransferConcurrentLimit{
				UploadConcurrentLimit:   upConc,
				DownloadConcurrentLimit: downConc,
			},
			NetworkProxy: m.daemonNetworkProxy(acc.ProxyHTTP, acc.ProxyHTTPS, acc.NoProxy, "", ""),
		})
		iCancel()
		if initErr != nil {
			return false, false, "自动登录网盘失败：" + initErr.Error()
		}
		if resp == nil || resp.Code != 0 {
			msg := "未知错误"
			if resp != nil {
				msg = fmt.Sprintf("错误码 %d: %s", resp.Code, resp.Message)
			}
			return false, false, "自动登录网盘被拒绝：" + msg
		}
		m.cloudCli.Reset()
		_, _ = m.ApplyUploadRouteToDaemon(ctx)
		if cfg.UploadSpeedLimitMB > 0 {
			limCtx, lCancel := context.WithTimeout(ctx, 4*time.Second)
			_, _ = m.daemonCli.SetSpeedLimit(limCtx, SpeedLimit{
				UploadLimit: uint64(cfg.UploadSpeedLimitMB * 1024 * 1024),
			})
			lCancel()
		}
		autoLoggedIn = true
	}

	return true, autoLoggedIn, ""
}

// TriggerAfterOSSBatch 在一整批 OSS 上传队列全部结束后触发网盘单向备份接力：
// 结合「数据上传」自动分配队列，通过 SHA-256 / MD5 哈希计算识别重复上传后，自动开始上传至网盘设置的路径。
func (m *Manager) TriggerAfterOSSBatch(ctx context.Context, input OSSBatchCompletedInput) OSSAutoHandoffResult {
	m.assignedMu.RLock()
	hasAssigned := len(m.assigned) > 0
	m.assignedMu.RUnlock()
	if hasAssigned {
		return m.StartAutoUploadAssigned(ctx, input.FailedEpisodes, false)
	}
	return m.triggerTaskDirsFallback(ctx, input)
}

func (m *Manager) triggerTaskDirsFallback(ctx context.Context, input OSSBatchCompletedInput) OSSAutoHandoffResult {
	cfg := m.store.GetNetdiskConfig()
	res := OSSAutoHandoffResult{
		TriggeredAt:    time.Now().UnixMilli(),
		AutoSwitch:     cfg.AutoSwitchToNetdisk,
		TargetView:     "progress",
		CompletedCount: input.CompletedEpisodes,
		FailedCount:    input.FailedEpisodes,
		DestLabel:      FormatCloudRecordPath(cfg.AutoDestSpace, cfg.AutoDestPath, cfg.AutoDestFileID),
	}

	if !cfg.AutoUploadAfterOSS {
		res.Status = "skipped_disabled"
		return res
	}
	if !cfg.AutoUploadAllowFailures && input.FailedEpisodes > 0 {
		res.Status = "skipped_failures"
		res.Message = fmt.Sprintf("本批 OSS 上传有 %d 条失败项，按当前策略已跳过自动上传网盘（可在「网盘设置」中开启允许部分失败时接力）", input.FailedEpisodes)
		return res
	}
	if len(input.TaskDirs) == 0 {
		res.Status = "skipped_empty"
		res.Message = "本批未检测到可接力上传的任务目录"
		return res
	}
	if strings.TrimSpace(cfg.AutoDestPath) == "" && cfg.AutoDestFileID <= 0 {
		res.Status = "need_config"
		res.NeedOpenSettings = true
		res.Message = "OSS 本批上传已完成，但尚未在「网盘设置 → 线路与传输」中选定默认云端目标目录，未能自动上传网盘"
		return res
	}

	ready, autoLoggedIn, reason := m.ensureDaemonReadyForHandoff(ctx, cfg)
	res.AutoLoggedIn = autoLoggedIn
	if !ready {
		res.Status = "need_login"
		res.NeedOpenSettings = true
		res.Message = "OSS 本批上传已完成，但无法自动上传网盘：" + reason
		return res
	}

	existingByLocal := make(map[string]FolderInfo)
	if list, err := m.daemonCli.ListFolders(ctx, []int{1}); err == nil {
		for _, f := range list {
			existingByLocal[normalizePathKey(f.LocalRootPath)] = f
		}
	}

	var failDetails []string
	var startedNames []string
	for _, td := range input.TaskDirs {
		cleanLocal := filepath.Clean(strings.TrimSpace(td.TaskDirPath))
		if cleanLocal == "" || cleanLocal == "." {
			continue
		}
		dirName := strings.TrimSpace(td.TaskDirName)
		if dirName == "" {
			dirName = filepath.Base(cleanLocal)
		}

		aligned := buildAlignedTaskExcludePaths(cleanLocal, taskExcludeBuildRequest{
			UseAllowList: false,
			BaseExcludes: td.ExcludeSubdirs,
		})

		if ex, exists := existingByLocal[normalizePathKey(cleanLocal)]; exists {
			toDel, toAdd := diffExcludePaths(ex.ExcludePaths, aligned.ExcludePaths)
			if len(toDel) > 0 {
				_, _ = m.daemonCli.DelExcludePaths(ctx, ex.LocalRootPath, toDel)
			}
			if len(toAdd) > 0 {
				_, _ = m.daemonCli.AddExcludePaths(ctx, ex.LocalRootPath, toAdd)
			}
			if ex.FolderID > 0 {
				sched := ex.Scheduler
				if strings.TrimSpace(sched) == "" {
					sched = cfg.DefaultScheduler
				}
				_, _ = m.daemonCli.UpdateFolderSetting(ctx, ex.FolderID, SyncSetting{
					Scheduler:     sched,
					AutoBackup:    ex.AutoBackup,
					FirstRun:      ex.FirstRun,
					FilterByNames: aligned.FilterByNames,
				})
			}
			startResp, startErr := m.daemonCli.StartFolder(ctx, ex.LocalRootPath)
			if startErr != nil || startResp == nil || startResp.Code != 0 {
				res.FailedDirs++
				msg := "启动补传失败"
				if startErr != nil {
					msg = startErr.Error()
				} else if startResp != nil {
					msg = fmt.Sprintf("错误码 %d: %s", startResp.Code, startResp.Message)
				}
				failDetails = append(failDetails, fmt.Sprintf("%s(%s)", dirName, msg))
				continue
			}
			res.StartedDirs++
			res.ReusedDirs++
			startedNames = append(startedNames, dirName)
			m.store.MarkNetdiskFolderRecordStatus(ex.LocalRootPath, "scanning", "OSS 批次完成自动触发补传")
			continue
		}

		item := BatchFolderItem{
			SyncMode:       1,
			LocalRootPath:  cleanLocal,
			RemoteSpace:    cfg.AutoDestSpace,
			ExcludePaths:   aligned.ExcludePaths,
			FilterByNames:  aligned.FilterByNames,
			Scheduler:      cfg.DefaultScheduler,
			AutoBackup:     true,
			AutoCreatePath: true,
			AutoStart:      true,
		}
		if cfg.AutoDestFileID > 0 {
			item.RemoteParentID = cfg.AutoDestFileID
			item.RemoteParentPath = cfg.AutoDestPath
			item.RemoteSubdir = dirName
			item.RemoteRootPathID = -1
		} else {
			item.RemoteRootPath = joinCloudPath(cfg.AutoDestPath, dirName)
			item.RemoteRootPathID = -1
		}

		batchRes, okCnt := m.BatchCreateFolders(ctx, []BatchFolderItem{item})
		if okCnt > 0 {
			res.StartedDirs++
			startedNames = append(startedNames, dirName)
		} else {
			res.FailedDirs++
			msg := "创建目录备份失败"
			if len(batchRes) > 0 && batchRes[0].Message != "" {
				msg = batchRes[0].Message
			}
			failDetails = append(failDetails, fmt.Sprintf("%s(%s)", dirName, msg))
		}
	}

	res.TaskDirNames = startedNames
	m.hub.TriggerRefresh()

	if res.StartedDirs == 0 {
		res.Status = "error"
		res.NeedOpenSettings = true
		res.Message = fmt.Sprintf("OSS 本批上传已完成，但自动提交网盘失败：%s", strings.Join(failDetails, "；"))
		return res
	}

	res.Status = "started"
	prefix := "OSS 本批上传已完成，已自动开始网盘单向备份"
	if autoLoggedIn {
		prefix = "OSS 本批上传已完成，已自动登录网盘并开始单向备份"
	}
	if res.FailedDirs > 0 {
		res.Message = fmt.Sprintf("%s：%d 个任务目录（%d 个失败：%s）→ %s",
			prefix, res.StartedDirs, res.FailedDirs, strings.Join(failDetails, "；"), res.DestLabel)
	} else {
		res.Message = fmt.Sprintf("%s：%d 个任务目录（%d 条已完成数据）→ %s",
			prefix, res.StartedDirs, input.CompletedEpisodes, res.DestLabel)
	}
	return res
}

func diffExcludePaths(current, desired []string) (toDel, toAdd []string) {
	curMap := make(map[string]string, len(current)) // normalized posix -> original string
	for _, p := range current {
		raw := strings.TrimSpace(p)
		norm := normalizeExcludeRelPath(raw)
		if norm != "" {
			curMap[norm] = raw
		}
	}
	desMap := make(map[string]string, len(desired))
	for _, p := range desired {
		norm := normalizeExcludeRelPath(p)
		if norm != "" {
			desMap[norm] = norm
		}
	}
	for norm, raw := range curMap {
		if _, ok := desMap[norm]; !ok {
			toDel = append(toDel, raw)
		}
	}
	for norm, val := range desMap {
		if _, ok := curMap[norm]; !ok {
			toAdd = append(toAdd, val)
		}
	}
	sort.Strings(toDel)
	sort.Strings(toAdd)
	return toDel, toAdd
}
