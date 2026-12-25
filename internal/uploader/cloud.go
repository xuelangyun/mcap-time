package uploader

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"mcap-time/internal/statsdb"
)

var reSemver3 = regexp.MustCompile(`^(\d+)\.(\d+)\.(\d+)$`)

// compareSemver 比较三段式语义版本号（返回 -1/0/1）
func compareSemver(left, right string) (int, error) {
	m1 := reSemver3.FindStringSubmatch(strings.TrimSpace(left))
	m2 := reSemver3.FindStringSubmatch(strings.TrimSpace(right))
	if m1 == nil || m2 == nil {
		return 0, fmt.Errorf("云端版本号格式无效")
	}
	for i := 1; i <= 3; i++ {
		a, _ := strconv.Atoi(m1[i])
		b, _ := strconv.Atoi(m2[i])
		if a < b {
			return -1, nil
		}
		if a > b {
			return 1, nil
		}
	}
	return 0, nil
}

func clientPlatformHeader() string {
	switch runtime.GOOS {
	case "windows":
		return "win32"
	default:
		return runtime.GOOS
	}
}

func clientArchHeader() string {
	switch runtime.GOARCH {
	case "amd64":
		return "x64"
	default:
		return runtime.GOARCH
	}
}

// CloudLocalState 描述本地落盘的账号质检与上传队列状态（对齐 cloud-state.json）
type CloudLocalState struct {
	OwnerID            string                          `json:"ownerId,omitempty"`
	ReviewCount        int                             `json:"reviewCount"`
	Uploads            map[string]UploadTaskState      `json:"uploads"`
	PendingReviews     []ReviewSubmission              `json:"pendingReviews"`
	Reviews            map[string]CloudReviewRecord    `json:"reviews,omitempty"`
	ReviewSyncFailures map[string]PendingReviewFailure `json:"reviewSyncFailures,omitempty"`
}

type storedDeviceFile struct {
	Credential string `json:"credential"`
}

type progressThrottleEntry struct {
	status string
	at     time.Time
}

// CloudClientOptions 描述 CloudClient 初始化参数
type CloudClientOptions struct {
	Store             *statsdb.Store              // SQLite 持久化存储（写入 upload_accounts / upload_tasks / upload_reviews）
	StateDir          string                      // 可选旧版状态目录（用于一次性迁移历史 device.json/cloud-state.json）
	APIURL            string                      // 云端服务根地址
	AppVersion        string                      // 客户端版本号（默认 1.2.24）
	AutoFollowVersion bool                        // 是否在策略要求更高版本时自动跟随云端版本号
	HTTPClient        *http.Client                // 可选自定义 HTTP 客户端（供测试注入）
	OnChange           func()                             // 云端/租约/登录等结构状态发生变化时触发通知
	OnTaskChange       func(id string)                    // 单条上传任务持久状态跃迁时触发增量通知（为空则回退 OnChange）
	OnReviewSyncChange func(sourceID string, err string)  // 质检记录云端同步成功（err=""）或 400/409/422 失败时通知
	OnVersionFollow    func(oldVer, newVer string)        // 自动跟随云端版本后回调（用于持久化与记录日志）
}

// CloudClient 封装 MCAP Inspector 云端认证、租约刷新、质检同步与上传授权接口
type CloudClient struct {
	mu                sync.Mutex
	store             *statsdb.Store
	stateDir          string
	apiURL            string
	appVersion        string
	autoFollowVersion bool
	httpClient        *http.Client
	onChange           func()
	onTaskChange       func(id string)
	onReviewSyncChange func(sourceID string, err string)
	onVersionFollow    func(oldVer, newVer string)
	tasksVersion      uint64
	device            *DeviceCredential
	local             CloudLocalState
	policy            *CloudPolicy
	statistics        *CloudStatistics
	tasks             []CloudTask
	items             []CloudItem
	metaDefaults      json.RawMessage
	online            bool
	locked            bool
	hardLocked        bool
	leaseGraceExpired bool
	lockReason        string
	connectionWarning string
	syncError         string
	updateRequired    bool
	leaseMs           int64
	leaseGrace        time.Duration
	leaseExpiredAt    time.Time
	lastVerified      time.Time
	bootstrappedAt    time.Time
	sessionEpoch       uint64
	authorityEpoch     uint64
	configSeq          uint64
	refreshedConfigSeq uint64
	signedOut          bool
	loggingOut        bool
	refreshing        bool
	refreshSeq        uint64
	refreshSession    uint64
	refreshAuthority  uint64
	refreshCancel     context.CancelFunc
	bootstrapping     bool
	bootstrapSeq      uint64
	bootstrapSession  uint64
	bootstrapAuth     uint64
	flushing          bool
	inventorySyncing  bool
	inventorySigs     map[string]string
	progressReports   map[string]progressThrottleEntry
	progressInterval  time.Duration
	progressSem       chan struct{}
}

// NewCloudClient 创建并初始化云端客户端（优先从 SQLite upload_accounts 加载凭据与任务状态）
func NewCloudClient(opts CloudClientOptions) (*CloudClient, error) {
	dir := strings.TrimSpace(opts.StateDir)
	if opts.Store == nil {
		if dir == "" {
			return nil, fmt.Errorf("云端状态目录或 SQLite 存储不能为空")
		}
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, fmt.Errorf("创建云端状态目录失败: %w", err)
		}
	}
	ver := strings.TrimSpace(opts.AppVersion)
	if ver == "" {
		ver = ClientVersion
	}
	apiURL, err := normalizeCloudAPIURL(opts.APIURL)
	if err != nil {
		return nil, err
	}

	httpCli := opts.HTTPClient
	if httpCli == nil {
		httpCli = &http.Client{
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
			Transport: &http.Transport{
				Proxy: http.ProxyFromEnvironment,
				DialContext: (&net.Dialer{
					Timeout:   5 * time.Second,
					KeepAlive: 20 * time.Second,
				}).DialContext,
				TLSHandshakeTimeout:   5 * time.Second,
				ResponseHeaderTimeout: 60 * time.Second,
				MaxIdleConns:          64,
				MaxIdleConnsPerHost:   16,
				IdleConnTimeout:       60 * time.Second,
			},
		}
	}

	c := &CloudClient{
		store:             opts.Store,
		stateDir:          dir,
		apiURL:            apiURL,
		appVersion:        ver,
		autoFollowVersion: opts.AutoFollowVersion,
		httpClient:        httpCli,
		onChange:           opts.OnChange,
		onTaskChange:       opts.OnTaskChange,
		onReviewSyncChange: opts.OnReviewSyncChange,
		onVersionFollow:    opts.OnVersionFollow,
		tasksVersion:      1,
		configSeq:         1,
		locked:            true,
		hardLocked:        true,
		lockReason:        "正在连接云端…",
		leaseMs:           25000,
		leaseGrace:        LeaseNetworkGrace,
		inventorySigs:     make(map[string]string),
		progressReports:   make(map[string]progressThrottleEntry),
		progressInterval:  ProgressReportInterval,
		progressSem:       make(chan struct{}, 4),
		local: CloudLocalState{
			Uploads:            make(map[string]UploadTaskState),
			Reviews:            make(map[string]CloudReviewRecord),
			ReviewSyncFailures: make(map[string]PendingReviewFailure),
		},
	}
	if apiURL == "" {
		c.lockReason = "尚未配置云端服务地址。"
	}
	c.loadPersistedLocked()
	return c, nil
}

func normalizeCloudAPIURL(raw string) (string, error) {
	trimmed := strings.TrimRight(strings.TrimSpace(raw), "/")
	if trimmed == "" {
		return "", nil
	}
	u, err := url.Parse(trimmed)
	if err != nil || u.Host == "" {
		return "", fmt.Errorf("后端地址格式无效")
	}
	if u.User != nil || (u.Scheme != "http" && u.Scheme != "https") {
		return "", fmt.Errorf("后端地址格式无效")
	}
	return trimmed, nil
}

func encodeLocalCredential(plain []byte) string {
	return "local:" + base64.StdEncoding.EncodeToString(plain)
}

func decodeLocalCredential(encoded string) ([]byte, error) {
	if after, ok := strings.CutPrefix(encoded, "local:"); ok {
		return base64.StdEncoding.DecodeString(after)
	}
	return nil, fmt.Errorf("不支持的凭据编码格式")
}

func (c *CloudClient) loadPersistedLocked() {
	if c.store != nil {
		if acct, found, err := c.store.LoadActiveUploadAccount(); err == nil && found {
			c.applyAccountRecordLocked(acct)
			c.normalizeLocalMapsLocked()
			c.updateSyncWarningLocked()
			return
		}
		// 仅当 SQLite 无活跃账号且存在旧版磁盘凭据时执行一次性迁移导入
		if c.stateDir != "" && c.migrateLegacyFilesLocked() {
			c.normalizeLocalMapsLocked()
			c.updateSyncWarningLocked()
			return
		}
		c.normalizeLocalMapsLocked()
		c.updateSyncWarningLocked()
		return
	}

	devPath := filepath.Join(c.stateDir, "device.json")
	if raw, err := os.ReadFile(devPath); err == nil {
		var sf storedDeviceFile
		if jErr := json.Unmarshal(raw, &sf); jErr == nil && sf.Credential != "" {
			if plain, dErr := decodeLocalCredential(sf.Credential); dErr == nil {
				var dev DeviceCredential
				if json.Unmarshal(plain, &dev) == nil && dev.Token != "" && dev.User.ID != "" {
					c.device = &dev
				}
			} else {
				c.lockReason = "本机账号凭据无法读取，请重新登录。"
			}
		}
	}

	statePath := filepath.Join(c.stateDir, "cloud-state.json")
	if raw, err := os.ReadFile(statePath); err == nil {
		var st CloudLocalState
		if json.Unmarshal(raw, &st) == nil {
			c.local = st
		}
	}
	c.normalizeLocalMapsLocked()
	c.updateSyncWarningLocked()
}

func (c *CloudClient) migrateLegacyFilesLocked() bool {
	devPath := filepath.Join(c.stateDir, "device.json")
	raw, err := os.ReadFile(devPath)
	if err != nil {
		return false
	}
	var sf storedDeviceFile
	if json.Unmarshal(raw, &sf) != nil || sf.Credential == "" {
		return false
	}
	plain, err := decodeLocalCredential(sf.Credential)
	if err != nil {
		return false
	}
	var dev DeviceCredential
	if json.Unmarshal(plain, &dev) != nil || dev.Token == "" || dev.User.ID == "" {
		return false
	}
	c.device = &dev
	statePath := filepath.Join(c.stateDir, "cloud-state.json")
	if stRaw, err := os.ReadFile(statePath); err == nil {
		var st CloudLocalState
		if json.Unmarshal(stRaw, &st) == nil {
			c.local = st
		}
	}
	c.local.OwnerID = dev.User.ID
	c.normalizeLocalMapsLocked()
	_ = c.store.SaveUploadAccount(buildUploadAccountRecord(c.device, c.local.ReviewCount, c.statistics, true))
	for id, st := range c.local.Uploads {
		if st.ID == "" {
			st.ID = id
		}
		_ = c.store.UpsertUploadTask(taskStateToRow(dev.User.ID, st))
	}
	for id, rec := range c.local.Reviews {
		_ = c.store.UpsertUploadReview(reviewSyncedRow(dev.User.ID, id, rec))
	}
	for idx, sub := range c.local.PendingReviews {
		key := reviewKey(sub)
		_ = c.store.UpsertUploadReview(reviewPendingRow(dev.User.ID, key, sub, int64(idx+1)))
	}
	for id, fail := range c.local.ReviewSyncFailures {
		_ = c.store.UpsertUploadReview(reviewFailedRow(dev.User.ID, id, fail))
	}
	return true
}

func (c *CloudClient) applyAccountRecordLocked(acct statsdb.UploadAccountRecord) {
	if acct.DeviceCredentialEncoded != "" {
		if plain, dErr := decodeLocalCredential(acct.DeviceCredentialEncoded); dErr == nil {
			var dev DeviceCredential
			if json.Unmarshal(plain, &dev) == nil && dev.Token != "" && dev.User.ID != "" {
				c.device = &dev
			}
		}
	}
	c.local = CloudLocalState{
		OwnerID:     acct.UserID,
		ReviewCount: acct.ReviewCount,
	}
	if strings.TrimSpace(acct.StatisticsJSON) != "" {
		var st CloudStatistics
		if json.Unmarshal([]byte(acct.StatisticsJSON), &st) == nil {
			c.statistics = &st
		}
	}
	c.hydrateAccountRowsLocked(acct.UserID)
}

// hydrateAccountRowsLocked 从行级表 upload_tasks / upload_reviews 恢复内存态 c.local（对应 exe 启动/登录加载 cloud-state.json）
func (c *CloudClient) hydrateAccountRowsLocked(userID string) {
	c.normalizeLocalMapsLocked()
	if c.store == nil || strings.TrimSpace(userID) == "" {
		return
	}
	if taskRows, err := c.store.LoadUploadTasksByUser(userID); err == nil {
		for _, r := range taskRows {
			st := rowToTaskState(r)
			c.local.Uploads[st.ID] = st
		}
	}
	if revRows, err := c.store.LoadUploadReviewsByUser(userID); err == nil {
		for _, r := range revRows {
			switch r.SyncStatus {
			case "synced":
				var rec CloudReviewRecord
				if strings.TrimSpace(r.ReviewJSON) != "" && json.Unmarshal([]byte(r.ReviewJSON), &rec) == nil {
					c.local.Reviews[r.SourceID] = rec
				} else {
					c.local.Reviews[r.SourceID] = CloudReviewRecord{
						ID:           r.ReviewID,
						SourceID:     r.SourceID,
						EpisodeID:    r.EpisodeID,
						Status:       r.ReviewStatus,
						UserID:       r.ReviewUserID,
						Resumable:    r.Resumable,
						UploadStatus: r.UploadStatus,
					}
				}
			case "pending":
				var sub ReviewSubmission
				if strings.TrimSpace(r.SubmissionJSON) != "" && json.Unmarshal([]byte(r.SubmissionJSON), &sub) == nil {
					c.local.PendingReviews = append(c.local.PendingReviews, sub)
				}
			case "failed":
				var sub ReviewSubmission
				if strings.TrimSpace(r.SubmissionJSON) != "" {
					_ = json.Unmarshal([]byte(r.SubmissionJSON), &sub)
				}
				c.local.ReviewSyncFailures[r.SourceID] = PendingReviewFailure{
					Record:   sub,
					Code:     r.ErrorCode,
					Error:    r.ErrorMessage,
					FailedAt: r.FailedAt,
				}
			}
		}
	}
}

func buildUploadAccountRecord(dev *DeviceCredential, reviewCount int, stats *CloudStatistics, active bool) statsdb.UploadAccountRecord {
	var userID, username, supplier, abbr, credEncoded string
	if dev != nil {
		userID = dev.User.ID
		username = dev.User.Username
		supplier = dev.User.Supplier
		abbr = dev.User.SupplierAbbr
		if plain, err := json.Marshal(dev); err == nil {
			credEncoded = encodeLocalCredential(plain)
		}
	}
	var statsStr string
	if stats != nil {
		if sb, err := json.Marshal(stats); err == nil {
			statsStr = string(sb)
		}
	}
	return statsdb.UploadAccountRecord{
		UserID:                  userID,
		Username:                username,
		Supplier:                supplier,
		SupplierAbbr:            abbr,
		IsActive:                active,
		DeviceCredentialEncoded: credEncoded,
		ReviewCount:             reviewCount,
		StatisticsJSON:          statsStr,
	}
}

func taskStateToRow(userID string, st UploadTaskState) statsdb.UploadTaskRow {
	return statsdb.UploadTaskRow{
		UserID:           userID,
		SourceID:         st.ID,
		EpisodeID:        st.UUID,
		Status:           st.Status,
		UploadID:         st.UploadID,
		Prefix:           st.Prefix,
		Progress:         st.Progress,
		TransferredBytes: st.TransferredBytes,
		TotalBytes:       st.TotalBytes,
		SpeedBytesPerSec: st.SpeedBytesPerSecond,
		CurrentFile:      st.CurrentFile,
		PartSize:         st.PartSize,
		PartCount:        st.PartCount,
		PartParallel:     st.PartParallel,
		ErrorMessage:     st.Error,
		RecoveryNote:     st.RecoveryNote,
		RetryAtUnixMs:    st.RetryAtUnixMs,
		RetryCount:       st.RetryCount,
		ManualRetryOnly:  st.ManualRetryOnly,
		CompletedAt:      st.CompletedAt,
		UpdatedAt:        st.UpdatedAt,
	}
}

func rowToTaskState(r statsdb.UploadTaskRow) UploadTaskState {
	return UploadTaskState{
		ID:                  r.SourceID,
		UUID:                r.EpisodeID,
		Status:              r.Status,
		UploadID:            r.UploadID,
		Prefix:              r.Prefix,
		Progress:            r.Progress,
		TransferredBytes:    r.TransferredBytes,
		TotalBytes:          r.TotalBytes,
		SpeedBytesPerSecond: r.SpeedBytesPerSec,
		CurrentFile:         r.CurrentFile,
		PartSize:            r.PartSize,
		PartCount:           r.PartCount,
		PartParallel:        r.PartParallel,
		Error:               r.ErrorMessage,
		RecoveryNote:        r.RecoveryNote,
		RetryAtUnixMs:       r.RetryAtUnixMs,
		RetryCount:          r.RetryCount,
		ManualRetryOnly:     r.ManualRetryOnly,
		CompletedAt:         r.CompletedAt,
		UpdatedAt:           r.UpdatedAt,
	}
}

func reviewKey(sub ReviewSubmission) string {
	if sub.SourceID != "" {
		return sub.SourceID
	}
	return sub.EpisodeID
}

func reviewSyncedRow(userID, sourceID string, rec CloudReviewRecord) statsdb.UploadReviewRow {
	b, _ := json.Marshal(rec)
	epID := rec.EpisodeID
	if epID == "" {
		if idx := strings.LastIndex(sourceID, "/"); idx >= 0 {
			epID = sourceID[idx+1:]
		}
	}
	return statsdb.UploadReviewRow{
		UserID:       userID,
		SourceID:     sourceID,
		EpisodeID:    epID,
		SyncStatus:   "synced",
		ReviewID:     rec.ID,
		ReviewStatus: rec.Status,
		ReviewUserID: rec.UserID,
		Resumable:    rec.Resumable,
		UploadStatus: rec.UploadStatus,
		ReviewJSON:   string(b),
	}
}

func reviewPendingRow(userID, sourceID string, sub ReviewSubmission, seq int64) statsdb.UploadReviewRow {
	b, _ := json.Marshal(sub)
	return statsdb.UploadReviewRow{
		UserID:         userID,
		SourceID:       sourceID,
		EpisodeID:      sub.EpisodeID,
		SyncStatus:     "pending",
		ReviewStatus:   sub.Status,
		SubmissionJSON: string(b),
		Seq:            seq,
	}
}

func reviewFailedRow(userID, sourceID string, fail PendingReviewFailure) statsdb.UploadReviewRow {
	b, _ := json.Marshal(fail.Record)
	return statsdb.UploadReviewRow{
		UserID:         userID,
		SourceID:       sourceID,
		EpisodeID:      fail.Record.EpisodeID,
		SyncStatus:     "failed",
		ReviewStatus:   fail.Record.Status,
		ErrorCode:      fail.Code,
		ErrorMessage:   fail.Error,
		FailedAt:       fail.FailedAt,
		SubmissionJSON: string(b),
	}
}

func (c *CloudClient) currentUserID() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.device != nil && c.device.User.ID != "" {
		return c.device.User.ID
	}
	return c.local.OwnerID
}

// persistAccountMeta 仅持久化 upload_accounts 账号级元数据（凭据、review_count、statistics）
func (c *CloudClient) persistAccountMeta() error {
	c.mu.Lock()
	var devCopy *DeviceCredential
	if c.device != nil {
		d := *c.device
		devCopy = &d
	}
	var statsCopy *CloudStatistics
	if c.statistics != nil {
		s := *c.statistics
		statsCopy = &s
	}
	reviewCount := c.local.ReviewCount
	ownerID := c.local.OwnerID
	store := c.store
	c.mu.Unlock()
	if store != nil {
		rec := buildUploadAccountRecord(devCopy, reviewCount, statsCopy, devCopy != nil)
		if rec.UserID == "" {
			rec.UserID = ownerID
		}
		if rec.UserID == "" {
			return nil
		}
		return store.SaveUploadAccount(rec)
	}
	return c.persistLocalFileFallback()
}

// persistUploadTask 单行持久化单条上传任务状态至 upload_tasks（对应 exe cloud.cjs:uploadState）
func (c *CloudClient) persistUploadTask(st UploadTaskState) error {
	if c.store == nil {
		return c.persistLocalFileFallback()
	}
	userID := c.currentUserID()
	if userID == "" {
		return nil
	}
	return c.store.UpsertUploadTask(taskStateToRow(userID, st))
}

// persistReviewSynced 单行持久化已确认的云端质检记录至 upload_reviews（对应 exe local.reviews[id]）
func (c *CloudClient) persistReviewSynced(sourceID string, rec CloudReviewRecord) error {
	if c.store == nil {
		return c.persistLocalFileFallback()
	}
	userID := c.currentUserID()
	if userID == "" {
		return nil
	}
	return c.store.UpsertUploadReview(reviewSyncedRow(userID, sourceID, rec))
}

// persistReviewPending 单行持久化待同步质检记录至 upload_reviews（对应 exe local.pendingReviews）
func (c *CloudClient) persistReviewPending(sourceID string, sub ReviewSubmission) error {
	if c.store == nil {
		return c.persistLocalFileFallback()
	}
	userID := c.currentUserID()
	if userID == "" {
		return nil
	}
	return c.store.UpsertUploadReview(reviewPendingRow(userID, sourceID, sub, time.Now().UnixNano()))
}

// persistReviewFailed 单行持久化同步失败质检记录至 upload_reviews（对应 exe local.reviewSyncFailures[id]）
func (c *CloudClient) persistReviewFailed(sourceID string, fail PendingReviewFailure) error {
	if c.store == nil {
		return c.persistLocalFileFallback()
	}
	userID := c.currentUserID()
	if userID == "" {
		return nil
	}
	return c.store.UpsertUploadReview(reviewFailedRow(userID, sourceID, fail))
}

func (c *CloudClient) normalizeLocalMapsLocked() {
	if c.local.Uploads == nil {
		c.local.Uploads = make(map[string]UploadTaskState)
	}
	if c.local.Reviews == nil {
		c.local.Reviews = make(map[string]CloudReviewRecord)
	}
	if c.local.ReviewSyncFailures == nil {
		c.local.ReviewSyncFailures = make(map[string]PendingReviewFailure)
	}
}

func (c *CloudClient) updateSyncWarningLocked() {
	if len(c.local.ReviewSyncFailures) > 0 {
		c.syncError = fmt.Sprintf("%d 条质检记录同步异常，已保留本机，其他数据可继续上传。", len(c.local.ReviewSyncFailures))
	} else {
		c.syncError = ""
	}
}

// persistLocalFileFallback 无 SQLite Store 时（如纯单元测试）回退写 cloud-state.json
func (c *CloudClient) persistLocalFileFallback() error {
	c.mu.Lock()
	copyState := CloudLocalState{
		OwnerID:            c.local.OwnerID,
		ReviewCount:        c.local.ReviewCount,
		Uploads:            make(map[string]UploadTaskState, len(c.local.Uploads)),
		PendingReviews:     append([]ReviewSubmission(nil), c.local.PendingReviews...),
		Reviews:            make(map[string]CloudReviewRecord, len(c.local.Reviews)),
		ReviewSyncFailures: make(map[string]PendingReviewFailure, len(c.local.ReviewSyncFailures)),
	}
	maps.Copy(copyState.Uploads, c.local.Uploads)
	maps.Copy(copyState.Reviews, c.local.Reviews)
	maps.Copy(copyState.ReviewSyncFailures, c.local.ReviewSyncFailures)
	stateDir := c.stateDir
	c.mu.Unlock()
	if stateDir == "" {
		return nil
	}
	return AtomicWriteJSON(filepath.Join(stateDir, "cloud-state.json"), copyState)
}

// SetAppVersion 热更新上报给云端的客户端兼容版本号
func (c *CloudClient) SetAppVersion(ver string) {
	trimmed := strings.TrimSpace(ver)
	if trimmed == "" {
		trimmed = ClientVersion
	}
	c.mu.Lock()
	changed := c.appVersion != trimmed
	c.appVersion = trimmed
	var oldRefreshCancel context.CancelFunc
	if changed {
		c.configSeq++
		c.updateRequired = false
		c.lastVerified = time.Time{}
		oldRefreshCancel = c.refreshCancel
	}
	c.mu.Unlock()
	if oldRefreshCancel != nil {
		oldRefreshCancel()
	}
	if changed {
		c.emitChange()
	}
}

// SetAutoFollowVersion 热更新是否自动跟随云端策略版本号
func (c *CloudClient) SetAutoFollowVersion(enabled bool) {
	c.mu.Lock()
	changed := c.autoFollowVersion != enabled
	c.autoFollowVersion = enabled
	if changed && enabled {
		c.configSeq++
		if c.updateRequired {
			c.updateRequired = false
			c.lastVerified = time.Time{}
		}
	}
	c.mu.Unlock()
	if changed {
		c.emitChange()
	}
}

// RequestConfigRefresh 标记当前配置需要立即执行一次云端策略刷新（若尚无待执行的配置刷新）
func (c *CloudClient) RequestConfigRefresh() {
	c.mu.Lock()
	if c.refreshedConfigSeq >= c.configSeq {
		c.configSeq++
	}
	c.mu.Unlock()
}

// NeedsConfigRefresh 判断当前是否存在尚未完成的配置变更或启动首次策略刷新
func (c *CloudClient) NeedsConfigRefresh() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.apiURL != "" && !c.signedOut && !c.loggingOut && c.refreshedConfigSeq < c.configSeq
}

func (c *CloudClient) emitChange() {
	if c.onChange != nil {
		c.onChange()
	}
}

func (c *CloudClient) emitTaskChange(id string) {
	if c.onTaskChange != nil {
		c.onTaskChange(id)
		return
	}
	c.emitChange()
}

func (c *CloudClient) emitReviewSyncChange(sourceID, syncErr string) {
	if c.onReviewSyncChange != nil {
		c.onReviewSyncChange(sourceID, syncErr)
	}
}

// TasksVersion 返回上传任务集合结构版本号（仅在登录、注册、退出等整体切换账号状态时递增）
func (c *CloudClient) TasksVersion() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.tasksVersion
}

// SetAPIURL 更新云端服务地址并触发重连刷新
func (c *CloudClient) SetAPIURL(raw string) error {
	norm, err := normalizeCloudAPIURL(raw)
	if err != nil {
		return err
	}
	c.mu.Lock()
	if c.apiURL == norm {
		c.mu.Unlock()
		return nil
	}
	c.apiURL = norm
	c.authorityEpoch++
	c.configSeq++
	oldRefreshCancel := c.refreshCancel
	c.lastVerified = time.Time{}
	c.bootstrappedAt = time.Time{}
	c.inventorySigs = make(map[string]string)
	c.policy = nil
	c.online = false
	c.locked = true
	c.hardLocked = true
	c.leaseGraceExpired = false
	c.leaseExpiredAt = time.Time{}
	c.progressReports = make(map[string]progressThrottleEntry)
	if norm == "" {
		c.lockReason = "尚未配置云端服务地址。"
	} else {
		c.lockReason = "正在连接云端…"
	}
	c.mu.Unlock()
	if oldRefreshCancel != nil {
		oldRefreshCancel()
	}
	c.emitChange()
	return nil
}

// Snapshot 返回线程安全的云端状态快照
func (c *CloudClient) Snapshot() CloudStateSnapshot {
	c.mu.Lock()
	defer c.mu.Unlock()
	var sess *CloudUser
	if c.device != nil {
		u := c.device.User
		if c.statistics != nil {
			u.TotalPassDurationSeconds = c.statistics.TotalPassDurationSeconds
		}
		sess = &u
	}
	var pol *CloudPolicy
	if c.policy != nil {
		p := *c.policy
		if len(c.policy.Suppliers) > 0 {
			p.Suppliers = append([]CloudSupplier(nil), c.policy.Suppliers...)
		}
		pol = &p
	}
	var stats *CloudStatistics
	if c.statistics != nil {
		s := *c.statistics
		stats = &s
	}
	return CloudStateSnapshot{
		Configured:        c.apiURL != "",
		APIURL:            c.apiURL,
		Online:            c.online,
		LoggedIn:          c.device != nil && c.device.Token != "",
		Locked:            c.locked,
		HardLocked:        c.hardLocked,
		LeaseGraceExpired: c.leaseGraceExpired,
		LockReason:        c.lockReason,
		ConnectionWarning: c.connectionWarning,
		SyncError:         c.syncError,
		AppVersion:        c.appVersion,
		Session:           sess,
		Policy:            pol,
		Statistics:        stats,
		TasksCount:        len(c.tasks),
		ItemsCount:        len(c.items),
		PendingReviews:    len(c.local.PendingReviews),
		ReviewFailures:    len(c.local.ReviewSyncFailures),
	}
}

// CurrentSessionCopy 返回当前登录用户信息与 Token 副本
func (c *CloudClient) CurrentSessionCopy() (DeviceCredential, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.device == nil || c.device.Token == "" {
		return DeviceCredential{}, false
	}
	return *c.device, true
}

// TasksAndDefaults 返回当前缓存的云端任务列表、物品列表与默认元数据
func (c *CloudClient) TasksAndDefaults() ([]CloudTask, []CloudItem, json.RawMessage) {
	c.mu.Lock()
	defer c.mu.Unlock()
	tasks := append([]CloudTask(nil), c.tasks...)
	items := append([]CloudItem(nil), c.items...)
	defs := append(json.RawMessage(nil), c.metaDefaults...)
	return tasks, items, defs
}

// LeaseGrace 返回当前生效的租约网络抖动宽限时长（默认 120s）
func (c *CloudClient) LeaseGrace() time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.leaseGrace <= 0 {
		return LeaseNetworkGrace
	}
	return c.leaseGrace
}

// CheckLease 检查当前租约是否仍在有效期内；
// 仅网络超时导致租约过期时先进入软锁定并开启 120s 宽限期（阻止新包调度但不误杀在途 OSS 传输），
// 超过宽限期仍未恢复则自动升级为硬锁定以安全中止在途任务并保留断点。
func (c *CloudClient) CheckLease() {
	c.mu.Lock()
	if c.signedOut || c.loggingOut || c.device == nil {
		c.mu.Unlock()
		return
	}
	if c.locked && c.hardLocked {
		c.mu.Unlock()
		return
	}
	valid := !c.lastVerified.IsZero() && time.Since(c.lastVerified) < time.Duration(c.leaseMs)*time.Millisecond
	if valid {
		c.mu.Unlock()
		return
	}
	// 尚未完成首次云端策略校验的会话直接硬锁定，不进入在途传输软锁宽限期
	if c.lastVerified.IsZero() {
		c.locked = true
		c.hardLocked = true
		c.leaseGraceExpired = false
		c.online = false
		c.leaseExpiredAt = time.Time{}
		if c.lockReason == "" {
			c.lockReason = "与云端的连接尚未校验完成，正在自动重新连接。"
		}
		c.mu.Unlock()
		c.emitChange()
		return
	}
	now := time.Now()
	if !c.locked {
		c.locked = true
		c.hardLocked = false
		c.leaseGraceExpired = false
		c.online = false
		c.leaseExpiredAt = now
		c.lockReason = "云端连接校验已过期，正在自动重新连接。本地数据和传输断点均已保留。"
		c.mu.Unlock()
		c.emitChange()
		return
	}
	grace := c.leaseGrace
	if grace <= 0 {
		grace = LeaseNetworkGrace
	}
	if !c.leaseExpiredAt.IsZero() && now.Sub(c.leaseExpiredAt) >= grace {
		c.hardLocked = true
		c.leaseGraceExpired = true
		c.online = false
		c.lockReason = "云端连接校验持续超时已超过宽限期，已暂停在途传输并保留断点，正在自动重新连接。"
		c.mu.Unlock()
		c.emitChange()
		return
	}
	c.mu.Unlock()
}

// AssertAllowed 验证当前账号与云端租约是否处于允许发起新操作的状态（软/硬锁定均阻止）
func (c *CloudClient) AssertAllowed() error {
	c.CheckLease()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.device == nil || c.device.Token == "" {
		return fmt.Errorf("请先登录 MCAP Inspector 云端账号")
	}
	if c.locked {
		if c.lockReason != "" {
			return errors.New(c.lockReason)
		}
		return fmt.Errorf("云端连接暂不可用，请稍后重试")
	}
	return nil
}

// AssertTransferAllowed 验证已授权的在途 OSS 传输是否允许继续：
// 硬锁定（401/426/设备停用/登出或宽限期届满）立即拒绝，仅网络抖动引起的软租约过期在宽限期内放行。
func (c *CloudClient) AssertTransferAllowed() error {
	c.CheckLease()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.signedOut || c.loggingOut {
		return fmt.Errorf("账号已退出登录，传输已暂停")
	}
	if c.device == nil || c.device.Token == "" {
		return fmt.Errorf("请先登录 MCAP Inspector 云端账号")
	}
	if c.locked && c.hardLocked {
		if c.lockReason != "" {
			return errors.New(c.lockReason)
		}
		return fmt.Errorf("云端已强制锁定，传输已暂停")
	}
	return nil
}

// HasReview 检查指定条目是否已存在合格云端 review 记录
func (c *CloudClient) HasReview(sourceID, uuid string) (CloudReviewRecord, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	normID := strings.ReplaceAll(sourceID, "\\", "/")
	if rec, ok := c.local.Reviews[normID]; ok {
		return rec, true
	}
	if uuid != "" {
		if rec, ok := c.local.Reviews[uuid]; ok {
			return rec, true
		}
	}
	return CloudReviewRecord{}, false
}

// SaveReviewCache 保存云端已确认的 review 记录并清除同步失败告警
func (c *CloudClient) SaveReviewCache(sourceID string, rec CloudReviewRecord) {
	normID := strings.ReplaceAll(sourceID, "\\", "/")
	c.mu.Lock()
	c.normalizeLocalMapsLocked()
	c.local.Reviews[normID] = rec
	delete(c.local.ReviewSyncFailures, normID)
	var kept []ReviewSubmission
	for _, item := range c.local.PendingReviews {
		key := item.SourceID
		if key == "" {
			key = item.EpisodeID
		}
		if key != normID {
			kept = append(kept, item)
		}
	}
	c.local.PendingReviews = kept
	c.updateSyncWarningLocked()
	c.mu.Unlock()
	_ = c.persistReviewSynced(normID, rec)
	c.emitReviewSyncChange(normID, "")
}

// UploadStateSnapshots 返回所有本地记录的上传任务状态副本
func (c *CloudClient) UploadStateSnapshots() []UploadTaskState {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]UploadTaskState, 0, len(c.local.Uploads))
	for _, st := range c.local.Uploads {
		out = append(out, st)
	}
	return out
}

// GetUploadState 获取单条上传状态快照
func (c *CloudClient) GetUploadState(id string) (UploadTaskState, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	st, ok := c.local.Uploads[id]
	return st, ok
}

// UpdateUploadState 更新单条上传状态（persist=false 对齐 exe uploadProgress 仅写内存；persist=true 对齐 exe uploadState 单行写 upload_tasks 并触发单条任务增量通知）
func (c *CloudClient) UpdateUploadState(id string, mutator func(st *UploadTaskState), persist bool) UploadTaskState {
	c.mu.Lock()
	c.normalizeLocalMapsLocked()
	st := c.local.Uploads[id]
	st.ID = id
	mutator(&st)
	st.UpdatedAt = time.Now().UTC().Format(time.RFC3339Nano)
	c.local.Uploads[id] = st
	c.mu.Unlock()
	if persist {
		_ = c.persistUploadTask(st)
		c.emitTaskChange(id)
	}
	c.reportUploadProgressAsync(st)
	return st
}

// DeleteUploadState 删除单条本地上传任务状态（对齐 exe cloud.cjs:reopenReview 中的 delete local.uploads[id]）
func (c *CloudClient) DeleteUploadState(id string) bool {
	normID := strings.ReplaceAll(strings.TrimSpace(id), "\\", "/")
	if normID == "" {
		return false
	}
	c.mu.Lock()
	c.normalizeLocalMapsLocked()
	_, existed := c.local.Uploads[normID]
	if !existed {
		c.mu.Unlock()
		return false
	}
	delete(c.local.Uploads, normID)
	c.mu.Unlock()
	if c.store == nil {
		_ = c.persistLocalFileFallback()
	} else if userID := c.currentUserID(); userID != "" {
		_ = c.store.DeleteUploadTask(userID, normID)
	}
	c.emitTaskChange(normID)
	return true
}

// AssertReviewSynced 确认指定条目不存在未修复的质检同步失败
func (c *CloudClient) AssertReviewSynced(id string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if fail, ok := c.local.ReviewSyncFailures[id]; ok {
		return fmt.Errorf("此条质检记录尚未同步：%s 其他数据可继续上传。", fail.Error)
	}
	return nil
}

// RecordReview 将质检记录加入待同步队列并尝试立刻同步到云端
func (c *CloudClient) RecordReview(ctx context.Context, record ReviewSubmission) error {
	key := record.SourceID
	if key == "" {
		key = record.EpisodeID
	}
	c.mu.Lock()
	c.normalizeLocalMapsLocked()
	if fail, ok := c.local.ReviewSyncFailures[key]; ok && fail.Code == "REVIEW_UPLOAD_LOCKED" {
		c.mu.Unlock()
		return fmt.Errorf("此条数据已申请云端上传，不能修改；其他数据可继续操作")
	}
	delete(c.local.ReviewSyncFailures, key)
	filtered := make([]ReviewSubmission, 0, len(c.local.PendingReviews)+1)
	for _, it := range c.local.PendingReviews {
		k := it.SourceID
		if k == "" {
			k = it.EpisodeID
		}
		if k != key {
			filtered = append(filtered, it)
		}
	}
	filtered = append(filtered, record)
	c.local.PendingReviews = filtered
	c.mu.Unlock()
	_ = c.persistReviewPending(key, record)
	return c.FlushReviews(ctx)
}

// FlushReviews 顺序同步本地待提交质检记录至云端
func (c *CloudClient) FlushReviews(ctx context.Context) error {
	c.mu.Lock()
	if c.flushing || c.locked || len(c.local.PendingReviews) == 0 {
		c.mu.Unlock()
		return nil
	}
	c.flushing = true
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		c.flushing = false
		c.mu.Unlock()
		c.emitChange()
	}()

	for {
		c.mu.Lock()
		if c.locked || len(c.local.PendingReviews) == 0 {
			c.mu.Unlock()
			return nil
		}
		rec := c.local.PendingReviews[0]
		c.mu.Unlock()

		key := rec.SourceID
		if key == "" {
			key = rec.EpisodeID
		}
		var resp ReviewSubmitResponse
		err := c.doJSON(ctx, http.MethodPost, "/api/reviews", rec, true, &resp)
		if err != nil {
			var apiErr *CloudAPIError
			if errors.As(err, &apiErr) && (apiErr.Status == 400 || apiErr.Status == 409 || apiErr.Status == 422) {
				c.mu.Lock()
				if !c.locked {
					fail := PendingReviewFailure{
						Record:   rec,
						Code:     apiErr.Code,
						Error:    apiErr.Message,
						FailedAt: time.Now().UTC().Format(time.RFC3339Nano),
					}
					c.local.ReviewSyncFailures[key] = fail
					c.removePendingReviewLocked(key)
					c.updateSyncWarningLocked()
					c.mu.Unlock()
					_ = c.persistReviewFailed(key, fail)
					c.emitReviewSyncChange(key, fail.Error)
					continue
				}
				c.mu.Unlock()
			}
			return err
		}

		c.mu.Lock()
		if resp.Statistics != nil {
			c.statistics = resp.Statistics
		}
		c.local.Reviews[key] = resp.Review
		delete(c.local.ReviewSyncFailures, key)
		c.removePendingReviewLocked(key)
		c.updateSyncWarningLocked()
		c.mu.Unlock()
		_ = c.persistReviewSynced(key, resp.Review)
		c.emitReviewSyncChange(key, "")
		if resp.Statistics != nil {
			_ = c.persistAccountMeta()
		}
	}
}

func (c *CloudClient) removePendingReviewLocked(key string) {
	kept := c.local.PendingReviews[:0]
	for _, item := range c.local.PendingReviews {
		k := item.SourceID
		if k == "" {
			k = item.EpisodeID
		}
		if k != key {
			kept = append(kept, item)
		}
	}
	c.local.PendingReviews = kept
}

func requestTimeoutForRoute(route string) time.Duration {
	if route == "/api/uploads/authorize" || (strings.HasPrefix(route, "/api/uploads/") && strings.HasSuffix(route, "/complete")) {
		return 60 * time.Second
	}
	if route == "/api/policy" {
		return 6 * time.Second
	}
	return 15 * time.Second
}

func (c *CloudClient) doJSON(ctx context.Context, method, route string, reqBody any, authenticated bool, respOut any) error {
	c.mu.Lock()
	baseURL := c.apiURL
	epoch := c.sessionEpoch
	var token string
	if c.device != nil {
		token = c.device.Token
	}
	ver := c.appVersion
	c.mu.Unlock()

	if baseURL == "" {
		return fmt.Errorf("尚未配置云端服务地址。")
	}
	if authenticated && token == "" {
		return fmt.Errorf("请先登录云端账号。")
	}

	var bodyReader io.Reader
	if reqBody != nil {
		raw, err := json.Marshal(reqBody)
		if err != nil {
			return err
		}
		bodyReader = bytes.NewReader(raw)
	}

	reqCtx, cancel := context.WithTimeout(ctx, requestTimeoutForRoute(route))
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, method, baseURL+route, bodyReader)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Cache-Control", "no-store")
	req.Header.Set("X-Client-Version", ver)
	req.Header.Set("X-Client-Platform", clientPlatformHeader())
	req.Header.Set("X-Client-Arch", clientArchHeader())
	if authenticated {
		req.Header.Set("Authorization", "Bearer "+token)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		c.mu.Lock()
		if epoch != c.sessionEpoch || baseURL != c.apiURL {
			c.mu.Unlock()
			return &CloudAPIError{Code: "SESSION_CHANGED", Message: "账号或服务地址已切换，忽略上一会话的响应。"}
		}
		c.connectionWarning = "云端请求暂时中断，已保留本地数据、传输断点和队列，将自动重试。"
		if c.lastVerified.IsZero() && !c.updateRequired {
			c.locked = true
			c.hardLocked = true
			c.leaseGraceExpired = false
			c.online = false
			c.lockReason = "与云端的连接已中断，请恢复网络。所有本地数据和传输断点均已保留。"
		}
		c.mu.Unlock()
		c.CheckLease()
		return &CloudAPIError{Code: "SERVICE_UNAVAILABLE", Message: err.Error()}
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		return &CloudAPIError{Status: resp.StatusCode, Code: "REDIRECT_REJECTED", Message: "云端请求拒绝重定向。"}
	}

	rawResp, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return err
	}

	c.mu.Lock()
	if epoch != c.sessionEpoch || baseURL != c.apiURL {
		c.mu.Unlock()
		return &CloudAPIError{Code: "SESSION_CHANGED", Message: "账号或服务地址已切换，忽略上一会话的响应。"}
	}
	c.mu.Unlock()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var errPayload struct {
			Error   string          `json:"error"`
			Code    string          `json:"code"`
			Details json.RawMessage `json:"details"`
		}
		_ = json.Unmarshal(rawResp, &errPayload)
		msg := strings.TrimSpace(errPayload.Error)
		if msg == "" {
			msg = fmt.Sprintf("云端请求失败（%d）。", resp.StatusCode)
		}
		c.mu.Lock()
		if resp.StatusCode == http.StatusUnauthorized && authenticated {
			c.authorityEpoch++
			c.locked = true
			c.hardLocked = true
			c.leaseGraceExpired = false
			c.leaseExpiredAt = time.Time{}
			c.online = true
			c.lockReason = "设备账号验证失败，请重新登录或联系管理员恢复设备凭据。"
		}
		if resp.StatusCode == http.StatusUpgradeRequired || errPayload.Code == "CLIENT_OUTDATED" {
			c.authorityEpoch++
			c.updateRequired = true
			c.locked = true
			c.hardLocked = true
			c.leaseGraceExpired = false
			c.leaseExpiredAt = time.Time{}
			c.online = true
			c.lockReason = "当前版本已停用，请升级或配置兼容客户端版本。"
		}
		c.mu.Unlock()
		if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusUpgradeRequired || errPayload.Code == "CLIENT_OUTDATED" {
			c.emitChange()
		}
		return &CloudAPIError{
			Status:  resp.StatusCode,
			Code:    errPayload.Code,
			Message: msg,
			Details: errPayload.Details,
		}
	}

	if respOut != nil && len(bytes.TrimSpace(rawResp)) > 0 {
		if err := json.Unmarshal(rawResp, respOut); err != nil {
			return fmt.Errorf("解析云端响应失败: %w", err)
		}
	}
	return nil
}

// Refresh 刷新云端策略、租约与（已登录时）任务清单 bootstrap
func (c *CloudClient) Refresh(ctx context.Context) error {
	c.mu.Lock()
	if c.apiURL == "" || c.signedOut || c.loggingOut {
		c.mu.Unlock()
		return nil
	}
	// 仅去重同一会话与同一服务地址下的并发刷新；切地址或登录/切换账号后立即取消旧刷新并执行新刷新
	if c.refreshing && c.refreshSession == c.sessionEpoch && c.refreshAuthority == c.authorityEpoch {
		c.mu.Unlock()
		return nil
	}
	prevCancel := c.refreshCancel
	reqCtx, cancel := context.WithCancel(ctx)
	c.refreshSeq++
	mySeq := c.refreshSeq
	myConfigSeq := c.configSeq
	c.refreshing = true
	c.refreshSession = c.sessionEpoch
	c.refreshAuthority = c.authorityEpoch
	c.refreshCancel = cancel
	epoch := c.sessionEpoch
	authority := c.authorityEpoch
	hasToken := c.device != nil && c.device.Token != ""
	ver := c.appVersion
	c.mu.Unlock()

	if prevCancel != nil {
		prevCancel()
	}

	defer func() {
		canceled := reqCtx.Err() != nil
		cancel()
		c.mu.Lock()
		if !canceled && myConfigSeq > c.refreshedConfigSeq {
			c.refreshedConfigSeq = myConfigSeq
		}
		if c.refreshSeq == mySeq {
			c.refreshing = false
			c.refreshCancel = nil
		}
		c.mu.Unlock()
	}()

	var policy CloudPolicy
	policyErr := c.doJSON(reqCtx, http.MethodGet, "/api/policy", nil, hasToken, &policy)
	if policyErr != nil && reqCtx.Err() == nil {
		// 瞬时传输抖动时立即快速重试一次（仍严格遵守 25s 租约有效期，避免单次丢包白耗整轮心跳窗口）
		if apiErr, ok := errors.AsType[*CloudAPIError](policyErr); ok && apiErr.Code == "SERVICE_UNAVAILABLE" {
			timer := time.NewTimer(300 * time.Millisecond)
			select {
			case <-reqCtx.Done():
				timer.Stop()
			case <-timer.C:
				policy = CloudPolicy{}
				policyErr = c.doJSON(reqCtx, http.MethodGet, "/api/policy", nil, hasToken, &policy)
			}
		}
	}
	if policyErr != nil {
		c.mu.Lock()
		if epoch == c.sessionEpoch && c.bootstrappedAt.IsZero() && !c.updateRequired && authority == c.authorityEpoch {
			c.locked = true
			c.hardLocked = true
			c.leaseGraceExpired = false
			c.lockReason = policyErr.Error()
		}
		c.mu.Unlock()
		c.CheckLease()
		c.emitChange()
		return policyErr
	}

	var followedOld, followedNew string
	var onFollow func(oldVer, newVer string)

	evaluatePolicy := func() (reqVer, latestVer, targetVer string, outdated bool) {
		reqVer = strings.TrimSpace(policy.RequiredVersion)
		if reqVer == "" {
			reqVer = strings.TrimSpace(policy.MinimumVersion)
		}
		latestVer = strings.TrimSpace(policy.LatestVersion)
		if latestVer == "" && policy.Release != nil {
			latestVer = strings.TrimSpace(policy.Release.Version)
		}
		if latestVer == "" {
			latestVer = reqVer
		}
		targetVer = latestVer
		if targetVer == "" {
			targetVer = reqVer
		}
		if cmpReqTarget, rErr := compareSemver(targetVer, reqVer); rErr == nil && cmpReqTarget < 0 {
			targetVer = reqVer
		}
		cmpReq, err1 := compareSemver(ver, reqVer)
		cmpLatest, err2 := compareSemver(ver, latestVer)
		outdated = (err1 == nil && cmpReq < 0) || (err2 == nil && cmpLatest < 0)
		return reqVer, latestVer, targetVer, outdated
	}

	reqVer, latestVer, targetVer, outdated := evaluatePolicy()
	if reqVer == "" {
		c.CheckLease()
		return fmt.Errorf("云端策略响应无效，将自动重试。")
	}

	needRetryAfterFollow := false
	c.mu.Lock()
	if epoch != c.sessionEpoch || authority != c.authorityEpoch || c.signedOut || c.loggingOut {
		c.mu.Unlock()
		return nil
	}
	if c.autoFollowVersion && targetVer != "" && targetVer != ver {
		if _, vErr := compareSemver(targetVer, targetVer); vErr == nil {
			followedOld = ver
			followedNew = targetVer
			c.appVersion = targetVer
			ver = targetVer
			outdated = false
			onFollow = c.onVersionFollow
			// 若云端因旧版 X-Client-Version 直接返回 locked + UPDATE_REQUIRED，更新版本后立即重拉一次策略确认解锁
			if policy.Locked && policy.Reason == "UPDATE_REQUIRED" {
				needRetryAfterFollow = true
			}
		}
	}
	c.mu.Unlock()

	if needRetryAfterFollow {
		if onFollow != nil {
			onFollow(followedOld, followedNew)
			onFollow = nil
		}
		var retried CloudPolicy
		if rErr := c.doJSON(reqCtx, http.MethodGet, "/api/policy", nil, hasToken, &retried); rErr == nil {
			policy = retried
			reqVer, latestVer, _, outdated = evaluatePolicy()
			if reqVer == "" {
				c.CheckLease()
				return fmt.Errorf("云端策略响应无效，将自动重试。")
			}
		}
	}

	c.mu.Lock()
	if epoch != c.sessionEpoch || authority != c.authorityEpoch || c.signedOut || c.loggingOut {
		c.mu.Unlock()
		return nil
	}
	c.policy = &policy
	if policy.Statistics != nil {
		c.statistics = policy.Statistics
	}
	c.online = true
	if policy.Locked || outdated {
		c.updateRequired = outdated || policy.Reason == "UPDATE_REQUIRED"
		c.locked = true
		c.hardLocked = true
		c.leaseGraceExpired = false
		c.leaseExpiredAt = time.Time{}
		if c.updateRequired {
			c.lockReason = fmt.Sprintf("当前版本(%s)低于云端要求(%s)，请更新客户端版本。", ver, latestVer)
		} else {
			c.lockReason = "云端已停用当前设备，请联系管理员。"
		}
		c.mu.Unlock()
		c.emitChange()
		return nil
	}

	c.updateRequired = false
	leaseSec := policy.LeaseSeconds
	if leaseSec < 10 {
		if leaseSec <= 0 {
			leaseSec = 25
		} else {
			leaseSec = 10
		}
	} else if leaseSec > 60 {
		leaseSec = 60
	}
	c.leaseMs = int64(leaseSec * 1000)
	c.lastVerified = time.Now()
	c.leaseExpiredAt = time.Time{}
	c.leaseGraceExpired = false
	c.connectionWarning = ""
	if c.device == nil {
		c.locked = true
		c.hardLocked = true
		c.leaseGraceExpired = false
		c.lockReason = "请登录或注册质检账号后继续。"
		c.mu.Unlock()
		if onFollow != nil {
			onFollow(followedOld, followedNew)
		}
		c.emitChange()
		return nil
	}
	initialBootstrap := c.bootstrappedAt.IsZero()
	periodicBootstrap := !initialBootstrap && time.Since(c.bootstrappedAt) > 60*time.Second
	c.mu.Unlock()

	if onFollow != nil {
		onFollow(followedOld, followedNew)
	}

	if initialBootstrap {
		if err := c.bootstrap(reqCtx, epoch, authority); err != nil {
			c.mu.Lock()
			if epoch == c.sessionEpoch && authority == c.authorityEpoch {
				c.connectionWarning = err.Error()
			}
			c.mu.Unlock()
			c.emitChange()
			return err
		}
	}

	c.mu.Lock()
	if epoch == c.sessionEpoch && authority == c.authorityEpoch && !c.signedOut && !c.loggingOut {
		c.locked = false
		c.hardLocked = false
		c.leaseGraceExpired = false
		c.leaseExpiredAt = time.Time{}
		c.lockReason = ""
	}
	c.mu.Unlock()
	c.emitChange()

	if periodicBootstrap {
		go func() {
			if err := c.bootstrap(ctx, epoch, authority); err != nil {
				c.mu.Lock()
				if epoch == c.sessionEpoch && authority == c.authorityEpoch {
					c.connectionWarning = err.Error()
				}
				c.mu.Unlock()
				c.emitChange()
				return
			}
			c.emitChange()
		}()
	}

	go func() {
		_ = c.FlushReviews(ctx)
	}()
	return nil
}

type bootstrapResponse struct {
	User         *CloudUser       `json:"user"`
	Tasks        []CloudTask      `json:"tasks"`
	Items        []CloudItem      `json:"items"`
	MetaDefaults json.RawMessage  `json:"metaDefaults"`
	Statistics   *CloudStatistics `json:"statistics"`
}

func (c *CloudClient) bootstrap(ctx context.Context, epoch, authority uint64) error {
	c.mu.Lock()
	if c.bootstrapping && c.bootstrapSession == epoch && c.bootstrapAuth == authority {
		c.mu.Unlock()
		return nil
	}
	c.bootstrapSeq++
	mySeq := c.bootstrapSeq
	c.bootstrapping = true
	c.bootstrapSession = epoch
	c.bootstrapAuth = authority
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		if c.bootstrapSeq == mySeq {
			c.bootstrapping = false
		}
		c.mu.Unlock()
	}()

	var data bootstrapResponse
	if err := c.doJSON(ctx, http.MethodGet, "/api/bootstrap", nil, true, &data); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if epoch != c.sessionEpoch || authority != c.authorityEpoch || c.signedOut || c.loggingOut || c.device == nil {
		return nil
	}
	if data.User == nil || data.User.ID != c.device.User.ID {
		return fmt.Errorf("云端任务清单响应无效，将自动重试。")
	}
	c.device.User = *data.User
	c.tasks = data.Tasks
	c.items = data.Items
	c.metaDefaults = data.MetaDefaults
	if data.Statistics != nil {
		c.statistics = data.Statistics
	}
	c.bootstrappedAt = time.Now()
	return nil
}

type authResponse struct {
	Token      string           `json:"token"`
	User       *CloudUser       `json:"user"`
	Statistics *CloudStatistics `json:"statistics"`
}

// Login 使用账号密码登录 MCAP Inspector 云端服务并保存本地凭据
func (c *CloudClient) Login(ctx context.Context, req LoginRequest) error {
	c.mu.Lock()
	if c.device != nil {
		c.mu.Unlock()
		return fmt.Errorf("请先退出当前账号。")
	}
	c.mu.Unlock()

	var resp authResponse
	if err := c.doJSON(ctx, http.MethodPost, "/api/login", req, false, &resp); err != nil {
		return err
	}
	if resp.Token == "" || resp.User == nil {
		return fmt.Errorf("云端登录响应不完整。")
	}

	dev := DeviceCredential{Token: resp.Token, User: *resp.User}
	var restored CloudLocalState
	var restoredStats *CloudStatistics
	if c.store != nil {
		if prevAcct, found, _ := c.store.LoadUploadAccountByID(resp.User.ID); found {
			restored.OwnerID = prevAcct.UserID
			restored.ReviewCount = prevAcct.ReviewCount
			if strings.TrimSpace(prevAcct.StatisticsJSON) != "" {
				var st CloudStatistics
				if json.Unmarshal([]byte(prevAcct.StatisticsJSON), &st) == nil {
					restoredStats = &st
				}
			}
		}
	} else {
		plain, _ := json.Marshal(dev)
		if err := AtomicWriteJSON(filepath.Join(c.stateDir, "device.json"), storedDeviceFile{
			Credential: encodeLocalCredential(plain),
		}); err != nil {
			return err
		}
		acctPath := filepath.Join(c.stateDir, fmt.Sprintf("account-%s.json", resp.User.ID))
		if raw, err := os.ReadFile(acctPath); err == nil {
			_ = json.Unmarshal(raw, &restored)
		}
	}

	c.mu.Lock()
	c.sessionEpoch++
	oldRefreshCancel := c.refreshCancel
	c.lastVerified = time.Time{}
	c.leaseExpiredAt = time.Time{}
	c.leaseGraceExpired = false
	c.bootstrappedAt = time.Time{}
	c.inventorySigs = make(map[string]string)
	c.progressReports = make(map[string]progressThrottleEntry)
	c.signedOut = false
	c.device = &dev
	c.local = restored
	c.local.OwnerID = resp.User.ID
	c.tasksVersion++
	if c.store != nil {
		c.hydrateAccountRowsLocked(resp.User.ID)
	} else {
		c.normalizeLocalMapsLocked()
	}
	c.updateSyncWarningLocked()
	if resp.Statistics != nil {
		c.statistics = resp.Statistics
	} else if restoredStats != nil {
		c.statistics = restoredStats
	}
	c.mu.Unlock()
	if oldRefreshCancel != nil {
		oldRefreshCancel()
	}

	_ = c.persistAccountMeta()
	return c.Refresh(ctx)
}

// Register 注册新账号并自动登录
func (c *CloudClient) Register(ctx context.Context, req RegisterRequest) error {
	c.mu.Lock()
	if c.device != nil {
		c.mu.Unlock()
		return fmt.Errorf("此设备已有账号，请先退出当前账号。")
	}
	c.mu.Unlock()

	var resp authResponse
	if err := c.doJSON(ctx, http.MethodPost, "/api/register", req, false, &resp); err != nil {
		return err
	}
	if resp.Token == "" || resp.User == nil {
		return fmt.Errorf("云端注册响应不完整。")
	}

	dev := DeviceCredential{Token: resp.Token, User: *resp.User}
	if c.store == nil {
		plain, _ := json.Marshal(dev)
		if err := AtomicWriteJSON(filepath.Join(c.stateDir, "device.json"), storedDeviceFile{
			Credential: encodeLocalCredential(plain),
		}); err != nil {
			return err
		}
	}

	c.mu.Lock()
	c.sessionEpoch++
	oldRefreshCancel := c.refreshCancel
	c.lastVerified = time.Time{}
	c.leaseExpiredAt = time.Time{}
	c.leaseGraceExpired = false
	c.bootstrappedAt = time.Time{}
	c.inventorySigs = make(map[string]string)
	c.progressReports = make(map[string]progressThrottleEntry)
	c.signedOut = false
	c.device = &dev
	c.local = CloudLocalState{OwnerID: resp.User.ID}
	c.tasksVersion++
	c.normalizeLocalMapsLocked()
	c.updateSyncWarningLocked()
	c.mu.Unlock()
	if oldRefreshCancel != nil {
		oldRefreshCancel()
	}

	_ = c.persistAccountMeta()
	return c.Refresh(ctx)
}

// Logout 安全退出当前云端账号（备份账号状态并清除本地登录凭据）
func (c *CloudClient) Logout(ctx context.Context) error {
	c.mu.Lock()
	if c.device == nil {
		c.mu.Unlock()
		return nil
	}
	userID := c.device.User.ID
	c.loggingOut = true
	c.mu.Unlock()

	defer func() {
		c.mu.Lock()
		c.loggingOut = false
		c.mu.Unlock()
	}()

	_ = c.FlushReviews(ctx)
	c.mu.Lock()
	pendingN := len(c.local.PendingReviews)
	c.mu.Unlock()
	if pendingN > 0 {
		return fmt.Errorf("仍有 %d 条质检记录尚未同步，请联网后再退出。", pendingN)
	}

	var logoutResp struct {
		Statistics *CloudStatistics `json:"statistics"`
	}
	if err := c.doJSON(ctx, http.MethodPost, "/api/logout", struct{}{}, true, &logoutResp); err != nil {
		return err
	}

	c.mu.Lock()
	if logoutResp.Statistics != nil {
		c.statistics = logoutResp.Statistics
	}
	acctCopy := c.local
	statsCopy := c.statistics
	devCopy := c.device
	c.mu.Unlock()

	if c.store != nil {
		_ = c.store.SaveUploadAccount(buildUploadAccountRecord(devCopy, acctCopy.ReviewCount, statsCopy, false))
		_ = c.store.DeactivateUploadAccount(userID)
	} else {
		_ = AtomicWriteJSON(filepath.Join(c.stateDir, fmt.Sprintf("account-%s.json", userID)), acctCopy)
		_ = os.Remove(filepath.Join(c.stateDir, "device.json"))
	}

	c.mu.Lock()
	c.signedOut = true
	c.sessionEpoch++
	oldRefreshCancel := c.refreshCancel
	c.lastVerified = time.Time{}
	c.leaseExpiredAt = time.Time{}
	c.leaseGraceExpired = false
	c.bootstrappedAt = time.Time{}
	c.inventorySigs = make(map[string]string)
	c.progressReports = make(map[string]progressThrottleEntry)
	c.device = nil
	c.tasks = nil
	c.items = nil
	c.statistics = nil
	c.local = CloudLocalState{}
	c.tasksVersion++
	c.normalizeLocalMapsLocked()
	c.updateSyncWarningLocked()
	c.locked = true
	c.hardLocked = true
	c.online = true
	c.lockReason = "已退出登录，请输入账号和密码。"
	c.mu.Unlock()
	if oldRefreshCancel != nil {
		oldRefreshCancel()
	}

	if c.store == nil {
		_ = c.persistLocalFileFallback()
	}
	c.emitChange()
	return nil
}

// CheckUploadsStatus 批量向云端查询已上传状态与质检记录
func (c *CloudClient) CheckUploadsStatus(ctx context.Context, req UploadStatusRequest) (UploadStatusResponse, error) {
	var resp UploadStatusResponse
	err := c.doJSON(ctx, http.MethodPost, "/api/uploads/status", req, true, &resp)
	return resp, err
}

// AuthorizeUpload 向云端申请单条数据包的 OSS 上传授权与 STS 凭据
func (c *CloudClient) AuthorizeUpload(ctx context.Context, req UploadAuthorizeRequest) (UploadAuthorizeResponse, error) {
	var resp UploadAuthorizeResponse
	err := c.doJSON(ctx, http.MethodPost, "/api/uploads/authorize", req, true, &resp)
	return resp, err
}

// CompleteUpload 通知云端校验并完成上传任务
func (c *CloudClient) CompleteUpload(ctx context.Context, uploadID string, resumed bool) (UploadCompleteResponse, error) {
	body := struct {
		Resume bool `json:"resume,omitempty"`
	}{Resume: resumed}
	var resp UploadCompleteResponse
	route := fmt.Sprintf("/api/uploads/%s/complete", url.PathEscape(uploadID))
	err := c.doJSON(ctx, http.MethodPost, route, body, true, &resp)
	return resp, err
}

// RecoverCloudRecord 当本地缺失或异常时向云端拉取原质检记录用于恢复
func (c *CloudClient) RecoverCloudRecord(ctx context.Context, req RecoverRecordRequest) (RecoverRecordResponse, error) {
	var resp RecoverRecordResponse
	err := c.doJSON(ctx, http.MethodPost, "/api/uploads/recover-record", req, true, &resp)
	return resp, err
}

// AcceptAutomatically 自动验收模式下提交一条合格记录至云端
func (c *CloudClient) AcceptAutomatically(ctx context.Context, rec ReviewSubmission) (CloudReviewRecord, error) {
	rec.Method = "automatic"
	var resp ReviewSubmitResponse
	if err := c.doJSON(ctx, http.MethodPost, "/api/reviews", rec, true, &resp); err != nil {
		return CloudReviewRecord{}, err
	}
	c.mu.Lock()
	if resp.Statistics != nil {
		c.statistics = resp.Statistics
	}
	c.normalizeLocalMapsLocked()
	c.local.Reviews[rec.SourceID] = resp.Review
	delete(c.local.ReviewSyncFailures, rec.SourceID)
	c.removePendingReviewLocked(rec.SourceID)
	c.updateSyncWarningLocked()
	c.mu.Unlock()
	_ = c.persistReviewSynced(rec.SourceID, resp.Review)
	if resp.Statistics != nil {
		_ = c.persistAccountMeta()
	}
	return resp.Review, nil
}

// SyncPackages 按 500 条分批向云端同步本地磁盘目录包清单（基于 SHA-256 去重避免重复上传）
func (c *CloudClient) SyncPackages(ctx context.Context, root string, episodes []EpisodeRow) error {
	if strings.TrimSpace(root) == "" {
		return nil
	}
	c.mu.Lock()
	if c.inventorySyncing || c.locked || c.device == nil {
		c.mu.Unlock()
		return nil
	}
	owner := c.device.User.ID
	c.inventorySyncing = true
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		c.inventorySyncing = false
		c.mu.Unlock()
	}()

	diskSum := sha256.Sum256([]byte(root))
	diskID := hex.EncodeToString(diskSum[:])
	pkgs := make([]SyncPackageItem, 0, len(episodes))
	for _, ep := range episodes {
		pkgs = append(pkgs, SyncPackageItem{
			SourceID:                  strings.ReplaceAll(ep.ID, "\\", "/"),
			FileName:                  ep.FileName,
			Status:                    ep.Status,
			CollectionDurationSeconds: ep.DurationSeconds,
			CollectionStartUnix:       ep.StartTimeUnix,
			CollectionEndUnix:         ep.EndTimeUnix,
		})
	}
	sigPayload, _ := json.Marshal(struct {
		Owner    string            `json:"o"`
		DiskID   string            `json:"d"`
		Packages []SyncPackageItem `json:"p"`
	}{Owner: owner, DiskID: diskID, Packages: pkgs})
	sigSum := sha256.Sum256(sigPayload)
	sig := hex.EncodeToString(sigSum[:])

	c.mu.Lock()
	if c.inventorySigs != nil && c.inventorySigs[diskID] == sig {
		c.mu.Unlock()
		return nil
	}
	c.mu.Unlock()

	for offset := 0; offset < len(pkgs); offset += 500 {
		end := min(offset+500, len(pkgs))
		c.mu.Lock()
		stillValid := !c.locked && c.device != nil && c.device.User.ID == owner
		c.mu.Unlock()
		if !stillValid {
			return nil
		}
		if err := c.doJSON(ctx, http.MethodPost, "/api/packages", SyncPackagesRequest{
			DiskID:   diskID,
			Packages: pkgs[offset:end],
		}, true, nil); err != nil {
			return err
		}
	}

	c.mu.Lock()
	if c.inventorySigs == nil {
		c.inventorySigs = make(map[string]string)
	}
	c.inventorySigs[diskID] = sig
	c.mu.Unlock()
	return nil
}

// doJSONSilent 以静默方式发送展示性上报请求：
// 网络抖动或超时不写入 connectionWarning，也不触发 CheckLease 或锁定状态变更，避免干扰主传输链路。
func (c *CloudClient) doJSONSilent(ctx context.Context, method, route string, reqBody any, authenticated bool) error {
	c.mu.Lock()
	baseURL := c.apiURL
	var token string
	if c.device != nil {
		token = c.device.Token
	}
	ver := c.appVersion
	c.mu.Unlock()

	if baseURL == "" || (authenticated && token == "") {
		return nil
	}

	var bodyReader io.Reader
	if reqBody != nil {
		raw, err := json.Marshal(reqBody)
		if err != nil {
			return err
		}
		bodyReader = bytes.NewReader(raw)
	}

	req, err := http.NewRequestWithContext(ctx, method, baseURL+route, bodyReader)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Cache-Control", "no-store")
	req.Header.Set("X-Client-Version", ver)
	req.Header.Set("X-Client-Platform", clientPlatformHeader())
	req.Header.Set("X-Client-Arch", clientArchHeader())
	if authenticated {
		req.Header.Set("Authorization", "Bearer "+token)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	_ = resp.Body.Close()
	return nil
}

func (c *CloudClient) reportUploadProgressAsync(st UploadTaskState) {
	normID := strings.ReplaceAll(st.ID, "\\", "/")
	if !strings.Contains(normID, "/") || st.UploadID == "" {
		return
	}
	c.mu.Lock()
	if c.locked || c.device == nil {
		c.mu.Unlock()
		return
	}
	interval := c.progressInterval
	if interval <= 0 {
		interval = ProgressReportInterval
	}
	prev, ok := c.progressReports[st.ID]
	if ok && prev.status == st.Status && time.Since(prev.at) < interval {
		c.mu.Unlock()
		return
	}
	c.progressReports[st.ID] = progressThrottleEntry{status: st.Status, at: time.Now()}
	c.mu.Unlock()

	prog := st.Progress
	if prog < 0 {
		prog = 0
	} else if prog > 1 {
		prog = 1
	}
	var errPtr *string
	if st.Error != "" {
		msg := st.Error
		if len([]rune(msg)) > 2048 {
			msg = string([]rune(msg)[:2048])
		}
		errPtr = &msg
	}
	report := UploadProgressReport{
		SourceID:         normID,
		UploadID:         st.UploadID,
		Status:           st.Status,
		Progress:         prog,
		TransferredBytes: st.TransferredBytes,
		TotalBytes:       st.TotalBytes,
		Error:            errPtr,
	}
	select {
	case c.progressSem <- struct{}{}:
	default:
		return
	}
	go func() {
		defer func() { <-c.progressSem }()
		ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
		defer cancel()
		_ = c.doJSONSilent(ctx, http.MethodPost, "/api/uploads/progress", report, true)
	}()
}
