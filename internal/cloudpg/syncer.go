package cloudpg

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"mcap-time/internal/statsdb"
)

// ErrCloudUnavailable 标识当前云端 PostgreSQL 不可达或尚未完成连接初始化
var ErrCloudUnavailable = errors.New("云端数据库暂不可用（不影响本地记录，恢复连接后自动同步）")

// CloudAccountBrief 描述客户端当前登录的云端上传账号摘要
type CloudAccountBrief struct {
	UserID       string // 云端账号 ID
	Username     string // 云端登录用户名
	Supplier     string // 所属供应商名称
	SupplierAbbr string // 供应商缩写
}

// LiveTransferItem 描述单条正在传输数据包的实时进度与速度快照
type LiveTransferItem struct {
	EpisodeID           string  // 单条数据文件夹名（uuid）
	Status              string  // 当前状态（preparing/uploading/verifying）
	Progress            float64 // 传输进度（0..1）
	TransferredBytes    int64   // 已传输字节数
	TotalBytes          int64   // 总字节数
	SpeedBytesPerSecond float64 // 单包实时上传速度（B/s）
	CurrentFile         string  // 当前传输的相对文件名
}

// LiveTransferReport 描述客户端当前上传账号、总速率与在途数据包实时快照
type LiveTransferReport struct {
	Account       CloudAccountBrief  // 当前登录账号摘要
	ActiveUploads int                // 当前在途活跃数据包数
	QueuedUploads int                // 当前排队数据包数
	TotalSpeedBPS float64            // 当前客户端全局总上传速率（B/s）
	Items         []LiveTransferItem // 在途活跃数据包明细列表
}

// ManagerOptions 描述云端 PostgreSQL 同步与查询管理器的具名初始化参数
type ManagerOptions struct {
	Store                *statsdb.Store            // 本地 SQLite 统计与上传存储（必填）
	DSN                  string                    // PostgreSQL 连接串（空时使用内置默认配置）
	AppVersion           string                    // 当前客户端版本号
	LiveTransferProvider func() LiveTransferReport // 可选：采集本机账号与实时上传进度速度的函数
	OnEpisodesSynced     func(episodeIDs []string) // 可选：每批 episodes 同步至云端 PG 并回写本地标记后的通知回调
}

// CloudSyncStatusResponse 描述 /api/cloud-stats/status 接口返回的云端在线与同步积压快照
type CloudSyncStatusResponse struct {
	Online            bool   `json:"online"`            // 当前云端 PG 是否在线可用
	DatabaseLabel     string `json:"databaseLabel"`     // 脱敏后的云端地址标签
	ClientID          string `json:"clientId"`          // 本机稳定客户端 ID
	Hostname          string `json:"hostname"`          // 本机主机名
	LocalIP           string `json:"localIp"`           // 本机局域网 IP
	PendingSyncCount  int    `json:"pendingSyncCount"`  // 本机尚未同步至云端的待推条数
	LastSyncedAt      string `json:"lastSyncedAt"`      // 最近一次成功同步时间（RFC3339）
	LastError         string `json:"lastError"`         // 最近一次连接或同步报错说明
	OnlineClientCount int    `json:"onlineClientCount"` // 云端近 45 秒内在线客户端数量
}

// Manager 协调本地 SQLite 向云端 PostgreSQL 的后台异步增量同步、实时心跳与集中统计查询
type Manager struct {
	ctx        context.Context
	cancel     context.CancelFunc
	store      *statsdb.Store
	dsn        string
	dbLabel    string
	identity         ClientNodeIdentity
	liveGetter       func() LiveTransferReport
	onEpisodesSynced func(episodeIDs []string)

	wakeCh    chan struct{}
	closeOnce sync.Once
	wg        sync.WaitGroup

	mu                  sync.RWMutex
	pool                *pgxpool.Pool
	schemaReady         bool
	online              bool
	consecutiveFailures int
	lastSyncedAt        string
	lastError           string
	onlineClientCount   int

	syncMu sync.Mutex // 保证后台循环与手动 SyncNow 串行推进水位，不并发重复推同批数据
}

// NewManager 创建并启动云端 PostgreSQL 后台异步同步与查询管理器（断网绝不阻塞本地启动）
func NewManager(opts ManagerOptions) *Manager {
	dsn := strings.TrimSpace(opts.DSN)
	if dsn == "" {
		dsn = DefaultDSN()
	}
	ctx, cancel := context.WithCancel(context.Background())
	m := &Manager{
		ctx:        ctx,
		cancel:     cancel,
		store:      opts.Store,
		dsn:        dsn,
		dbLabel:    DatabaseLabel(dsn),
		identity:         ResolveClientIdentity(opts.AppVersion, dsn),
		liveGetter:       opts.LiveTransferProvider,
		onEpisodesSynced: opts.OnEpisodesSynced,
		wakeCh:           make(chan struct{}, 1),
	}
	if m.store != nil {
		m.store.SetOnSyncDirty(m.Wake)
	}
	m.wg.Add(1)
	go m.runLoop()
	return m
}

// Close 优雅停止后台同步协程并释放 PostgreSQL 连接池
func (m *Manager) Close() {
	if m == nil {
		return
	}
	m.closeOnce.Do(func() {
		if m.store != nil {
			m.store.SetOnSyncDirty(nil)
		}
		m.cancel()
		m.wg.Wait()
		m.mu.Lock()
		p := m.pool
		m.pool = nil
		m.online = false
		m.mu.Unlock()
		if p != nil {
			p.Close()
		}
	})
}

// Wake 非阻塞唤醒后台同步协程立即拉取本地 SQLite 新增变更
func (m *Manager) Wake() {
	if m == nil {
		return
	}
	select {
	case m.wakeCh <- struct{}{}:
	default:
	}
}

// Identity 返回当前节点自动采集的身份信息
func (m *Manager) Identity() ClientNodeIdentity {
	if m == nil {
		return ClientNodeIdentity{}
	}
	return m.identity
}

// StatusSnapshot 返回当前云端连接状态、本机身份与待同步积压条数（PG 离线时安全返回 online=false）
func (m *Manager) StatusSnapshot() CloudSyncStatusResponse {
	if m == nil {
		return CloudSyncStatusResponse{}
	}
	pending := 0
	if m.store != nil {
		if cnt, err := m.store.CountPendingSync(); err == nil {
			pending = cnt
		}
	}
	m.mu.RLock()
	resp := CloudSyncStatusResponse{
		Online:            m.online,
		DatabaseLabel:     m.dbLabel,
		ClientID:          m.identity.ClientID,
		Hostname:          m.identity.Hostname,
		LocalIP:           m.identity.LocalIP,
		PendingSyncCount:  pending,
		LastSyncedAt:      m.lastSyncedAt,
		LastError:         m.lastError,
		OnlineClientCount: m.onlineClientCount,
	}
	m.mu.RUnlock()
	return resp
}

// SyncNow 手动触发一次立即连通、补推本地存量/增量变更与节点心跳，并返回最新状态快照
func (m *Manager) SyncNow(ctx context.Context) CloudSyncStatusResponse {
	if m == nil {
		return CloudSyncStatusResponse{}
	}
	syncCtx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()

	if err := m.syncOnce(syncCtx, true); err != nil {
		m.markOffline(err)
	}
	return m.StatusSnapshot()
}

func (m *Manager) runLoop() {
	defer m.wg.Done()

	backoffSteps := []time.Duration{
		3 * time.Second,
		6 * time.Second,
		15 * time.Second,
		30 * time.Second,
	}
	backoffIdx := 0
	lastHeartbeat := time.Time{}
	prevHadActive := false
	prevActiveCount := 0

	// 启动即尝试首次建连、存量回填与心跳上报
	if rep, err := m.syncOnceWithReport(m.ctx, true); err != nil {
		m.markOffline(err)
	} else {
		lastHeartbeat = time.Now()
		prevHadActive = rep.ActiveUploads > 0 || len(rep.Items) > 0
		prevActiveCount = rep.ActiveUploads
	}

	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()

	nextRetryAt := time.Now().Add(backoffSteps[0])

	for {
		select {
		case <-m.ctx.Done():
			return
		case <-m.wakeCh:
			wasOffline := !m.isOnline()
			if wasOffline && time.Now().Before(nextRetryAt) {
				continue
			}
			curRep := m.captureLiveReport()
			curActive := curRep.ActiveUploads > 0 || len(curRep.Items) > 0
			// 离线恢复或活跃上传数量发生跃迁（含从有变无停传/暂停）时，立即补发一次心跳归零或更新速度
			pushHB := wasOffline || curActive != prevHadActive || curRep.ActiveUploads != prevActiveCount
			if rep, err := m.syncOnceWithReport(m.ctx, pushHB); err != nil {
				m.markOffline(err)
				nextRetryAt = time.Now().Add(backoffSteps[backoffIdx])
				if backoffIdx < len(backoffSteps)-1 {
					backoffIdx++
				}
			} else {
				backoffIdx = 0
				nextRetryAt = time.Time{}
				if pushHB {
					lastHeartbeat = time.Now()
					prevHadActive = rep.ActiveUploads > 0 || len(rep.Items) > 0
					prevActiveCount = rep.ActiveUploads
				}
			}
		case <-ticker.C:
			if !m.isOnline() {
				if time.Now().Before(nextRetryAt) {
					continue
				}
				if rep, err := m.syncOnceWithReport(m.ctx, true); err != nil {
					m.markOffline(err)
					nextRetryAt = time.Now().Add(backoffSteps[backoffIdx])
					if backoffIdx < len(backoffSteps)-1 {
						backoffIdx++
					}
					continue
				} else {
					prevHadActive = rep.ActiveUploads > 0 || len(rep.Items) > 0
					prevActiveCount = rep.ActiveUploads
				}
				backoffIdx = 0
				nextRetryAt = time.Time{}
				lastHeartbeat = time.Now()
				continue
			}

			report := m.captureLiveReport()
			hasActive := report.ActiveUploads > 0 || len(report.Items) > 0
			needHeartbeat := hasActive || prevHadActive || report.ActiveUploads != prevActiveCount || time.Since(lastHeartbeat) >= 15*time.Second

			// 定时检查是否有尚未推送的本地变更或需要刷新实时速度/心跳（成功后才更新状态基线）
			if rep, err := m.syncOnceWithReport(m.ctx, needHeartbeat); err != nil {
				if m.recordQueryFailure(err) {
					nextRetryAt = time.Now().Add(backoffSteps[0])
					backoffIdx = 1
				}
			} else if needHeartbeat {
				lastHeartbeat = time.Now()
				prevHadActive = rep.ActiveUploads > 0 || len(rep.Items) > 0
				prevActiveCount = rep.ActiveUploads
			}
		}
	}
}

func (m *Manager) isOnline() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.online && m.pool != nil
}

func (m *Manager) currentPool() (*pgxpool.Pool, error) {
	m.mu.RLock()
	p := m.pool
	online := m.online
	m.mu.RUnlock()
	if p == nil || !online {
		return nil, ErrCloudUnavailable
	}
	return p, nil
}

func (m *Manager) ensurePool(ctx context.Context) (*pgxpool.Pool, error) {
	m.mu.RLock()
	p := m.pool
	ready := m.schemaReady
	m.mu.RUnlock()

	if p != nil && ready {
		return p, nil
	}
	if p == nil {
		newPool, err := NewPool(ctx, m.dsn)
		if err != nil {
			return nil, err
		}
		p = newPool
		m.mu.Lock()
		if m.pool != nil {
			m.pool.Close()
		}
		m.pool = p
		m.mu.Unlock()
	}
	if !ready {
		if err := EnsureSchema(ctx, p); err != nil {
			return nil, err
		}
		m.mu.Lock()
		m.schemaReady = true
		m.mu.Unlock()
	}
	return p, nil
}

const maxTransientPGTimeouts = 3

func (m *Manager) markOffline(err error) {
	errText := ""
	if err != nil {
		errText = err.Error()
	}
	m.mu.Lock()
	m.online = false
	m.consecutiveFailures = maxTransientPGTimeouts
	m.lastError = errText
	m.mu.Unlock()
}

// recordQueryFailure 区分「带宽满载导致的偶发查询超时」与「连接真正断开」：
// 在线状态下遇到 context.DeadlineExceeded 时需连续失败 3 次才熔断为离线，避免 1G 网口打满时误判整个 PG 离线。
// 返回 true 表示当前已进入离线态。
func (m *Manager) recordQueryFailure(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) {
		return !m.isOnline()
	}
	isTimeout := errors.Is(err, context.DeadlineExceeded)
	m.mu.Lock()
	defer m.mu.Unlock()

	if !m.online || !isTimeout {
		m.online = false
		m.consecutiveFailures = maxTransientPGTimeouts
		m.lastError = err.Error()
		return true
	}
	m.consecutiveFailures++
	m.lastError = err.Error()
	if m.consecutiveFailures >= maxTransientPGTimeouts {
		m.online = false
		return true
	}
	return false
}

func (m *Manager) recordQuerySuccess() {
	m.mu.Lock()
	m.consecutiveFailures = 0
	if m.online {
		m.lastError = ""
	}
	m.mu.Unlock()
}

func (m *Manager) markOnline(synced bool, onlineClients int) {
	m.mu.Lock()
	m.online = true
	m.consecutiveFailures = 0
	m.lastError = ""
	if synced {
		m.lastSyncedAt = time.Now().Format(time.RFC3339)
	}
	if onlineClients >= 0 {
		m.onlineClientCount = onlineClients
	}
	m.mu.Unlock()
}

func (m *Manager) captureLiveReport() LiveTransferReport {
	if m.liveGetter == nil {
		return LiveTransferReport{}
	}
	return m.liveGetter()
}

// syncOnce 执行一次完整的连通校验、本地增量批次推送与可选的实时速度/心跳刷新
func (m *Manager) syncOnce(ctx context.Context, pushHeartbeat bool) error {
	_, err := m.syncOnceWithReport(ctx, pushHeartbeat)
	return err
}

func (m *Manager) syncOnceWithReport(ctx context.Context, pushHeartbeat bool) (LiveTransferReport, error) {
	m.syncMu.Lock()
	defer m.syncMu.Unlock()

	pool, err := m.ensurePool(ctx)
	if err != nil {
		return LiveTransferReport{}, err
	}

	report := m.captureLiveReport()
	syncedAny, err := m.flushLocalChanges(ctx, pool, report.Account)
	if err != nil {
		return report, err
	}

	onlineClients := -1
	if pushHeartbeat {
		if err := m.pushHeartbeatAndLiveProgress(ctx, pool, report); err != nil {
			return report, err
		}
		onlineClients = m.queryOnlineClientCount(ctx, pool)
	}
	m.markOnline(syncedAny || pushHeartbeat, onlineClients)
	return report, nil
}

func (m *Manager) queryOnlineClientCount(ctx context.Context, pool *pgxpool.Pool) int {
	qCtx, cancel := context.WithTimeout(ctx, DefaultQueryTimeout)
	defer cancel()
	var cnt int
	if err := pool.QueryRow(qCtx, `
		SELECT COUNT(1)
		FROM mcap_client_nodes
		WHERE last_heartbeat_at >= NOW() - INTERVAL '45 seconds'
	`).Scan(&cnt); err != nil {
		return -1
	}
	return cnt
}

func (m *Manager) pushHeartbeatAndLiveProgress(ctx context.Context, pool *pgxpool.Pool, report LiveTransferReport) error {
	qCtx, cancel := context.WithTimeout(ctx, DefaultQueryTimeout)
	defer cancel()

	batch := &pgx.Batch{}
	batch.Queue(`
		INSERT INTO mcap_client_nodes (
			client_id, hostname, local_ip, os_name, app_version,
			upload_user_id, upload_username, supplier, supplier_abbr,
			active_uploads, queued_uploads, total_speed_bps,
			last_heartbeat_at, first_seen_at, updated_at
		) VALUES (
			$1, $2, $3, $4, $5,
			$6, $7, $8, $9,
			$10, $11, $12,
			NOW(), NOW(), NOW()
		)
		ON CONFLICT (client_id) DO UPDATE SET
			hostname = EXCLUDED.hostname,
			local_ip = EXCLUDED.local_ip,
			os_name = EXCLUDED.os_name,
			app_version = EXCLUDED.app_version,
			upload_user_id = EXCLUDED.upload_user_id,
			upload_username = EXCLUDED.upload_username,
			supplier = EXCLUDED.supplier,
			supplier_abbr = EXCLUDED.supplier_abbr,
			active_uploads = EXCLUDED.active_uploads,
			queued_uploads = EXCLUDED.queued_uploads,
			total_speed_bps = EXCLUDED.total_speed_bps,
			last_heartbeat_at = NOW(),
			updated_at = NOW()
	`, m.identity.ClientID, m.identity.Hostname, m.identity.LocalIP, m.identity.OSName, m.identity.AppVersion,
		report.Account.UserID, report.Account.Username, report.Account.Supplier, report.Account.SupplierAbbr,
		report.ActiveUploads, report.QueuedUploads, report.TotalSpeedBPS)

	for _, item := range report.Items {
		epID := strings.TrimSpace(item.EpisodeID)
		if epID == "" {
			continue
		}
		batch.Queue(`
			UPDATE mcap_episodes
			SET live_status = CASE WHEN uploaded = 1 THEN 'completed' ELSE $2 END,
			    upload_progress = CASE WHEN uploaded = 1 THEN 1::double precision ELSE $3::double precision END,
			    transferred_bytes = CASE WHEN $4::bigint > 0 THEN $4::bigint ELSE transferred_bytes END,
			    upload_total_bytes = CASE WHEN $5::bigint > 0 THEN $5::bigint ELSE upload_total_bytes END,
			    upload_speed_bps = CASE WHEN uploaded = 1 THEN 0::double precision ELSE $6::double precision END,
			    current_upload_file = CASE WHEN uploaded = 1 THEN '' ELSE $7 END,
			    failure_stage = CASE WHEN failure_stage = 'upload' OR uploaded = 1 THEN '' ELSE failure_stage END,
			    failure_reason = CASE WHEN failure_stage = 'upload' OR uploaded = 1 THEN '' ELSE failure_reason END,
			    source_client_id = $8,
			    source_hostname = $9,
			    source_local_ip = $10,
			    source_upload_username = $11,
			    live_updated_at = NOW(),
			    last_seen_at = NOW()
			WHERE episode_id = $1
		`, epID, item.Status, item.Progress, item.TransferredBytes, item.TotalBytes,
			item.SpeedBytesPerSecond, item.CurrentFile,
			m.identity.ClientID, m.identity.Hostname, m.identity.LocalIP, report.Account.Username)
	}

	br := pool.SendBatch(qCtx, batch)
	defer br.Close()
	for i := 0; i < batch.Len(); i++ {
		if _, err := br.Exec(); err != nil {
			return fmt.Errorf("上报云端节点心跳与在途进度失败: %w", err)
		}
	}
	return br.Close()
}

// flushLocalChanges 按本地 SQLite 水位循环分批同步 episodes、status_logs 与 upload_records
func (m *Manager) flushLocalChanges(ctx context.Context, pool *pgxpool.Pool, account CloudAccountBrief) (bool, error) {
	if m.store == nil {
		return false, nil
	}
	syncedAny := false

	// 1. 分批同步 episodes（每次最多 100 条，自动完成存量回填与增量补推）
	epWatermark := m.readWatermark(statsdb.MetaKeySyncedEpisodeSeq)
	for {
		bundles, err := m.store.LoadUnsyncedEpisodes(epWatermark, 100)
		if err != nil {
			return syncedAny, err
		}
		if len(bundles) == 0 {
			break
		}
		if err := m.upsertEpisodeBatch(ctx, pool, bundles, account); err != nil {
			return syncedAny, err
		}
		acks := make([]statsdb.EpisodeSyncAck, 0, len(bundles))
		for _, b := range bundles {
			acks = append(acks, statsdb.EpisodeSyncAck{
				EpisodeID: b.EpisodeID,
				SyncSeq:   b.SyncSeq,
			})
		}
		// 先按批次回写单条 pg_synced_seq/pg_synced 再推进水位，避免故障中断导致水位前进但行标记遗漏
		if err := m.store.MarkEpisodesPGSynced(acks); err != nil {
			return syncedAny, err
		}
		if m.onEpisodesSynced != nil {
			syncedIDs := make([]string, 0, len(acks))
			for _, ack := range acks {
				syncedIDs = append(syncedIDs, ack.EpisodeID)
			}
			m.onEpisodesSynced(syncedIDs)
		}
		epWatermark = bundles[len(bundles)-1].SyncSeq
		if err := m.store.SetMetaValue(statsdb.MetaKeySyncedEpisodeSeq, strconv.FormatInt(epWatermark, 10)); err != nil {
			return syncedAny, err
		}
		syncedAny = true
		if len(bundles) < 100 {
			break
		}
	}

	// 2. 分批同步 episode_status_logs
	logWatermark := m.readWatermark(statsdb.MetaKeySyncedStatusLogID)
	for {
		logs, err := m.store.LoadUnsyncedStatusLogs(logWatermark, 200)
		if err != nil {
			return syncedAny, err
		}
		if len(logs) == 0 {
			break
		}
		if err := m.insertStatusLogBatch(ctx, pool, logs); err != nil {
			return syncedAny, err
		}
		logWatermark = logs[len(logs)-1].LocalLogID
		if err := m.store.SetMetaValue(statsdb.MetaKeySyncedStatusLogID, strconv.FormatInt(logWatermark, 10)); err != nil {
			return syncedAny, err
		}
		syncedAny = true
		if len(logs) < 200 {
			break
		}
	}

	// 3. 分批同步 upload_records
	recWatermark := m.readWatermark(statsdb.MetaKeySyncedUploadRecordSeq)
	for {
		recs, err := m.store.LoadUnsyncedUploadRecords(recWatermark, 100)
		if err != nil {
			return syncedAny, err
		}
		if len(recs) == 0 {
			break
		}
		if err := m.upsertUploadRecordBatch(ctx, pool, recs, account); err != nil {
			return syncedAny, err
		}
		recWatermark = recs[len(recs)-1].SyncSeq
		if err := m.store.SetMetaValue(statsdb.MetaKeySyncedUploadRecordSeq, strconv.FormatInt(recWatermark, 10)); err != nil {
			return syncedAny, err
		}
		syncedAny = true
		if len(recs) < 100 {
			break
		}
	}

	return syncedAny, nil
}

func (m *Manager) readWatermark(key string) int64 {
	raw, err := m.store.GetMetaValue(key)
	if err != nil || strings.TrimSpace(raw) == "" {
		return 0
	}
	v, _ := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
	return v
}

// upsertEpisodeBatch 在单个 PostgreSQL 事务中执行多客户端智能防退化 UPSERT
func (m *Manager) upsertEpisodeBatch(ctx context.Context, pool *pgxpool.Pool, bundles []statsdb.EpisodeSyncBundle, account CloudAccountBrief) error {
	qCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	tx, err := pool.Begin(qCtx)
	if err != nil {
		return fmt.Errorf("开启 PG 同步事务失败: %w", err)
	}
	defer func() { _ = tx.Rollback(qCtx) }()

	batch := &pgx.Batch{}
	for _, b := range bundles {
		liveAt := parseRFC3339OrNow(b.LiveUpdatedAt)
		firstSeenAt := parseRFC3339OrNow(b.FirstSeenAt)
		lastSeenAt := parseRFC3339OrNow(b.LastSeenAt)

		batch.Queue(upsertCloudEpisodeSQL,
			b.EpisodeID, b.RelativePath, b.SourceBucket, b.TaskDir, b.TaskCode, b.SiteCode, b.DirOperatorSuffix,
			b.OperateTime, b.OperateUnixNS, b.OperateDate, b.OperateTimeSource,
			b.OperatorCode, b.OperatorSource, b.MatchedScheduleRule, b.ScheduleWarning,
			b.ScanStatus, b.ScanError, b.PrimaryFinFile, b.FinFileSize, b.FinMtimeNS,
			b.PrimaryTopic, b.PrimaryDurationNS, b.PrimaryFrameCount,
			b.GlobalStartNS, b.GlobalEndNS, b.GlobalDurationNS, b.TotalMessages, b.VideoTopicCount,
			b.QCStatus, b.QCStatusSource, b.HasPassMarker, b.HasFailMarker, b.MarkerWarning,
			b.HasQCRecord, b.HasMetaJSON, b.HasMetaBeforeQC, b.HasMetadataYAML, b.HasUploadReceipt, b.Uploaded,
			b.InspectorID, b.InspectorUsername, b.InspectorSupplier,
			b.CollectorID, b.CollectorUsername, b.CollectorSupplier,
			b.InspectionStartedAt, b.InspectionUpdatedAt, b.InspectionEndedAt,
			b.QCStartTimeUnix, b.QCEndTimeUnix, b.QCStartTimeNS, b.QCEndTimeNS,
			b.QCDurationSeconds, b.QCTimingSource,
			b.MetaTaskID, b.TaskName, b.EnvironmentID, b.SceneName,
			b.MetaOperatorID, b.SourceRecordingID, b.DeviceSN, b.RobotID, b.RobotModel, b.DeviceKitID,
			b.SoftwareBaseline, b.SOPVersion, b.TaskListVersion, b.City, b.StateProvince, b.Country,
			b.UploadStatus, b.UploadID, b.UploadPrefix, b.UploadCompletedAt,
			b.LiveStatus, b.UploadProgress, b.TransferredBytes, b.UploadTotalBytes, b.UploadSpeedBPS,
			b.CurrentUploadFile, b.FailureStage, b.FailureReason,
			m.identity.ClientID, m.identity.Hostname, m.identity.LocalIP, account.Username,
			liveAt, firstSeenAt, lastSeenAt,
		)

		if b.HasMetadataRow {
			batch.Queue(`
				INSERT INTO mcap_episode_metadata (
					episode_id, fin_files_json, qc_incomplete_fields_json, qc_selected_items_json, qc_record_raw,
					task_instruction, task_variation, collection_items_json, versions_json, meta_json_raw,
					upload_final_file, upload_final_size, upload_record_sha256, upload_receipt_raw,
					metadata_parse_error, updated_at
				) VALUES (
					$1, $2, $3, $4, $5,
					$6, $7, $8, $9, $10,
					$11, $12, $13, $14,
					$15, NOW()
				)
				ON CONFLICT (episode_id) DO UPDATE SET
					fin_files_json = CASE WHEN EXCLUDED.fin_files_json NOT IN ('', '[]') THEN EXCLUDED.fin_files_json ELSE mcap_episode_metadata.fin_files_json END,
					qc_incomplete_fields_json = COALESCE(NULLIF(EXCLUDED.qc_incomplete_fields_json, ''), mcap_episode_metadata.qc_incomplete_fields_json),
					qc_selected_items_json = COALESCE(NULLIF(EXCLUDED.qc_selected_items_json, ''), mcap_episode_metadata.qc_selected_items_json),
					qc_record_raw = COALESCE(NULLIF(EXCLUDED.qc_record_raw, ''), mcap_episode_metadata.qc_record_raw),
					task_instruction = COALESCE(NULLIF(EXCLUDED.task_instruction, ''), mcap_episode_metadata.task_instruction),
					task_variation = COALESCE(NULLIF(EXCLUDED.task_variation, ''), mcap_episode_metadata.task_variation),
					collection_items_json = COALESCE(NULLIF(EXCLUDED.collection_items_json, ''), mcap_episode_metadata.collection_items_json),
					versions_json = COALESCE(NULLIF(EXCLUDED.versions_json, ''), mcap_episode_metadata.versions_json),
					meta_json_raw = COALESCE(NULLIF(EXCLUDED.meta_json_raw, ''), mcap_episode_metadata.meta_json_raw),
					upload_final_file = COALESCE(NULLIF(EXCLUDED.upload_final_file, ''), mcap_episode_metadata.upload_final_file),
					upload_final_size = CASE WHEN EXCLUDED.upload_final_size > 0 THEN EXCLUDED.upload_final_size ELSE mcap_episode_metadata.upload_final_size END,
					upload_record_sha256 = COALESCE(NULLIF(EXCLUDED.upload_record_sha256, ''), mcap_episode_metadata.upload_record_sha256),
					upload_receipt_raw = COALESCE(NULLIF(EXCLUDED.upload_receipt_raw, ''), mcap_episode_metadata.upload_receipt_raw),
					metadata_parse_error = EXCLUDED.metadata_parse_error,
					updated_at = NOW()
			`, b.EpisodeID, b.FinFilesJSON, b.QCIncompleteFieldsJSON, b.QCSelectedItemsJSON, b.QCRecordRaw,
				b.TaskInstruction, b.TaskVariation, b.CollectionItemsJSON, b.VersionsJSON, b.MetaJSONRaw,
				b.UploadFinalFile, b.UploadFinalSize, b.UploadRecordSHA256, b.UploadReceiptRaw,
				b.MetadataParseError)
		}

		// 仅当本次携带精确视频 Topic 列表时刷新云端视频通道明细，绝不因粗略上传条目清空已有明细
		if len(b.VideoTopics) > 0 && b.PrimaryTopic != "" && b.PrimaryTopic != "upload_global" && b.PrimaryTopic != "manual_review_global" {
			batch.Queue(`DELETE FROM mcap_episode_video_topics WHERE episode_id = $1`, b.EpisodeID)
			for _, vt := range b.VideoTopics {
				isPrim := 0
				if vt.IsPrimary {
					isPrim = 1
				}
				batch.Queue(`
					INSERT INTO mcap_episode_video_topics (
						episode_id, topic, channel_id, schema_name, first_frame_ns, end_frame_ns, duration_ns, frame_count, is_primary
					) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
					ON CONFLICT (episode_id, topic) DO UPDATE SET
						channel_id = EXCLUDED.channel_id,
						schema_name = EXCLUDED.schema_name,
						first_frame_ns = EXCLUDED.first_frame_ns,
						end_frame_ns = EXCLUDED.end_frame_ns,
						duration_ns = EXCLUDED.duration_ns,
						frame_count = EXCLUDED.frame_count,
						is_primary = EXCLUDED.is_primary
				`, b.EpisodeID, vt.Topic, int(vt.ChannelID), vt.SchemaName,
					int64(vt.FirstFrameNS), int64(vt.EndFrameNS), int64(vt.DurationNS), int64(vt.FrameCount), isPrim)
			}
		}
	}

	br := tx.SendBatch(qCtx, batch)
	for i := 0; i < batch.Len(); i++ {
		if _, err := br.Exec(); err != nil {
			_ = br.Close()
			return fmt.Errorf("同步 mcap_episodes 批次失败: %w", err)
		}
	}
	if err := br.Close(); err != nil {
		return fmt.Errorf("关闭 mcap_episodes 批次失败: %w", err)
	}
	return tx.Commit(qCtx)
}

func (m *Manager) insertStatusLogBatch(ctx context.Context, pool *pgxpool.Pool, logs []statsdb.StatusLogSyncRow) error {
	qCtx, cancel := context.WithTimeout(ctx, DefaultQueryTimeout)
	defer cancel()

	batch := &pgx.Batch{}
	for _, item := range logs {
		batch.Queue(`
			INSERT INTO mcap_episode_status_logs (
				client_id, local_log_id, episode_id,
				old_qc_status, new_qc_status, old_operator_code, new_operator_code,
				old_relative_path, new_relative_path, changed_at, synced_at
			) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, NOW())
			ON CONFLICT (client_id, local_log_id) DO NOTHING
		`, m.identity.ClientID, item.LocalLogID, item.EpisodeID,
			item.OldQCStatus, item.NewQCStatus, item.OldOperatorCode, item.NewOperatorCode,
			item.OldRelativePath, item.NewRelativePath, item.ChangedAt)
	}
	br := pool.SendBatch(qCtx, batch)
	defer br.Close()
	for i := 0; i < batch.Len(); i++ {
		if _, err := br.Exec(); err != nil {
			return fmt.Errorf("同步 mcap_episode_status_logs 失败: %w", err)
		}
	}
	return br.Close()
}

func (m *Manager) upsertUploadRecordBatch(ctx context.Context, pool *pgxpool.Pool, recs []statsdb.UploadRecordSyncRow, account CloudAccountBrief) error {
	qCtx, cancel := context.WithTimeout(ctx, DefaultQueryTimeout)
	defer cancel()

	batch := &pgx.Batch{}
	for _, r := range recs {
		resumed := 0
		if r.Resumed {
			resumed = 1
		}
		batch.Queue(`
			INSERT INTO mcap_upload_records (
				source_id, upload_id, episode_id, task_dir,
				client_id, hostname, local_ip,
				user_id, username, review_id,
				bucket, region, endpoint, prefix, status, resumed,
				file_count, total_bytes, duration_seconds, elapsed_ms,
				meta_json, qc_record_json, manifest_json, receipt_json, error_message,
				started_at, completed_at, updated_at
			) VALUES (
				$1, $2, $3, $4,
				$5, $6, $7,
				$8, $9, $10,
				$11, $12, $13, $14, $15, $16,
				$17, $18, $19, $20,
				$21, $22, $23, $24, $25,
				$26, $27, NOW()
			)
			ON CONFLICT (source_id, upload_id) DO UPDATE SET
				episode_id = EXCLUDED.episode_id,
				task_dir = COALESCE(NULLIF(EXCLUDED.task_dir, ''), mcap_upload_records.task_dir),
				client_id = EXCLUDED.client_id,
				hostname = EXCLUDED.hostname,
				local_ip = EXCLUDED.local_ip,
				user_id = COALESCE(NULLIF(EXCLUDED.user_id, ''), mcap_upload_records.user_id),
				username = COALESCE(NULLIF(EXCLUDED.username, ''), mcap_upload_records.username),
				review_id = COALESCE(NULLIF(EXCLUDED.review_id, ''), mcap_upload_records.review_id),
				bucket = COALESCE(NULLIF(EXCLUDED.bucket, ''), mcap_upload_records.bucket),
				region = COALESCE(NULLIF(EXCLUDED.region, ''), mcap_upload_records.region),
				endpoint = COALESCE(NULLIF(EXCLUDED.endpoint, ''), mcap_upload_records.endpoint),
				prefix = COALESCE(NULLIF(EXCLUDED.prefix, ''), mcap_upload_records.prefix),
				status = EXCLUDED.status,
				resumed = EXCLUDED.resumed,
				file_count = CASE WHEN EXCLUDED.file_count > 0 THEN EXCLUDED.file_count ELSE mcap_upload_records.file_count END,
				total_bytes = CASE WHEN EXCLUDED.total_bytes > 0 THEN EXCLUDED.total_bytes ELSE mcap_upload_records.total_bytes END,
				duration_seconds = CASE WHEN EXCLUDED.duration_seconds > 0 THEN EXCLUDED.duration_seconds ELSE mcap_upload_records.duration_seconds END,
				elapsed_ms = CASE WHEN EXCLUDED.elapsed_ms > 0 THEN EXCLUDED.elapsed_ms ELSE mcap_upload_records.elapsed_ms END,
				meta_json = COALESCE(NULLIF(EXCLUDED.meta_json, ''), mcap_upload_records.meta_json),
				qc_record_json = COALESCE(NULLIF(EXCLUDED.qc_record_json, ''), mcap_upload_records.qc_record_json),
				manifest_json = COALESCE(NULLIF(EXCLUDED.manifest_json, ''), mcap_upload_records.manifest_json),
				receipt_json = COALESCE(NULLIF(EXCLUDED.receipt_json, ''), mcap_upload_records.receipt_json),
				error_message = EXCLUDED.error_message,
				completed_at = COALESCE(NULLIF(EXCLUDED.completed_at, ''), mcap_upload_records.completed_at),
				updated_at = NOW()
		`, r.SourceID, r.UploadID, r.EpisodeID, r.TaskDir,
			m.identity.ClientID, m.identity.Hostname, m.identity.LocalIP,
			r.UserID, account.Username, r.ReviewID,
			r.Bucket, r.Region, r.Endpoint, r.Prefix, r.Status, resumed,
			r.FileCount, r.TotalBytes, r.DurationSeconds, r.ElapsedMS,
			r.MetaJSON, r.QCRecordJSON, r.ManifestJSON, r.ReceiptJSON, r.ErrorMessage,
			r.StartedAt, r.CompletedAt)
	}
	br := pool.SendBatch(qCtx, batch)
	defer br.Close()
	for i := 0; i < batch.Len(); i++ {
		if _, err := br.Exec(); err != nil {
			return fmt.Errorf("同步 mcap_upload_records 失败: %w", err)
		}
	}
	return br.Close()
}

func parseRFC3339OrNow(raw string) time.Time {
	trimmed := strings.TrimSpace(raw)
	if trimmed != "" {
		for _, layout := range []string{time.RFC3339Nano, time.RFC3339} {
			if t, err := time.Parse(layout, trimmed); err == nil {
				return t
			}
		}
	}
	return time.Now()
}

// upsertCloudEpisodeSQL 定义 mcap_episodes 多客户端防退化合并 UPSERT 语句
const upsertCloudEpisodeSQL = `
INSERT INTO mcap_episodes (
	episode_id, relative_path, source_bucket, task_dir, task_code, site_code, dir_operator_suffix,
	operate_time, operate_unix_ns, operate_date, operate_time_source,
	operator_code, operator_source, matched_schedule_rule, schedule_warning,
	scan_status, scan_error, primary_fin_file, fin_file_size, fin_mtime_ns,
	primary_topic, primary_duration_ns, primary_frame_count,
	global_start_ns, global_end_ns, global_duration_ns, total_messages, video_topic_count,
	qc_status, qc_status_source, has_pass_marker, has_fail_marker, marker_warning,
	has_qc_record, has_meta_json, has_meta_before_qc, has_metadata_yaml, has_upload_receipt, uploaded,
	inspector_id, inspector_username, inspector_supplier,
	collector_id, collector_username, collector_supplier,
	inspection_started_at, inspection_updated_at, inspection_ended_at,
	qc_start_time_unix, qc_end_time_unix, qc_start_time_ns, qc_end_time_ns,
	qc_duration_seconds, qc_timing_source,
	meta_task_id, task_name, environment_id, scene_name,
	meta_operator_id, source_recording_id, device_sn, robot_id, robot_model, device_kit_id,
	software_baseline, sop_version, task_list_version, city, state_province, country,
	upload_status, upload_id, upload_prefix, upload_completed_at,
	live_status, upload_progress, transferred_bytes, upload_total_bytes, upload_speed_bps,
	current_upload_file, failure_stage, failure_reason,
	source_client_id, source_hostname, source_local_ip, source_upload_username,
	live_updated_at, first_seen_at, last_seen_at
) VALUES (
	$1, $2, $3, $4, $5, $6, $7,
	$8, $9, $10, $11,
	$12, $13, $14, $15,
	$16, $17, $18, $19, $20,
	$21, $22, $23,
	$24, $25, $26, $27, $28,
	$29, $30, $31, $32, $33,
	$34, $35, $36, $37, $38, $39,
	$40, $41, $42,
	$43, $44, $45,
	$46, $47, $48,
	$49, $50, $51, $52,
	$53, $54,
	$55, $56, $57, $58,
	$59, $60, $61, $62, $63, $64,
	$65, $66, $67, $68, $69, $70,
	$71, $72, $73, $74,
	$75, $76, $77, $78, $79,
	$80, $81, $82,
	$83, $84, $85, $86,
	$87, $88, $89
)
ON CONFLICT (episode_id) DO UPDATE SET
	relative_path = COALESCE(NULLIF(EXCLUDED.relative_path, ''), mcap_episodes.relative_path),
	source_bucket = COALESCE(NULLIF(EXCLUDED.source_bucket, ''), mcap_episodes.source_bucket),
	task_dir = COALESCE(NULLIF(EXCLUDED.task_dir, ''), mcap_episodes.task_dir),
	task_code = COALESCE(NULLIF(EXCLUDED.task_code, ''), mcap_episodes.task_code),
	site_code = COALESCE(NULLIF(EXCLUDED.site_code, ''), mcap_episodes.site_code),
	dir_operator_suffix = COALESCE(NULLIF(EXCLUDED.dir_operator_suffix, ''), mcap_episodes.dir_operator_suffix),
	operate_time = COALESCE(NULLIF(EXCLUDED.operate_time, ''), mcap_episodes.operate_time),
	operate_unix_ns = CASE WHEN EXCLUDED.operate_unix_ns > 0 THEN EXCLUDED.operate_unix_ns ELSE mcap_episodes.operate_unix_ns END,
	operate_date = COALESCE(NULLIF(EXCLUDED.operate_date, ''), mcap_episodes.operate_date),
	operate_time_source = COALESCE(NULLIF(EXCLUDED.operate_time_source, ''), mcap_episodes.operate_time_source),
	operator_code = CASE
		WHEN (EXCLUDED.operator_code = '' OR EXCLUDED.operator_code = '未分配')
		     AND mcap_episodes.operator_code NOT IN ('', '未分配')
		THEN mcap_episodes.operator_code
		WHEN mcap_episodes.operator_source IN ('disk_schedule', 'db_schedule')
		     AND EXCLUDED.operator_source NOT IN ('disk_schedule', 'db_schedule')
		THEN mcap_episodes.operator_code
		ELSE EXCLUDED.operator_code
	END,
	operator_source = CASE
		WHEN (EXCLUDED.operator_code = '' OR EXCLUDED.operator_code = '未分配')
		     AND mcap_episodes.operator_code NOT IN ('', '未分配')
		THEN mcap_episodes.operator_source
		WHEN mcap_episodes.operator_source IN ('disk_schedule', 'db_schedule')
		     AND EXCLUDED.operator_source NOT IN ('disk_schedule', 'db_schedule')
		THEN mcap_episodes.operator_source
		ELSE EXCLUDED.operator_source
	END,
	matched_schedule_rule = COALESCE(NULLIF(EXCLUDED.matched_schedule_rule, ''), mcap_episodes.matched_schedule_rule),
	schedule_warning = EXCLUDED.schedule_warning,
	scan_status = CASE
		WHEN mcap_episodes.primary_topic NOT IN ('', 'upload_global', 'manual_review_global') AND mcap_episodes.primary_duration_ns > 0
		     AND EXCLUDED.primary_topic IN ('', 'upload_global', 'manual_review_global')
		THEN mcap_episodes.scan_status
		ELSE EXCLUDED.scan_status
	END,
	scan_error = CASE
		WHEN mcap_episodes.primary_topic NOT IN ('', 'upload_global', 'manual_review_global') AND mcap_episodes.primary_duration_ns > 0
		     AND EXCLUDED.primary_topic IN ('', 'upload_global', 'manual_review_global')
		THEN mcap_episodes.scan_error
		ELSE EXCLUDED.scan_error
	END,
	primary_fin_file = COALESCE(NULLIF(EXCLUDED.primary_fin_file, ''), mcap_episodes.primary_fin_file),
	fin_file_size = CASE WHEN EXCLUDED.fin_file_size > 0 THEN EXCLUDED.fin_file_size ELSE mcap_episodes.fin_file_size END,
	fin_mtime_ns = CASE WHEN EXCLUDED.fin_mtime_ns > 0 THEN EXCLUDED.fin_mtime_ns ELSE mcap_episodes.fin_mtime_ns END,
	primary_topic = CASE
		WHEN mcap_episodes.primary_topic NOT IN ('', 'upload_global', 'manual_review_global') AND mcap_episodes.primary_duration_ns > 0
		     AND EXCLUDED.primary_topic IN ('', 'upload_global', 'manual_review_global')
		THEN mcap_episodes.primary_topic
		ELSE EXCLUDED.primary_topic
	END,
	primary_duration_ns = CASE
		WHEN mcap_episodes.primary_topic NOT IN ('', 'upload_global', 'manual_review_global') AND mcap_episodes.primary_duration_ns > 0
		     AND EXCLUDED.primary_topic IN ('', 'upload_global', 'manual_review_global')
		THEN mcap_episodes.primary_duration_ns
		WHEN EXCLUDED.primary_duration_ns > 0
		THEN EXCLUDED.primary_duration_ns
		ELSE mcap_episodes.primary_duration_ns
	END,
	primary_frame_count = CASE
		WHEN mcap_episodes.primary_topic NOT IN ('', 'upload_global', 'manual_review_global') AND mcap_episodes.primary_duration_ns > 0
		     AND EXCLUDED.primary_topic IN ('', 'upload_global', 'manual_review_global')
		THEN mcap_episodes.primary_frame_count
		ELSE EXCLUDED.primary_frame_count
	END,
	global_start_ns = CASE WHEN EXCLUDED.global_start_ns > 0 THEN EXCLUDED.global_start_ns ELSE mcap_episodes.global_start_ns END,
	global_end_ns = CASE WHEN EXCLUDED.global_end_ns > 0 THEN EXCLUDED.global_end_ns ELSE mcap_episodes.global_end_ns END,
	global_duration_ns = CASE WHEN EXCLUDED.global_duration_ns > 0 THEN EXCLUDED.global_duration_ns ELSE mcap_episodes.global_duration_ns END,
	total_messages = CASE WHEN EXCLUDED.total_messages > 0 THEN EXCLUDED.total_messages ELSE mcap_episodes.total_messages END,
	video_topic_count = CASE
		WHEN mcap_episodes.primary_topic NOT IN ('', 'upload_global', 'manual_review_global') AND mcap_episodes.primary_duration_ns > 0
		     AND EXCLUDED.primary_topic IN ('', 'upload_global', 'manual_review_global')
		THEN mcap_episodes.video_topic_count
		ELSE EXCLUDED.video_topic_count
	END,
	qc_status = EXCLUDED.qc_status,
	qc_status_source = COALESCE(NULLIF(EXCLUDED.qc_status_source, ''), mcap_episodes.qc_status_source),
	has_pass_marker = EXCLUDED.has_pass_marker,
	has_fail_marker = EXCLUDED.has_fail_marker,
	marker_warning = EXCLUDED.marker_warning,
	has_qc_record = GREATEST(mcap_episodes.has_qc_record, EXCLUDED.has_qc_record),
	has_meta_json = GREATEST(mcap_episodes.has_meta_json, EXCLUDED.has_meta_json),
	has_meta_before_qc = GREATEST(mcap_episodes.has_meta_before_qc, EXCLUDED.has_meta_before_qc),
	has_metadata_yaml = GREATEST(mcap_episodes.has_metadata_yaml, EXCLUDED.has_metadata_yaml),
	has_upload_receipt = GREATEST(mcap_episodes.has_upload_receipt, EXCLUDED.has_upload_receipt),
	uploaded = CASE
		WHEN mcap_episodes.uploaded = 1 THEN 1
		ELSE EXCLUDED.uploaded
	END,
	inspector_id = COALESCE(NULLIF(EXCLUDED.inspector_id, ''), mcap_episodes.inspector_id),
	inspector_username = COALESCE(NULLIF(EXCLUDED.inspector_username, ''), mcap_episodes.inspector_username),
	inspector_supplier = COALESCE(NULLIF(EXCLUDED.inspector_supplier, ''), mcap_episodes.inspector_supplier),
	collector_id = COALESCE(NULLIF(EXCLUDED.collector_id, ''), mcap_episodes.collector_id),
	collector_username = COALESCE(NULLIF(EXCLUDED.collector_username, ''), mcap_episodes.collector_username),
	collector_supplier = COALESCE(NULLIF(EXCLUDED.collector_supplier, ''), mcap_episodes.collector_supplier),
	inspection_started_at = COALESCE(NULLIF(EXCLUDED.inspection_started_at, ''), mcap_episodes.inspection_started_at),
	inspection_updated_at = COALESCE(NULLIF(EXCLUDED.inspection_updated_at, ''), mcap_episodes.inspection_updated_at),
	inspection_ended_at = CASE
		WHEN EXCLUDED.qc_status = 'pending' THEN ''
		ELSE COALESCE(NULLIF(EXCLUDED.inspection_ended_at, ''), mcap_episodes.inspection_ended_at)
	END,
	qc_start_time_unix = COALESCE(NULLIF(EXCLUDED.qc_start_time_unix, ''), mcap_episodes.qc_start_time_unix),
	qc_end_time_unix = COALESCE(NULLIF(EXCLUDED.qc_end_time_unix, ''), mcap_episodes.qc_end_time_unix),
	qc_start_time_ns = COALESCE(NULLIF(EXCLUDED.qc_start_time_ns, ''), mcap_episodes.qc_start_time_ns),
	qc_end_time_ns = COALESCE(NULLIF(EXCLUDED.qc_end_time_ns, ''), mcap_episodes.qc_end_time_ns),
	qc_duration_seconds = CASE WHEN EXCLUDED.qc_duration_seconds > 0 THEN EXCLUDED.qc_duration_seconds ELSE mcap_episodes.qc_duration_seconds END,
	qc_timing_source = COALESCE(NULLIF(EXCLUDED.qc_timing_source, ''), mcap_episodes.qc_timing_source),
	meta_task_id = COALESCE(NULLIF(EXCLUDED.meta_task_id, ''), mcap_episodes.meta_task_id),
	task_name = COALESCE(NULLIF(EXCLUDED.task_name, ''), mcap_episodes.task_name),
	environment_id = COALESCE(NULLIF(EXCLUDED.environment_id, ''), mcap_episodes.environment_id),
	scene_name = COALESCE(NULLIF(EXCLUDED.scene_name, ''), mcap_episodes.scene_name),
	meta_operator_id = COALESCE(NULLIF(EXCLUDED.meta_operator_id, ''), mcap_episodes.meta_operator_id),
	source_recording_id = COALESCE(NULLIF(EXCLUDED.source_recording_id, ''), mcap_episodes.source_recording_id),
	device_sn = COALESCE(NULLIF(EXCLUDED.device_sn, ''), mcap_episodes.device_sn),
	robot_id = COALESCE(NULLIF(EXCLUDED.robot_id, ''), mcap_episodes.robot_id),
	robot_model = COALESCE(NULLIF(EXCLUDED.robot_model, ''), mcap_episodes.robot_model),
	device_kit_id = COALESCE(NULLIF(EXCLUDED.device_kit_id, ''), mcap_episodes.device_kit_id),
	software_baseline = COALESCE(NULLIF(EXCLUDED.software_baseline, ''), mcap_episodes.software_baseline),
	sop_version = COALESCE(NULLIF(EXCLUDED.sop_version, ''), mcap_episodes.sop_version),
	task_list_version = COALESCE(NULLIF(EXCLUDED.task_list_version, ''), mcap_episodes.task_list_version),
	city = COALESCE(NULLIF(EXCLUDED.city, ''), mcap_episodes.city),
	state_province = COALESCE(NULLIF(EXCLUDED.state_province, ''), mcap_episodes.state_province),
	country = COALESCE(NULLIF(EXCLUDED.country, ''), mcap_episodes.country),
	upload_status = CASE
		WHEN mcap_episodes.uploaded = 1 AND EXCLUDED.uploaded = 0 THEN mcap_episodes.upload_status
		ELSE COALESCE(NULLIF(EXCLUDED.upload_status, ''), mcap_episodes.upload_status)
	END,
	upload_id = CASE
		WHEN mcap_episodes.uploaded = 1 AND EXCLUDED.uploaded = 0 THEN mcap_episodes.upload_id
		ELSE COALESCE(NULLIF(EXCLUDED.upload_id, ''), mcap_episodes.upload_id)
	END,
	upload_prefix = CASE
		WHEN mcap_episodes.uploaded = 1 AND EXCLUDED.uploaded = 0 THEN mcap_episodes.upload_prefix
		ELSE COALESCE(NULLIF(EXCLUDED.upload_prefix, ''), mcap_episodes.upload_prefix)
	END,
	upload_completed_at = CASE
		WHEN mcap_episodes.uploaded = 1 AND EXCLUDED.uploaded = 0 THEN mcap_episodes.upload_completed_at
		ELSE COALESCE(NULLIF(EXCLUDED.upload_completed_at, ''), mcap_episodes.upload_completed_at)
	END,
	live_status = CASE
		WHEN mcap_episodes.uploaded = 1 AND EXCLUDED.uploaded = 0 THEN 'completed'
		ELSE EXCLUDED.live_status
	END,
	upload_progress = CASE
		WHEN mcap_episodes.uploaded = 1 THEN 1
		ELSE EXCLUDED.upload_progress
	END,
	transferred_bytes = CASE
		WHEN EXCLUDED.transferred_bytes > 0 OR EXCLUDED.live_status IN ('idle', 'completed') THEN EXCLUDED.transferred_bytes
		ELSE mcap_episodes.transferred_bytes
	END,
	upload_total_bytes = CASE
		WHEN EXCLUDED.upload_total_bytes > 0 THEN EXCLUDED.upload_total_bytes
		ELSE mcap_episodes.upload_total_bytes
	END,
	upload_speed_bps = CASE
		WHEN mcap_episodes.uploaded = 1 THEN 0
		ELSE EXCLUDED.upload_speed_bps
	END,
	current_upload_file = CASE
		WHEN mcap_episodes.uploaded = 1 THEN ''
		ELSE EXCLUDED.current_upload_file
	END,
	failure_stage = CASE
		WHEN mcap_episodes.uploaded = 1 OR EXCLUDED.uploaded = 1 THEN ''
		ELSE EXCLUDED.failure_stage
	END,
	failure_reason = CASE
		WHEN mcap_episodes.uploaded = 1 OR EXCLUDED.uploaded = 1 THEN ''
		ELSE EXCLUDED.failure_reason
	END,
	source_client_id = EXCLUDED.source_client_id,
	source_hostname = EXCLUDED.source_hostname,
	source_local_ip = EXCLUDED.source_local_ip,
	source_upload_username = COALESCE(NULLIF(EXCLUDED.source_upload_username, ''), mcap_episodes.source_upload_username),
	live_updated_at = GREATEST(mcap_episodes.live_updated_at, EXCLUDED.live_updated_at),
	last_seen_at = NOW()
`
