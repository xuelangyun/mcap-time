package netdisk

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

type wsEnvelope struct {
	EventType string          `json:"EventType"`
	Detail    json.RawMessage `json:"Detail"`
}

type wsFileDetail struct {
	Filename   string `json:"Filename"`
	FileType   int    `json:"FileType"`
	Speed      int64  `json:"Speed"`
	SpeedType  string `json:"SpeedType"`
	Progress   int    `json:"Progress"`
	TaskStatus string `json:"TaskStatus"`
	FinishedAt int64  `json:"FinishedAt"`
}

type wsFileMessageDetail struct {
	LocalRootPath       string       `json:"LocalRootPath"`
	Message             string       `json:"Message"`
	MessageV2           string       `json:"MessageV2"`
	Progress            int          `json:"Progress"`
	TotalFileNumber     int64        `json:"TotalFileNumber"`
	TotalFileSize       int64        `json:"TotalFileSize"`
	FinishedFileNumber  int64        `json:"FinishedFileNumber"`
	FinishedFileSize    int64        `json:"FinishedFileSize"`
	FolderUploadSpeed   int64        `json:"FolderUploadSpeed"`
	FolderDownloadSpeed int64        `json:"FolderDownloadSpeed"`
	FileDetail          wsFileDetail `json:"FileDetail"`
}

type liveFolderState struct {
	uploadSpeed             int64
	downloadSpeed           int64
	totalFiles              int64
	finishedFiles           int64
	totalBytes              int64
	finishedBytes           int64
	progress                int
	message                 string
	messageV2               string
	folderStatus            string
	folderMsg               string
	lastEventType           string
	lastEventAt             time.Time
	lastFile                string
	lastFileStatus          string
	lastFileSpeedType       string
	lastFileProgress        int
	lastFileSpeed           int64
	lastProgressLogAt       time.Time
	lastLoggedFinishedFiles int64
	updatedAt               time.Time
	activeFiles             map[string]ActiveFileItem
}

type etaSpeedSample struct {
	at    time.Time
	speed int64
}

// SSEMessage 表示向浏览器推送的单条网盘 SSE 事件
type SSEMessage struct {
	Event string
	Data  []byte
}

// HubMeta 描述附加到实时快照上的配置、账号与自动分配队列摘要
type HubMeta struct {
	RouteMode          string
	EffectiveRouteMode string
	IntranetLease      IntranetLeaseStatus
	ActiveAccount      string
	ActiveEndpoint     string
	AutoDestLabel      string
	AutoUploadAfterOSS bool
	HashDedupEnabled   bool
	HashCacheCount     int64
	AssignedSummary    AssignedSummary
	AssignedItems      []AssignedEpisodeItem
}

// HubMetaProvider 提供附加到快照上的路由模式、当前账号及自动分配队列摘要
type HubMetaProvider func() HubMeta

// Hub 聚合守护进程 WebSocket 实时事件与低频 HTTP 轮询，提供纯内存 SSE 状态流（无订阅者时零轮询低开销）
type Hub struct {
	client          *DaemonClient
	manager         *DaemonManager
	metaProvider    HubMetaProvider
	onFoldersUpdate func([]FolderProgress)
	onFileCompleted func(localRootPath, filename string)

	mu           sync.RWMutex
	uploadOnly   bool
	snapshot     Snapshot
	wsConnected  bool
	wsEverConn   bool
	liveFolders  map[string]*liveFolderState
	speedHistory []SpeedPoint
	etaSamples   []etaSpeedSample // 30 秒时间加权平滑上传速率窗口（用于估算预计剩余时间与预计完成时刻）
	recentEvents []WSEvent
	subs         map[int]chan SSEMessage
	nextSubID    int

	logBuf                []string
	logSeq                int64
	lastWSEventAt         time.Time
	lastNonHBEventAt      time.Time
	lastNonHBEventType    string
	lastNonHBEventSummary string
	wsErrorSeen           map[string]time.Time
	folderStalls          map[string]*folderStallTrack
	stallThreshold        time.Duration
	stallRepeatInterval   time.Duration

	cachedReachable bool
	cachedInit      bool
	cachedStatus    string
	cachedFolders   []FolderInfo
	cachedUpRun     FileListData
	cachedUpDone    FileListData
	cachedDownRun   FileListData
	cachedDownDone  FileListData
	lastPingAt      time.Time
	lastFolderAt    time.Time
	lastQueueAt     time.Time
	queueDirty      bool

	refreshCh chan struct{}
	wsCancel  context.CancelFunc
	wsMu      sync.Mutex
}

// NewHub 初始化网盘实时监控中心
func NewHub(client *DaemonClient, manager *DaemonManager, metaProvider HubMetaProvider) *Hub {
	return &Hub{
		client:         client,
		manager:        manager,
		metaProvider:   metaProvider,
		uploadOnly:     true,
		liveFolders:         make(map[string]*liveFolderState),
		speedHistory:        make([]SpeedPoint, 0, 64),
		recentEvents:        make([]WSEvent, 0, 80),
		subs:                make(map[int]chan SSEMessage),
		logBuf:              make([]string, 0, defaultNetdiskLogMaxLines),
		wsErrorSeen:         make(map[string]time.Time),
		folderStalls:        make(map[string]*folderStallTrack),
		stallThreshold:      defaultStallThreshold,
		stallRepeatInterval: defaultStallRepeatInterval,
		cachedFolders:  []FolderInfo{},
		cachedUpRun:    FileListData{TaskList: []TransferTask{}},
		cachedUpDone:   FileListData{TaskList: []TransferTask{}},
		cachedDownRun:  FileListData{TaskList: []TransferTask{}},
		cachedDownDone: FileListData{TaskList: []TransferTask{}},
		queueDirty:     true,
		refreshCh:      make(chan struct{}, 1),
		snapshot: Snapshot{
			UploadRouteMode: "public",
			Folders:         []FolderProgress{},
			SpeedHistory:    []SpeedPoint{},
			RecentEvents:    []WSEvent{},
			UploadRunning:   FileListData{TaskList: []TransferTask{}},
			UploadSuccess:   FileListData{TaskList: []TransferTask{}},
			DownloadRunning: FileListData{TaskList: []TransferTask{}},
			DownloadSuccess: FileListData{TaskList: []TransferTask{}},
		},
	}
}

// SetOnFoldersUpdate 注册目录进度快照刷新回调（用于检测同步完成并持久化文件哈希）
func (h *Hub) SetOnFoldersUpdate(fn func([]FolderProgress)) {
	h.mu.Lock()
	h.onFoldersUpdate = fn
	h.mu.Unlock()
}

// SetOnFileCompleted 注册单文件同步成功回调（用于列表单行实时跃迁至「已上传」）
func (h *Hub) SetOnFileCompleted(fn func(localRootPath, filename string)) {
	h.mu.Lock()
	h.onFileCompleted = fn
	h.mu.Unlock()
}

// SetUploadOnly 切换纯上传模式（开启时完全跳过下载队列查询）
func (h *Hub) SetUploadOnly(enabled bool) {
	h.mu.Lock()
	h.uploadOnly = enabled
	h.queueDirty = true
	h.mu.Unlock()
}

// Start 启动 WebSocket 订阅与周期轮询协程
func (h *Hub) Start(ctx context.Context) {
	h.RestartWS(ctx)
	go h.pollLoop(ctx)
}

// StopWS 停止当前 WebSocket 订阅协程
func (h *Hub) StopWS() {
	h.wsMu.Lock()
	if h.wsCancel != nil {
		h.wsCancel()
		h.wsCancel = nil
	}
	h.wsMu.Unlock()
}

// RestartWS 重新建立守护进程 /ws 长连接（修改守护进程端口或令牌后调用）
func (h *Hub) RestartWS(parentCtx context.Context) {
	if parentCtx == nil {
		return
	}
	h.wsMu.Lock()
	if h.wsCancel != nil {
		h.wsCancel()
	}
	wsCtx, cancel := context.WithCancel(parentCtx)
	h.wsCancel = cancel
	h.wsMu.Unlock()

	wsClient := NewWSClient(h.client, func(ev WSEvent) {
		h.handleWSEvent(ev)
	}, func(connected bool) {
		now := time.Now()
		h.mu.Lock()
		prev := h.wsConnected
		h.wsConnected = connected
		if connected {
			if !prev && h.wsEverConn {
				h.appendLogLocked(now, "✓ [WS] 已重新连接 file-sync WebSocket 实时事件流")
			}
			h.wsEverConn = true
		} else if prev {
			hasActive := len(h.folderStalls) > 0 || h.snapshot.Summary.TransferringCount > 0 || h.snapshot.AssignedSummary.Uploading > 0
			if hasActive {
				h.appendLogLocked(now, "⚠ [WS] 上传期间与 file-sync 的 WebSocket 连接意外断开，正在自动重连…")
			}
		}
		h.mu.Unlock()
		h.TriggerRefresh()
	})
	go wsClient.Run(wsCtx)
}

// ClearLiveFolder 清理指定同步目录的实时 WS 缓存与卡顿状态（暂停或移除目录后立即归零速率）
func (h *Hub) ClearLiveFolder(localRootPath string) {
	if h == nil {
		return
	}
	key := normalizePathKey(localRootPath)
	if key == "" {
		return
	}
	h.mu.Lock()
	delete(h.liveFolders, key)
	delete(h.folderStalls, key)
	h.mu.Unlock()
}

// TriggerRefresh 非阻塞唤醒轮询协程立即刷新快照
func (h *Hub) TriggerRefresh() {
	select {
	case h.refreshCh <- struct{}{}:
	default:
	}
}

// Subscribe 注册一个 SSE 订阅者通道并触发立即刷新
func (h *Hub) Subscribe() (int, <-chan SSEMessage) {
	h.mu.Lock()
	h.nextSubID++
	id := h.nextSubID
	ch := make(chan SSEMessage, 16)
	h.subs[id] = ch
	h.queueDirty = true
	h.mu.Unlock()
	h.TriggerRefresh()
	return id, ch
}

// Unsubscribe 注销并关闭 SSE 订阅通道
func (h *Hub) Unsubscribe(id int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if ch, ok := h.subs[id]; ok {
		delete(h.subs, id)
		close(ch)
	}
}

// CloseAllSubscribers 主动关闭全部在途 SSE 订阅，避免安全退出时阻塞 HTTP Shutdown
func (h *Hub) CloseAllSubscribers() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for id, ch := range h.subs {
		delete(h.subs, id)
		close(ch)
	}
}

// GetSnapshot 返回最新内存聚合快照
func (h *Hub) GetSnapshot() Snapshot {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.snapshot
}

// EnsureFresh 若快照超过 2 秒未更新则主动拉取一次并返回
func (h *Hub) EnsureFresh(ctx context.Context) Snapshot {
	h.mu.RLock()
	stale := time.Since(h.lastFolderAt) > 2*time.Second || time.Since(h.lastPingAt) > 2*time.Second
	h.mu.RUnlock()
	if stale {
		h.refresh(ctx, true)
	}
	return h.GetSnapshot()
}

func normalizePathKey(p string) string {
	p = strings.TrimSpace(p)
	if p == "" {
		return ""
	}
	p = strings.ReplaceAll(p, "\\", "/")
	p = filepath.ToSlash(filepath.Clean(p))
	p = strings.TrimRight(p, "/")
	return strings.ToLower(p)
}

func (h *Hub) handleWSEvent(ev WSEvent) {
	now := time.Now()
	needImmediatePoll := false
	markQueueDirty := false

	var env wsEnvelope
	hasEnv := false
	if err := json.Unmarshal([]byte(ev.Payload), &env); err == nil && env.EventType != "" {
		hasEnv = true
		switch env.EventType {
		case "file-message", "hash-file-message":
			var d wsFileMessageDetail
			if uErr := json.Unmarshal(env.Detail, &d); uErr == nil && strings.TrimSpace(d.LocalRootPath) != "" {
				h.updateLiveFolder(env.EventType, d, now)
			}
		case "heartbeat":
		case "file-transfer", "file-transfer-info", "file-transfer-status", "file-transfer-scanning", "file-transfer-conflict":
			markQueueDirty = true
			needImmediatePoll = true
		default:
			needImmediatePoll = true
		}
	}

	h.mu.Lock()
	if hasEnv {
		h.inspectWSEventForLogsLocked(env, now)
	}
	if markQueueDirty {
		h.queueDirty = true
	}
	if len(h.recentEvents) >= 80 {
		h.recentEvents = h.recentEvents[len(h.recentEvents)-79:]
	}
	h.recentEvents = append(h.recentEvents, ev)
	h.mu.Unlock()

	if data, err := json.Marshal(ev); err == nil {
		h.broadcast(SSEMessage{Event: "ws_event", Data: data})
	}
	if needImmediatePoll {
		h.TriggerRefresh()
	}
}

func (h *Hub) updateLiveFolder(eventType string, d wsFileMessageDetail, now time.Time) {
	key := normalizePathKey(d.LocalRootPath)
	if key == "" {
		return
	}

	h.mu.Lock()
	defer h.mu.Unlock()

	st := h.ensureLiveFolderLocked(key)

	st.uploadSpeed = d.FolderUploadSpeed
	st.downloadSpeed = d.FolderDownloadSpeed
	if d.TotalFileNumber > 0 {
		st.totalFiles = d.TotalFileNumber
	}
	if d.FinishedFileNumber >= 0 {
		st.finishedFiles = d.FinishedFileNumber
	}
	if d.TotalFileSize > 0 {
		st.totalBytes = d.TotalFileSize
	}
	if d.FinishedFileSize >= 0 {
		st.finishedBytes = d.FinishedFileSize
	}
	if d.Progress >= 0 {
		st.progress = d.Progress
	}
	if d.Message != "" {
		st.message = strings.TrimSpace(d.Message)
	}
	if d.MessageV2 != "" {
		st.messageV2 = strings.TrimSpace(d.MessageV2)
	}
	st.lastEventType = eventType
	st.lastEventAt = now
	st.updatedAt = now

	dirName := displayPathBase(d.LocalRootPath)
	var completedFile string
	if fn := strings.TrimSpace(d.FileDetail.Filename); fn != "" {
		st.lastFile = fn
		st.lastFileStatus = strings.TrimSpace(d.FileDetail.TaskStatus)
		st.lastFileSpeedType = strings.TrimSpace(d.FileDetail.SpeedType)
		st.lastFileProgress = d.FileDetail.Progress
		st.lastFileSpeed = d.FileDetail.Speed

		status := strings.ToLower(st.lastFileStatus)
		if status == "success" || status == "finished" || status == "done" || status == "fail" || status == "failed" || status == "error" {
			delete(st.activeFiles, fn)
			if status == "success" || status == "finished" || status == "done" {
				completedFile = fn
				baseFn := displayPathBase(fn)
				h.appendLogLocked(now, fmt.Sprintf(
					"✓ [WS] %s 完成文件：%s（%d/%d · 总进度 %d%% · 速率 %s/s）",
					dirName, baseFn, st.finishedFiles, st.totalFiles, st.progress, formatBytesHuman(st.uploadSpeed),
				))
				st.lastProgressLogAt = now
				st.lastLoggedFinishedFiles = st.finishedFiles
			} else {
				wsMsg := firstNonEmptyStr(st.messageV2, st.message)
				h.appendWSErrorLogDedupeLocked(now, "file-fail:"+key+":"+fn+":"+status+":"+wsMsg,
					fmt.Sprintf("⚠ [WS:%s] %s 文件传输异常：%s（状态=%s 进度=%d%% %s）",
						eventType, dirName, fn, st.lastFileStatus, d.FileDetail.Progress, wsMsg))
			}
		} else {
			st.activeFiles[fn] = ActiveFileItem{
				Filename:   fn,
				Speed:      d.FileDetail.Speed,
				SpeedType:  d.FileDetail.SpeedType,
				Progress:   d.FileDetail.Progress,
				TaskStatus: d.FileDetail.TaskStatus,
				UpdatedAt:  now.UnixMilli(),
			}
			// 正常上传/校验期间按 15s 节流（或完成文件数推进时）记录真实 WS 进度摘要，保证日志与实际传输一致
			activeSpd := max(st.uploadSpeed, d.FileDetail.Speed)
			if activeSpd > 0 && (st.lastProgressLogAt.IsZero() || now.Sub(st.lastProgressLogAt) >= 15*time.Second || st.finishedFiles > st.lastLoggedFinishedFiles) {
				baseFn := displayPathBase(fn)
				stageLabel := "上传中"
				if strings.EqualFold(st.lastFileSpeedType, "hash") {
					stageLabel = "校验哈希"
				}
				h.appendLogLocked(now, fmt.Sprintf(
					"↑ [WS] %s %s：%d%%（%d/%d 文件，%s/%s）· 总速率 %s/s · 当前 %s (%d%%, %s/s)",
					dirName, stageLabel, st.progress, st.finishedFiles, st.totalFiles,
					formatBytesHuman(st.finishedBytes), formatBytesHuman(st.totalBytes),
					formatBytesHuman(st.uploadSpeed), baseFn, d.FileDetail.Progress, formatBytesHuman(d.FileDetail.Speed),
				))
				st.lastProgressLogAt = now
				st.lastLoggedFinishedFiles = st.finishedFiles
			}
		}
		h.lastNonHBEventSummary = fmt.Sprintf("%s/%s (%s %d%% %s/s)",
			dirName, fn, nonEmptyOr(st.lastFileSpeedType, st.lastFileStatus), d.FileDetail.Progress, formatBytesHuman(d.FileDetail.Speed))
	} else {
		msgText := firstNonEmptyStr(st.messageV2, st.message)
		if msgText != "" {
			h.lastNonHBEventSummary = fmt.Sprintf("%s %s", dirName, msgText)
			low := strings.ToLower(msgText)
			if strings.Contains(msgText, "失败") || strings.Contains(msgText, "错误") || strings.Contains(msgText, "不足") ||
				strings.Contains(msgText, "超时") || strings.Contains(low, "fail") || strings.Contains(low, "error") || strings.Contains(low, "timeout") {
				h.appendWSErrorLogDedupeLocked(now, "file-msg-err:"+key+":"+msgText,
					fmt.Sprintf("⚠ [WS:%s] %s：%s", eventType, dirName, msgText))
			}
		}
	}

	cutoff := now.Add(-6 * time.Second).UnixMilli()
	for fn, item := range st.activeFiles {
		if item.UpdatedAt < cutoff {
			delete(st.activeFiles, fn)
		}
	}
	onFileDone := h.onFileCompleted
	if completedFile != "" && onFileDone != nil {
		rootPath := d.LocalRootPath
		go onFileDone(rootPath, completedFile)
	}
}

func (h *Hub) pollLoop(ctx context.Context) {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	var lastForce time.Time
	h.refresh(ctx, true)
	lastForce = time.Now()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			h.refresh(ctx, false)
		case <-h.refreshCh:
			if time.Since(lastForce) < 400*time.Millisecond {
				continue
			}
			h.refresh(ctx, true)
			lastForce = time.Now()
		}
	}
}

func (h *Hub) refresh(ctx context.Context, force bool) {
	now := time.Now()

	h.mu.RLock()
	subCount := len(h.subs)
	wsConn := h.wsConnected
	uploadOnly := h.uploadOnly
	reachable := h.cachedReachable
	initialized := h.cachedInit
	statusText := h.cachedStatus
	rawFolders := h.cachedFolders
	upRunning := h.cachedUpRun
	upSuccess := h.cachedUpDone
	downRunning := h.cachedDownRun
	downSuccess := h.cachedDownDone
	lastPingAt := h.lastPingAt
	lastFolderAt := h.lastFolderAt
	lastQueueAt := h.lastQueueAt
	queueDirty := h.queueDirty
	hasBgWork := len(h.folderStalls) > 0 || len(h.liveFolders) > 0 || h.snapshot.Summary.TransferringCount > 0 || h.snapshot.AssignedSummary.Uploading > 0
	h.mu.RUnlock()

	if !force && subCount == 0 && !hasBgWork {
		if now.Sub(lastPingAt) < 15*time.Second {
			return
		}
		pollCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		r, initFlag, stText, _ := h.client.Ping(pollCtx)
		cancel()
		h.mu.Lock()
		h.cachedReachable = r
		h.cachedInit = initFlag
		h.cachedStatus = stText
		h.lastPingAt = now
		h.snapshot = h.buildSnapshotLocked(now, r, initFlag, stText, h.cachedFolders, h.cachedUpRun, h.cachedUpDone, h.cachedDownRun, h.cachedDownDone)
		h.mu.Unlock()
		return
	}

	needPing := force || !reachable || !initialized || !wsConn || now.Sub(lastPingAt) >= 10*time.Second
	if needPing {
		pollCtx, cancel := context.WithTimeout(ctx, 2500*time.Millisecond)
		r, initFlag, stText, _ := h.client.Ping(pollCtx)
		cancel()
		reachable, initialized, statusText = r, initFlag, stText
		lastPingAt = now
	}

	if reachable && initialized {
		folderInterval := 5 * time.Second
		if !wsConn {
			folderInterval = 2 * time.Second
		}
		needFolders := force || now.Sub(lastFolderAt) >= folderInterval

		queueActive := upRunning.TransferDetail.RemainFiles > 0 || len(upRunning.TaskList) > 0 || downRunning.TransferDetail.RemainFiles > 0 || len(downRunning.TaskList) > 0
		queueInterval := 30 * time.Second
		if queueActive {
			queueInterval = 8 * time.Second
		}
		needQueues := force || queueDirty || now.Sub(lastQueueAt) >= queueInterval

		if needFolders || needQueues {
			pollCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			var wg sync.WaitGroup
			if needFolders {
				wg.Go(func() {
					if list, err := h.client.ListFolders(pollCtx, []int{0, 1, 2}); err == nil {
						rawFolders = list
					}
				})
				lastFolderAt = now
			}
			if needQueues {
				wg.Go(func() {
					if list, err := h.client.ListFiles(pollCtx, "up", "running", 0, 100); err == nil && list != nil {
						upRunning = *list
					}
				})
				wg.Go(func() {
					if list, err := h.client.ListFiles(pollCtx, "up", "success", 0, 50); err == nil && list != nil {
						upSuccess = *list
					}
				})
				if !uploadOnly {
					wg.Go(func() {
						if list, err := h.client.ListFiles(pollCtx, "down", "running", 0, 100); err == nil && list != nil {
							downRunning = *list
						}
					})
					wg.Go(func() {
						if list, err := h.client.ListFiles(pollCtx, "down", "success", 0, 50); err == nil && list != nil {
							downSuccess = *list
						}
					})
				} else {
					downRunning = FileListData{TaskList: []TransferTask{}}
					downSuccess = FileListData{TaskList: []TransferTask{}}
				}
				lastQueueAt = now
				queueDirty = false
			}
			wg.Wait()
			cancel()
		}
	} else {
		rawFolders = []FolderInfo{}
		upRunning = FileListData{TaskList: []TransferTask{}}
		upSuccess = FileListData{TaskList: []TransferTask{}}
		downRunning = FileListData{TaskList: []TransferTask{}}
		downSuccess = FileListData{TaskList: []TransferTask{}}
	}

	h.mu.Lock()
	defer h.mu.Unlock()

	h.cachedReachable = reachable
	h.cachedInit = initialized
	h.cachedStatus = statusText
	h.cachedFolders = rawFolders
	h.cachedUpRun = upRunning
	h.cachedUpDone = upSuccess
	h.cachedDownRun = downRunning
	h.cachedDownDone = downSuccess
	h.lastPingAt = lastPingAt
	h.lastFolderAt = lastFolderAt
	h.lastQueueAt = lastQueueAt
	h.queueDirty = queueDirty

	snap := h.buildSnapshotLocked(now, reachable, initialized, statusText, rawFolders, upRunning, upSuccess, downRunning, downSuccess)
	stallWarn, probeFolders := h.evaluateStallsLocked(now, reachable, initialized, snap.Folders, snap.AssignedItems)
	snap.StallWarning = stallWarn
	if stallWarn != "" && snap.Summary.TotalUploadSpeed <= 0 {
		// 全部活跃目录均停滞且无上传速率时隐藏预计完成时间，避免误导
		snap.Summary.ETASeconds = 0
		snap.Summary.ETAFinishUnixMs = 0
	}
	h.snapshot = snap
	onFolders := h.onFoldersUpdate
	foldersCopy := append([]FolderProgress(nil), snap.Folders...)

	if len(h.subs) > 0 {
		if payload, err := json.Marshal(snap); err == nil {
			h.broadcastLocked(SSEMessage{Event: "snapshot", Data: payload})
		}
	}
	if onFolders != nil && len(foldersCopy) > 0 {
		go onFolders(foldersCopy)
	}
	for _, pf := range probeFolders {
		folderCopy := pf
		go h.probeFolderExceptionsAsync(ctx, folderCopy)
	}
}

func (h *Hub) buildSnapshotLocked(
	now time.Time,
	reachable, initialized bool,
	statusText string,
	rawFolders []FolderInfo,
	upRunning, upSuccess, downRunning, downSuccess FileListData,
) Snapshot {
	enrichedFolders := make([]FolderProgress, 0, len(rawFolders))
	var summary SummaryMetrics
	summary.TotalFolders = len(rawFolders)

	var folderUpSpeed, folderDownSpeed int64
	var folderUpRemain, folderDownRemain int64
	var activeUploadRemainBytes int64
	activeKeys := make(map[string]struct{}, len(rawFolders))
	fileCutoff := now.Add(-6 * time.Second).UnixMilli()

	for _, f := range rawFolders {
		key := normalizePathKey(f.LocalRootPath)
		activeKeys[key] = struct{}{}
		fp := FolderProgress{FolderInfo: f}
		isStopped := f.StoppedBy != "" || strings.EqualFold(f.FolderStatus, "stopped")

		if isStopped {
			// 已暂停目录立即归零实时速度并丢弃残留活跃文件，避免暂停后 8 秒内界面回弹
			fp.IsTransferring = false
			delete(h.liveFolders, key)
		} else if live, ok := h.liveFolders[key]; ok && now.Sub(live.updatedAt) <= 8*time.Second {
			fp.UploadSpeed = live.uploadSpeed
			fp.DownloadSpeed = live.downloadSpeed
			fp.LiveMessage = live.message

			if live.totalBytes > 0 {
				if fp.RunningInfo.TotalSize == 0 || fp.RunningInfo.TotalSize == live.totalBytes {
					fp.RunningInfo.TotalSize = live.totalBytes
					if live.finishedBytes > fp.RunningInfo.FinishedFileSize {
						fp.RunningInfo.FinishedFileSize = live.finishedBytes
					}
				} else {
					fp.RunningInfo.TotalSize = live.totalBytes
					fp.RunningInfo.FinishedFileSize = live.finishedBytes
				}
			}
			if live.totalFiles > 0 {
				if fp.RunningInfo.TotalFileCount == 0 || fp.RunningInfo.TotalFileCount == live.totalFiles {
					fp.RunningInfo.TotalFileCount = live.totalFiles
					if live.finishedFiles > fp.RunningInfo.FinishedFileCount {
						fp.RunningInfo.FinishedFileCount = live.finishedFiles
					}
				} else {
					fp.RunningInfo.TotalFileCount = live.totalFiles
					fp.RunningInfo.FinishedFileCount = live.finishedFiles
				}
			}

			if len(live.activeFiles) > 0 {
				active := make([]ActiveFileItem, 0, len(live.activeFiles))
				for fn, item := range live.activeFiles {
					if item.UpdatedAt < fileCutoff {
						delete(live.activeFiles, fn)
						continue
					}
					active = append(active, item)
				}
				sort.Slice(active, func(i, j int) bool {
					iHash := active[i].SpeedType == "hash"
					jHash := active[j].SpeedType == "hash"
					if iHash != jHash {
						return !iHash
					}
					if active[i].Speed != active[j].Speed {
						return active[i].Speed > active[j].Speed
					}
					return active[i].Filename < active[j].Filename
				})
				if len(active) > 10 {
					active = active[:10]
				}
				fp.ActiveFiles = active
			}
		}

		if fp.RunningInfo.TotalSize > 0 && fp.RunningInfo.FinishedFileSize > fp.RunningInfo.TotalSize {
			fp.RunningInfo.FinishedFileSize = fp.RunningInfo.TotalSize
		}
		if fp.RunningInfo.TotalFileCount > 0 && fp.RunningInfo.FinishedFileCount > fp.RunningInfo.TotalFileCount {
			fp.RunningInfo.FinishedFileCount = fp.RunningInfo.TotalFileCount
		}

		if fp.RunningInfo.TotalSize > 0 {
			fp.RemainBytes = max(fp.RunningInfo.TotalSize-fp.RunningInfo.FinishedFileSize, 0)
			pct := min((float64(fp.RunningInfo.FinishedFileSize)*100.0)/float64(fp.RunningInfo.TotalSize), 100)
			fp.ProgressPercent = math.Round(pct*10) / 10
			fp.Progress = int(math.Floor(pct))
		} else if fp.FolderStatus == "listening" && fp.FolderSummaryInfo.FileCount > 0 {
			fp.ProgressPercent = 100
			fp.Progress = 100
		} else if fp.Progress > 0 {
			fp.ProgressPercent = float64(fp.Progress)
		}

		if fp.RunningInfo.TotalFileCount > 0 {
			fp.RemainFiles = max(fp.RunningInfo.TotalFileCount-fp.RunningInfo.FinishedFileCount, 0)
		}

		activeSpeed := fp.UploadSpeed + fp.DownloadSpeed
		fp.EstimatedSpeed = activeSpeed
		if activeSpeed > 0 && fp.RemainBytes > 0 {
			fp.ETASeconds = fp.RemainBytes / activeSpeed
		}

		if !isStopped && (fp.FolderStatus == "scanning" || fp.FolderStatus == "transferring" || fp.FolderStatus == "listening") {
			summary.ActiveFolders++
		}
		if !isStopped && (fp.IsTransferring || fp.FolderStatus == "transferring" || fp.FolderStatus == "scanning" || activeSpeed > 0) {
			summary.TransferringCount++
		}

		folderUpSpeed += fp.UploadSpeed
		folderDownSpeed += fp.DownloadSpeed
		if fp.SyncMode == 2 {
			folderDownRemain += fp.RemainFiles
		} else {
			folderUpRemain += fp.RemainFiles
		}

		if fp.RunningInfo.TotalSize > 0 {
			summary.TotalBytes += fp.RunningInfo.TotalSize
			summary.TotalFinishedBytes += fp.RunningInfo.FinishedFileSize
			summary.RemainBytes += fp.RemainBytes
			if !isStopped && fp.SyncMode != 2 {
				activeUploadRemainBytes += fp.RemainBytes
			}
		}

		enrichedFolders = append(enrichedFolders, fp)
	}

	for k, st := range h.liveFolders {
		if _, ok := activeKeys[k]; !ok && now.Sub(st.updatedAt) > 15*time.Second {
			delete(h.liveFolders, k)
		}
	}

	var queueUpSpeed, queueDownSpeed int64
	if upRunning.TransferDetail.RemainFiles > 0 || len(upRunning.TaskList) > 0 {
		queueUpSpeed = upRunning.TransferDetail.Speed
		summary.UploadRemainFiles += upRunning.TransferDetail.RemainFiles
		summary.TotalBytes += upRunning.TransferDetail.TotalSize
		summary.TotalFinishedBytes += upRunning.TransferDetail.FinishedSize
		if rem := upRunning.TransferDetail.TotalSize - upRunning.TransferDetail.FinishedSize; rem > 0 {
			summary.RemainBytes += rem
			activeUploadRemainBytes += rem
		}
	}
	if downRunning.TransferDetail.RemainFiles > 0 || len(downRunning.TaskList) > 0 {
		queueDownSpeed = downRunning.TransferDetail.Speed
		summary.DownloadRemainFiles += downRunning.TransferDetail.RemainFiles
		summary.TotalBytes += downRunning.TransferDetail.TotalSize
		summary.TotalFinishedBytes += downRunning.TransferDetail.FinishedSize
		if rem := downRunning.TransferDetail.TotalSize - downRunning.TransferDetail.FinishedSize; rem > 0 {
			summary.RemainBytes += rem
		}
	}

	summary.TotalUploadSpeed = folderUpSpeed + queueUpSpeed
	summary.TotalDownloadSpeed = folderDownSpeed + queueDownSpeed
	summary.UploadRemainFiles += folderUpRemain
	summary.DownloadRemainFiles += folderDownRemain

	if summary.TotalBytes > 0 {
		pct := min((float64(summary.TotalFinishedBytes)*100.0)/float64(summary.TotalBytes), 100)
		summary.OverallPercent = math.Round(pct*10) / 10
	}

	hasActiveUpload := summary.TransferringCount > 0 || summary.TotalUploadSpeed > 0
	if hasActiveUpload && activeUploadRemainBytes > 0 {
		// 对齐「数据上传」：优先使用 30 秒平滑窗口估算总剩余时间与预计完成时刻，吸收文件切换与校验空隙
		etaSpeed := h.recordAndEstimateUploadSpeedLocked(now, summary.TotalUploadSpeed)
		if etaSpeed > 0 {
			etaSec := float64(activeUploadRemainBytes) / etaSpeed
			summary.ETASeconds = etaSec
			summary.ETAFinishUnixMs = now.Add(time.Duration(etaSec * float64(time.Second))).UnixMilli()
		}
	} else {
		// 暂停、空闲或已完成时重置历史速率窗口，避免下次开传沿用旧批次速率
		h.etaSamples = h.etaSamples[:0]
	}

	if len(h.speedHistory) >= 60 {
		h.speedHistory = h.speedHistory[len(h.speedHistory)-59:]
	}
	h.speedHistory = append(h.speedHistory, SpeedPoint{
		Timestamp: now.UnixMilli(),
		UpSpeed:   summary.TotalUploadSpeed,
		DownSpeed: summary.TotalDownloadSpeed,
	})

	procStatus := ProcessStatus{}
	if h.manager != nil {
		procStatus = h.manager.Status()
	}

	meta := HubMeta{
		RouteMode:     "public",
		AssignedItems: []AssignedEpisodeItem{},
	}
	if h.metaProvider != nil {
		meta = h.metaProvider()
		if meta.AssignedItems == nil {
			meta.AssignedItems = []AssignedEpisodeItem{}
		}
	}
	if len(meta.AssignedItems) > 0 && len(enrichedFolders) > 0 {
		meta.AssignedItems, meta.AssignedSummary = enrichAssignedItemsWithFolders(meta.AssignedItems, enrichedFolders)
	}

	return Snapshot{
		Timestamp:          now.UnixMilli(),
		DaemonReachable:    reachable,
		DaemonInit:         initialized,
		DaemonStatus:       statusText,
		DaemonAddr:         h.client.BaseURL(),
		WSConnected:        h.wsConnected,
		UploadRouteMode:    meta.RouteMode,
		EffectiveRouteMode: meta.EffectiveRouteMode,
		IntranetLease:      meta.IntranetLease,
		ActiveAccount:      meta.ActiveAccount,
		ActiveEndpoint:     meta.ActiveEndpoint,
		AutoDestLabel:      meta.AutoDestLabel,
		AutoUploadAfterOSS: meta.AutoUploadAfterOSS,
		HashDedupEnabled:   meta.HashDedupEnabled,
		HashCacheCount:     meta.HashCacheCount,
		Process:            procStatus,
		Summary:            summary,
		AssignedSummary:    meta.AssignedSummary,
		AssignedItems:      meta.AssignedItems,
		Folders:            enrichedFolders,
		UploadRunning:      upRunning,
		UploadSuccess:      upSuccess,
		DownloadRunning:    downRunning,
		DownloadSuccess:    downSuccess,
		SpeedHistory:       append([]SpeedPoint(nil), h.speedHistory...),
		RecentEvents:       append([]WSEvent(nil), h.recentEvents...),
	}
}

func (h *Hub) broadcast(msg SSEMessage) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	h.broadcastLocked(msg)
}

const netdiskETASmoothWindow = 30 * time.Second

// recordAndEstimateUploadSpeedLocked 记录本次上传速率采样并计算过去 30 秒时间加权平均速率（B/s）
func (h *Hub) recordAndEstimateUploadSpeedLocked(now time.Time, currentUpSpeed int64) float64 {
	if currentUpSpeed < 0 {
		currentUpSpeed = 0
	}
	if n := len(h.etaSamples); n > 0 && now.Sub(h.etaSamples[n-1].at) > netdiskETASmoothWindow {
		h.etaSamples = h.etaSamples[:0]
	}
	if n := len(h.etaSamples); n == 0 {
		h.etaSamples = append(h.etaSamples, etaSpeedSample{at: now, speed: currentUpSpeed})
	} else if now.Sub(h.etaSamples[n-1].at) >= 250*time.Millisecond {
		h.etaSamples = append(h.etaSamples, etaSpeedSample{at: now, speed: currentUpSpeed})
	} else {
		h.etaSamples[n-1] = etaSpeedSample{at: now, speed: currentUpSpeed}
	}

	winStart := now.Add(-netdiskETASmoothWindow)
	// 裁剪超出窗口的旧采样，最多保留紧贴 winStart 左侧的 1 个锚点以覆盖完整 30 秒区间
	drop := 0
	for drop+1 < len(h.etaSamples) && h.etaSamples[drop+1].at.Before(winStart) {
		drop++
	}
	if drop > 0 {
		h.etaSamples = append([]etaSpeedSample(nil), h.etaSamples[drop:]...)
	}

	if len(h.etaSamples) <= 1 {
		return float64(currentUpSpeed)
	}

	var weightedSum float64
	var totalSec float64
	for i := 0; i < len(h.etaSamples)-1; i++ {
		segStart := h.etaSamples[i].at
		if segStart.Before(winStart) {
			segStart = winStart
		}
		segEnd := h.etaSamples[i+1].at
		if !segEnd.After(segStart) {
			continue
		}
		dt := segEnd.Sub(segStart).Seconds()
		segSpeed := float64(h.etaSamples[i].speed+h.etaSamples[i+1].speed) * 0.5
		weightedSum += segSpeed * dt
		totalSec += dt
	}
	if last := h.etaSamples[len(h.etaSamples)-1]; now.After(last.at) {
		segStart := last.at
		if segStart.Before(winStart) {
			segStart = winStart
		}
		if dt := now.Sub(segStart).Seconds(); dt > 0 {
			weightedSum += float64(last.speed) * dt
			totalSec += dt
		}
	}

	if totalSec < 0.5 {
		return float64(currentUpSpeed)
	}
	avg := weightedSum / totalSec
	if avg <= 0 && currentUpSpeed > 0 {
		return float64(currentUpSpeed)
	}
	return avg
}

func (h *Hub) broadcastLocked(msg SSEMessage) {
	for _, ch := range h.subs {
		select {
		case ch <- msg:
		default:
			select {
			case <-ch:
			default:
			}
			select {
			case ch <- msg:
			default:
			}
		}
	}
}
