package netdisk

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"path"
	"sort"
	"strings"
	"time"
)

const (
	defaultStallThreshold      = 20 * time.Second
	defaultStallRepeatInterval = 60 * time.Second
	defaultNetdiskLogMaxLines  = 300
	exceptionProbeCooldown     = 60 * time.Second
	wsErrorDedupeWindow        = 12 * time.Second
)

type folderStallTrack struct {
	folderName          string
	lastFinishedBytes   int64
	lastFinishedFiles   int64
	lastProgress        int
	lastActiveFileSig   string
	lastAdvanceAt       time.Time
	stalled             bool
	stalledSince        time.Time
	lastReportedAt      time.Time
	lastExceptionScanAt time.Time
}

type wsFolderStatusDetail struct {
	LocalRootPath string `json:"LocalRootPath"`
	FolderStatus  string `json:"FolderStatus"`
	FolderMsg     string `json:"FolderMsg"`
	StoppedBy     string `json:"StoppedBy"`
}

type wsFolderRunningDetail struct {
	LocalRootPath     string `json:"LocalRootPath"`
	TotalFileCount    int64  `json:"TotalFileCount"`
	FinishedFileCount int64  `json:"FinishedFileCount"`
	TotalSize         int64  `json:"TotalSize"`
	FinishedFileSize  int64  `json:"FinishedFileSize"`
	FailFileCount     int64  `json:"FailFileCount"`
}

// AppendLog 写入一条带时间戳的网盘实时诊断日志，输出到标准日志并通过 SSE event: log 实时推送给前端。
func (h *Hub) AppendLog(msg string) {
	if h == nil {
		return
	}
	msg = strings.TrimSpace(msg)
	if msg == "" {
		return
	}
	line := fmt.Sprintf("[%s] %s", time.Now().Format("15:04:05"), msg)
	log.Printf("[网盘上传] %s", msg)

	h.mu.Lock()
	h.logSeq++
	seq := h.logSeq
	if len(h.logBuf) >= defaultNetdiskLogMaxLines {
		h.logBuf = h.logBuf[len(h.logBuf)-(defaultNetdiskLogMaxLines-1):]
	}
	h.logBuf = append(h.logBuf, line)
	payload, err := json.Marshal(NetdiskLogPayload{
		Seq:  seq,
		Logs: []string{line},
	})
	if err == nil && len(h.subs) > 0 {
		h.broadcastLocked(SSEMessage{Event: "log", Data: payload})
	}
	h.mu.Unlock()
}

// appendLogLocked 需在持有 h.mu 写锁时调用；与 AppendLog 语义一致，并立刻向在线 SSE 订阅者广播。
func (h *Hub) appendLogLocked(now time.Time, msg string) {
	msg = strings.TrimSpace(msg)
	if msg == "" {
		return
	}
	line := fmt.Sprintf("[%s] %s", now.Format("15:04:05"), msg)
	log.Printf("[网盘上传] %s", msg)

	h.logSeq++
	seq := h.logSeq
	if len(h.logBuf) >= defaultNetdiskLogMaxLines {
		h.logBuf = h.logBuf[len(h.logBuf)-(defaultNetdiskLogMaxLines-1):]
	}
	h.logBuf = append(h.logBuf, line)
	if len(h.subs) > 0 {
		if payload, err := json.Marshal(NetdiskLogPayload{
			Seq:  seq,
			Logs: []string{line},
		}); err == nil {
			h.broadcastLocked(SSEMessage{Event: "log", Data: payload})
		}
	}
}

// LogsSnapshot 返回当前网盘诊断日志序号与全部日志副本（供 SSE 建连首包和 REST 查询）。
func (h *Hub) LogsSnapshot() (int64, []string) {
	if h == nil {
		return 0, []string{}
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	out := make([]string, len(h.logBuf))
	copy(out, h.logBuf)
	return h.logSeq, out
}

// ClearLogs 清空网盘实时日志缓冲并向在线前端广播 reset 事件。
func (h *Hub) ClearLogs() {
	if h == nil {
		return
	}
	h.mu.Lock()
	h.logSeq++
	seq := h.logSeq
	h.logBuf = h.logBuf[:0]
	if len(h.subs) > 0 {
		if payload, err := json.Marshal(NetdiskLogPayload{
			Seq:   seq,
			Logs:  []string{},
			Reset: true,
		}); err == nil {
			h.broadcastLocked(SSEMessage{Event: "log", Data: payload})
		}
	}
	h.mu.Unlock()
}

// appendWSErrorLogDedupeLocked 对同类 WS 错误消息做短窗口去重（12s），避免高频刷屏。
func (h *Hub) appendWSErrorLogDedupeLocked(now time.Time, dedupeKey, msg string) {
	if h.wsErrorSeen == nil {
		h.wsErrorSeen = make(map[string]time.Time)
	}
	if last, ok := h.wsErrorSeen[dedupeKey]; ok && now.Sub(last) < wsErrorDedupeWindow {
		return
	}
	h.wsErrorSeen[dedupeKey] = now
	if len(h.wsErrorSeen) > 128 {
		for k, ts := range h.wsErrorSeen {
			if now.Sub(ts) > 2*time.Minute {
				delete(h.wsErrorSeen, k)
			}
		}
	}
	h.appendLogLocked(now, msg)
}

// inspectWSEventForLogsLocked 从 file-sync WebSocket 实时事件中提取关键现场与异常信息：
// 1. 记录最近非心跳 WS 事件类型与摘要（供卡住诊断日志引用）；
// 2. 识别 init-failed、invalid_token、冲突、文件失败、目录异常消息并立刻生成告警日志。
func (h *Hub) inspectWSEventForLogsLocked(env wsEnvelope, now time.Time) {
	evType := strings.TrimSpace(env.EventType)
	if evType == "" {
		return
	}
	h.lastWSEventAt = now
	if strings.EqualFold(evType, "heartbeat") {
		return
	}

	h.lastNonHBEventAt = now
	h.lastNonHBEventType = evType

	switch evType {
	case "init-failed":
		detail := compactRawDetail(env.Detail, 180)
		h.lastNonHBEventSummary = "初始化失败: " + detail
		h.appendWSErrorLogDedupeLocked(now, "init-failed:"+detail,
			fmt.Sprintf("⚠ [WS:init-failed] 守护进程初始化失败：%s", detail))

	case "invalid_token":
		detail := compactRawDetail(env.Detail, 160)
		h.lastNonHBEventSummary = "网盘会话失效"
		h.appendWSErrorLogDedupeLocked(now, "invalid_token",
			fmt.Sprintf("⚠ [WS:invalid_token] 网盘登录会话已失效（上传将停滞），请重新登录：%s", detail))

	case "file-transfer-conflict":
		detail := compactRawDetail(env.Detail, 180)
		h.lastNonHBEventSummary = "传输冲突: " + detail
		h.appendWSErrorLogDedupeLocked(now, "conflict:"+detail,
			fmt.Sprintf("⚠ [WS:file-transfer-conflict] 传输同名冲突：%s", detail))

	case "folder-status":
		var fs wsFolderStatusDetail
		if json.Unmarshal(env.Detail, &fs) == nil && strings.TrimSpace(fs.LocalRootPath) != "" {
			key := normalizePathKey(fs.LocalRootPath)
			st := h.ensureLiveFolderLocked(key)
			st.lastEventType = evType
			st.lastEventAt = now
			st.updatedAt = now
			if strings.TrimSpace(fs.FolderStatus) != "" {
				st.folderStatus = strings.TrimSpace(fs.FolderStatus)
			}
			if strings.TrimSpace(fs.FolderMsg) != "" {
				st.folderMsg = strings.TrimSpace(fs.FolderMsg)
			}
			dirName := displayPathBase(fs.LocalRootPath)
			summary := fmt.Sprintf("%s status=%s", dirName, st.folderStatus)
			if st.folderMsg != "" {
				summary += " msg=" + st.folderMsg
			}
			h.lastNonHBEventSummary = summary
			if st.folderMsg != "" || strings.EqualFold(fs.FolderStatus, "error") || strings.EqualFold(fs.FolderStatus, "failed") {
				h.appendWSErrorLogDedupeLocked(now, "folder-status:"+key+":"+fs.FolderStatus+":"+st.folderMsg,
					fmt.Sprintf("⚠ [WS:folder-status] %s 状态=%s %s", dirName, fs.FolderStatus, st.folderMsg))
			}
		} else {
			h.lastNonHBEventSummary = compactRawDetail(env.Detail, 140)
		}

	case "folder_running_info":
		var fr wsFolderRunningDetail
		if json.Unmarshal(env.Detail, &fr) == nil && strings.TrimSpace(fr.LocalRootPath) != "" {
			key := normalizePathKey(fr.LocalRootPath)
			st := h.ensureLiveFolderLocked(key)
			st.lastEventType = evType
			st.lastEventAt = now
			st.updatedAt = now
			if fr.TotalFileCount > 0 {
				st.totalFiles = fr.TotalFileCount
			}
			if fr.FinishedFileCount >= 0 {
				st.finishedFiles = fr.FinishedFileCount
			}
			if fr.TotalSize > 0 {
				st.totalBytes = fr.TotalSize
			}
			if fr.FinishedFileSize >= 0 {
				st.finishedBytes = fr.FinishedFileSize
			}
			dirName := displayPathBase(fr.LocalRootPath)
			h.lastNonHBEventSummary = fmt.Sprintf("%s %d/%d 文件 (%s/%s)",
				dirName, fr.FinishedFileCount, fr.TotalFileCount,
				formatBytesHuman(fr.FinishedFileSize), formatBytesHuman(fr.TotalSize))
			if fr.FailFileCount > 0 {
				h.appendWSErrorLogDedupeLocked(now, fmt.Sprintf("fail-count:%s:%d", key, fr.FailFileCount),
					fmt.Sprintf("⚠ [WS:folder_running_info] %s 出现 %d 个失败文件（已完成 %d/%d）",
						dirName, fr.FailFileCount, fr.FinishedFileCount, fr.TotalFileCount))
			}
		} else {
			h.lastNonHBEventSummary = compactRawDetail(env.Detail, 140)
		}

	case "file-message", "hash-file-message":
		// 详细字段在 updateLiveFolder 中处理，这里只补充全局非心跳摘要（防止重复解析在 updateLiveFolder 中完成）

	default:
		detail := compactRawDetail(env.Detail, 160)
		h.lastNonHBEventSummary = detail
		low := strings.ToLower(detail)
		if strings.Contains(low, `"fail"`) || strings.Contains(low, `"failed"`) || strings.Contains(low, `"error"`) ||
			strings.Contains(detail, "失败") || strings.Contains(detail, "错误") || strings.Contains(detail, "空间不足") {
			h.appendWSErrorLogDedupeLocked(now, evType+":"+detail,
				fmt.Sprintf("⚠ [WS:%s] %s", evType, detail))
		}
	}
}

func (h *Hub) ensureLiveFolderLocked(key string) *liveFolderState {
	st, ok := h.liveFolders[key]
	if !ok {
		st = &liveFolderState{
			activeFiles: make(map[string]ActiveFileItem),
		}
		h.liveFolders[key] = st
	}
	return st
}

// evaluateStallsLocked 结合 WS 实时现场与目录快照检测「网盘上传卡住」并推送诊断日志。
// 返回当前最主要的卡住告警文本与需要异步拉取守护进程异常明细的目录列表。
func (h *Hub) evaluateStallsLocked(
	now time.Time,
	reachable, initialized bool,
	folders []FolderProgress,
	assignedItems []AssignedEpisodeItem,
) (stallWarning string, needExceptionFolders []FolderProgress) {
	if !reachable || !initialized {
		return "", nil
	}
	threshold := h.stallThreshold
	if threshold <= 0 {
		threshold = defaultStallThreshold
	}
	repeatInterval := h.stallRepeatInterval
	if repeatInterval <= 0 {
		repeatInterval = defaultStallRepeatInterval
	}
	if h.folderStalls == nil {
		h.folderStalls = make(map[string]*folderStallTrack)
	}

	seenKeys := make(map[string]struct{}, len(folders))
	anyActiveFolder := false

	for _, fp := range folders {
		if fp.SyncMode == 2 {
			continue
		}
		key := normalizePathKey(fp.LocalRootPath)
		if key == "" {
			continue
		}
		seenKeys[key] = struct{}{}
		dirName := displayPathBase(fp.LocalRootPath)
		if dirName == "" || dirName == "." {
			dirName = fp.LocalRootPath
		}

		paused := fp.StoppedBy != "" || strings.EqualFold(fp.FolderStatus, "stopped")
		finished := !fp.IsTransferring &&
			strings.EqualFold(fp.FolderStatus, "listening") &&
			fp.Progress >= 100 &&
			fp.RemainBytes == 0 &&
			fp.RemainFiles == 0 &&
			len(fp.ActiveFiles) == 0 &&
			fp.UploadSpeed == 0

		active := !paused && !finished && (fp.IsTransferring ||
			strings.EqualFold(fp.FolderStatus, "transferring") ||
			strings.EqualFold(fp.FolderStatus, "scanning") ||
			len(fp.ActiveFiles) > 0 ||
			fp.RemainBytes > 0 ||
			fp.RemainFiles > 0)

		track, exists := h.folderStalls[key]
		if !active {
			if exists && track.stalled {
				dur := int(now.Sub(track.stalledSince).Seconds())
				if finished {
					h.appendLogLocked(now, fmt.Sprintf("✓ 网盘上传已结束卡顿并完成：%s（此前卡住 %ds）", dirName, max(dur, 1)))
				} else if paused {
					h.appendLogLocked(now, fmt.Sprintf("ℹ 网盘上传已暂停：%s（解除卡顿监控）", dirName))
				}
			}
			delete(h.folderStalls, key)
			continue
		}

		anyActiveFolder = true
		activeSig := buildActiveFilesSignature(fp.ActiveFiles)
		live := h.liveFolders[key]

		if !exists {
			h.folderStalls[key] = &folderStallTrack{
				folderName:        dirName,
				lastFinishedBytes: fp.RunningInfo.FinishedFileSize,
				lastFinishedFiles: fp.RunningInfo.FinishedFileCount,
				lastProgress:      fp.Progress,
				lastActiveFileSig: activeSig,
				lastAdvanceAt:     now,
			}
			continue
		}

		progressed := fp.UploadSpeed > 0 ||
			fp.RunningInfo.FinishedFileSize > track.lastFinishedBytes ||
			fp.RunningInfo.FinishedFileCount > track.lastFinishedFiles ||
			fp.Progress > track.lastProgress ||
			(activeSig != "" && activeSig != track.lastActiveFileSig)

		if !progressed && live != nil && live.lastFileSpeed > 0 && now.Sub(live.lastEventAt) <= threshold {
			progressed = true
		}

		if progressed {
			if track.stalled {
				dur := int(now.Sub(track.stalledSince).Seconds())
				h.appendLogLocked(now, fmt.Sprintf(
					"✓ 网盘上传已恢复推进：%s（卡住 %ds 后恢复 · 速率 %s/s · 进度 %.1f%%）",
					dirName, max(dur, 1), formatBytesHuman(fp.UploadSpeed), fp.ProgressPercent,
				))
			}
			track.stalled = false
			track.stalledSince = time.Time{}
			track.lastReportedAt = time.Time{}
			track.lastAdvanceAt = now
			track.lastFinishedBytes = fp.RunningInfo.FinishedFileSize
			track.lastFinishedFiles = fp.RunningInfo.FinishedFileCount
			track.lastProgress = fp.Progress
			track.lastActiveFileSig = activeSig
			continue
		}

		stallDur := now.Sub(track.lastAdvanceAt)
		if stallDur < threshold {
			continue
		}

		firstStall := !track.stalled
		if firstStall {
			track.stalled = true
			track.stalledSince = track.lastAdvanceAt
		}

		warnSummary := buildFolderStallSummary(dirName, fp, live, h.wsConnected, h.lastNonHBEventType, h.lastNonHBEventAt, now, stallDur)
		if stallWarning == "" {
			stallWarning = warnSummary
		}

		if firstStall || now.Sub(track.lastReportedAt) >= repeatInterval {
			track.lastReportedAt = now
			h.appendLogLocked(now, "⚠ "+warnSummary)
			if fp.FolderID > 0 && (track.lastExceptionScanAt.IsZero() || now.Sub(track.lastExceptionScanAt) >= exceptionProbeCooldown) {
				track.lastExceptionScanAt = now
				needExceptionFolders = append(needExceptionFolders, fp)
			}
		}
	}

	// 清理已移除目录的追踪器
	for k := range h.folderStalls {
		if k == "__queue_orphan__" {
			continue
		}
		if _, ok := seenKeys[k]; !ok {
			delete(h.folderStalls, k)
		}
	}

	// 场景兜底：自动队列显示有未暂停的 uploading 条目，但守护进程无任何活跃目录（如 WS 断连或目录停留在 created）
	const orphanKey = "__queue_orphan__"
	activeUnpausedUploading := 0
	for _, it := range assignedItems {
		if it.Status == "uploading" && it.TransferStage != "paused" {
			activeUnpausedUploading++
		}
	}
	if !anyActiveFolder && activeUnpausedUploading > 0 {
		track, exists := h.folderStalls[orphanKey]
		if !exists {
			h.folderStalls[orphanKey] = &folderStallTrack{
				folderName:    "自动上传队列",
				lastAdvanceAt: now,
			}
		} else if stallDur := now.Sub(track.lastAdvanceAt); stallDur >= threshold {
			firstStall := !track.stalled
			if firstStall {
				track.stalled = true
				track.stalledSince = track.lastAdvanceAt
			}
			wsDesc := "已连接"
			if !h.wsConnected {
				wsDesc = "已断开"
			}
			evDesc := "无"
			if h.lastNonHBEventType != "" && !h.lastNonHBEventAt.IsZero() {
				evDesc = fmt.Sprintf("%s(%ds前)", h.lastNonHBEventType, max(int(now.Sub(h.lastNonHBEventAt).Seconds()), 0))
			}
			msg := fmt.Sprintf("网盘上传疑似卡住（队列 %d 条标记上传中但无活跃传输 %ds）· WS=%s · 最近事件=%s",
				activeUnpausedUploading, max(int(stallDur.Seconds()), 1), wsDesc, evDesc)
			if stallWarning == "" {
				stallWarning = msg
			}
			if firstStall || now.Sub(track.lastReportedAt) >= repeatInterval {
				track.lastReportedAt = now
				h.appendLogLocked(now, "⚠ "+msg)
			}
		}
	} else {
		delete(h.folderStalls, orphanKey)
	}

	return stallWarning, needExceptionFolders
}

func buildFolderStallSummary(
	dirName string,
	fp FolderProgress,
	live *liveFolderState,
	wsConnected bool,
	lastGlobalEvType string,
	lastGlobalEvAt time.Time,
	now time.Time,
	stallDur time.Duration,
) string {
	secs := max(int(stallDur.Seconds()), 1)
	parts := []string{
		fmt.Sprintf("网盘上传卡住 %ds：%s", secs, dirName),
		fmt.Sprintf("状态=%s 进度=%.1f%% (%d/%d 文件, %s/%s) 速率=%s/s",
			nonEmptyOr(fp.FolderStatus, "unknown"),
			fp.ProgressPercent,
			fp.RunningInfo.FinishedFileCount,
			fp.RunningInfo.TotalFileCount,
			formatBytesHuman(fp.RunningInfo.FinishedFileSize),
			formatBytesHuman(fp.RunningInfo.TotalSize),
			formatBytesHuman(fp.UploadSpeed),
		),
	}

	// 从 WS 拿取当前卡住的文件、阶段与实时消息
	if live != nil {
		if live.lastFile != "" {
			stage := nonEmptyOr(live.lastFileSpeedType, live.lastFileStatus)
			if stage == "" {
				stage = "transfer"
			}
			parts = append(parts, fmt.Sprintf("WS当前文件=%s (阶段=%s 进度=%d%% 速率=%s/s)",
				live.lastFile, stage, live.lastFileProgress, formatBytesHuman(live.lastFileSpeed)))
		}
		wsMsg := firstNonEmptyStr(live.messageV2, live.message, live.folderMsg)
		if wsMsg != "" {
			parts = append(parts, "WS消息="+wsMsg)
		}
	}
	if fp.FolderMsg != "" {
		if live == nil || (fp.FolderMsg != live.folderMsg && fp.FolderMsg != live.message) {
			parts = append(parts, "目录消息="+fp.FolderMsg)
		}
	}
	if fp.RunningInfo.FailFileCount > 0 {
		parts = append(parts, fmt.Sprintf("失败文件=%d", fp.RunningInfo.FailFileCount))
	}
	if strings.EqualFold(fp.FolderStatus, "listening") && fp.RunningInfo.TotalFileCount == 0 && fp.RunningInfo.TotalSize == 0 {
		parts = append(parts, "疑似空扫描（请检查过滤规则/排除路径或是否已全部同步）")
	}

	wsState := "已连接"
	if !wsConnected {
		wsState = "已断开"
	}
	evType := lastGlobalEvType
	evAt := lastGlobalEvAt
	if live != nil && live.lastEventType != "" && !live.lastEventAt.IsZero() {
		evType = live.lastEventType
		evAt = live.lastEventAt
	}
	if evType != "" && !evAt.IsZero() {
		parts = append(parts, fmt.Sprintf("WS=%s 最近事件=%s(%ds前)", wsState, evType, max(int(now.Sub(evAt).Seconds()), 0)))
	} else {
		parts = append(parts, fmt.Sprintf("WS=%s 最近无传输事件", wsState))
	}
	return strings.Join(parts, " · ")
}

// probeFolderExceptionsAsync 在首次检测到目录卡住时，异步查询守护进程 /api/exception/list 并把文件级错误明细追加进日志。
func (h *Hub) probeFolderExceptionsAsync(ctx context.Context, fp FolderProgress) {
	if h == nil || h.client == nil || fp.FolderID == 0 {
		return
	}
	reqCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	resp, err := h.client.ListExceptions(reqCtx, fp.FolderID, 0, 5)
	if err != nil || resp == nil || resp.Code != 0 || len(resp.Data) == 0 || string(resp.Data) == "null" {
		return
	}
	summary := extractExceptionSummary(resp.Data)
	if summary == "" {
		return
	}
	dirName := displayPathBase(fp.LocalRootPath)
	h.AppendLog(fmt.Sprintf("⚠ [守护进程异常明细] %s：%s", dirName, summary))
}

func extractExceptionSummary(raw json.RawMessage) string {
	var items []map[string]any
	if err := json.Unmarshal(raw, &items); err != nil {
		var wrapper map[string]json.RawMessage
		if json.Unmarshal(raw, &wrapper) != nil {
			return ""
		}
		for _, k := range []string{"List", "Items", "Data", "Exceptions", "list", "items"} {
			if v, ok := wrapper[k]; ok && len(v) > 0 {
				if json.Unmarshal(v, &items) == nil {
					break
				}
			}
		}
	}
	if len(items) == 0 {
		return ""
	}
	parts := make([]string, 0, min(len(items), 3))
	for i, m := range items {
		if i >= 3 {
			break
		}
		file := extractString(m, "Filename", "FileName", "Path", "LocalPath", "RelativePath", "file")
		msg := extractString(m, "Message", "Error", "Reason", "ErrMsg", "Detail", "msg")
		if file != "" && msg != "" {
			parts = append(parts, fmt.Sprintf("%s(%s)", file, msg))
		} else if msg != "" {
			parts = append(parts, msg)
		} else if file != "" {
			parts = append(parts, file)
		}
	}
	if len(parts) == 0 {
		return ""
	}
	if len(items) > 3 {
		return fmt.Sprintf("%s 等共 %d 条异常", strings.Join(parts, "；"), len(items))
	}
	return strings.Join(parts, "；")
}

func buildActiveFilesSignature(files []ActiveFileItem) string {
	if len(files) == 0 {
		return ""
	}
	parts := make([]string, 0, len(files))
	for _, f := range files {
		parts = append(parts, fmt.Sprintf("%s:%s:%s:%d", f.Filename, f.SpeedType, f.TaskStatus, f.Progress))
	}
	sort.Strings(parts)
	return strings.Join(parts, "|")
}

func compactRawDetail(raw json.RawMessage, maxLen int) string {
	s := strings.TrimSpace(string(raw))
	if s == "" || s == "null" || s == "{}" {
		return ""
	}
	s = strings.Join(strings.Fields(s), " ")
	if maxLen > 0 && len(s) > maxLen {
		return s[:maxLen] + "…"
	}
	return s
}

func formatBytesHuman(n int64) string {
	if n <= 0 {
		return "0 B"
	}
	const unit = 1024.0
	v := float64(n)
	switch {
	case v >= unit*unit*unit:
		return fmt.Sprintf("%.2f GiB", v/(unit*unit*unit))
	case v >= unit*unit:
		return fmt.Sprintf("%.2f MiB", v/(unit*unit))
	case v >= unit:
		return fmt.Sprintf("%.1f KiB", v/unit)
	default:
		return fmt.Sprintf("%d B", n)
	}
}

func nonEmptyOr(val, fallback string) string {
	if s := strings.TrimSpace(val); s != "" {
		return s
	}
	return fallback
}

func firstNonEmptyStr(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

// displayPathBase 跨平台提取路径末级目录/文件名（同时兼容 Windows 反斜杠与 POSIX 斜杠）
func displayPathBase(raw string) string {
	s := strings.TrimSpace(strings.ReplaceAll(raw, "\\", "/"))
	s = strings.TrimRight(s, "/")
	if s == "" {
		return ""
	}
	base := path.Base(s)
	if base == "." || base == "/" {
		return strings.TrimSpace(raw)
	}
	return base
}
