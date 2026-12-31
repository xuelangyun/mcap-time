package server

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"mcap-time/internal/netdisk"
	"mcap-time/internal/statsdb"
)

func netdiskRespError(resp *netdisk.BaseResponse) string {
	if resp == nil || resp.Code == 0 {
		return ""
	}
	return fmt.Sprintf("错误码 %d: %s", resp.Code, resp.Message)
}

// registerNetdiskRoutes 注册网盘上传模块的 HTTP 与 SSE 路由
func registerNetdiskRoutes(mux *http.ServeMux, mgr *netdisk.Manager) {
	requireMgr := func(w http.ResponseWriter) bool {
		if mgr == nil {
			writeJSON(w, http.StatusServiceUnavailable, errorResponse{Error: "网盘上传模块未初始化"})
			return false
		}
		return true
	}

	// 读取完整网盘配置与书签
	mux.HandleFunc("GET /api/netdisk/config", func(w http.ResponseWriter, r *http.Request) {
		if !requireMgr(w) {
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":     true,
			"config": mgr.GetConfig(),
		})
	})

	// 保存守护进程连接、低 I/O 调优与 Hosts 映射配置
	mux.HandleFunc("POST /api/netdisk/config/daemon", func(w http.ResponseWriter, r *http.Request) {
		if !requireMgr(w) {
			return
		}
		var req netdisk.DaemonSettingsUpdate
		if err := decodeJSONBody(r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		cfg, applied, msg, err := mgr.UpdateDaemonSettings(r.Context(), req)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":                 true,
			"config":             cfg,
			"uploadRouteApplied": applied,
			"uploadRouteMessage": msg,
		})
	})

	// 保存「OSS 上传完成后自动上传网盘」开关与默认云端目标目录
	mux.HandleFunc("POST /api/netdisk/config/auto-upload", func(w http.ResponseWriter, r *http.Request) {
		if !requireMgr(w) {
			return
		}
		var req netdisk.AutoUploadSettingsUpdate
		if err := decodeJSONBody(r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		cfg, err := mgr.UpdateAutoUploadSettings(req)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":     true,
			"config": cfg,
		})
	})

	// 自动分配队列操作：立即开始上传（含哈希去重）与重新校验哈希
	mux.HandleFunc("POST /api/netdisk/assigned/start", func(w http.ResponseWriter, r *http.Request) {
		if !requireMgr(w) {
			return
		}
		startCtx, cancel := context.WithTimeout(r.Context(), 120*time.Second)
		defer cancel()
		res := mgr.StartAutoUploadAssigned(startCtx, 0, true)
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":     res.Status == "started" || res.Status == "all_duplicate",
			"result": res,
			"error": func() string {
				if res.Status == "started" || res.Status == "all_duplicate" {
					return ""
				}
				return res.Message
			}(),
		})
	})

	mux.HandleFunc("POST /api/netdisk/assigned/pause", func(w http.ResponseWriter, r *http.Request) {
		if !requireMgr(w) {
			return
		}
		n, err := mgr.PauseAllSyncFolders(r.Context())
		if err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":     true,
			"paused": n,
		})
	})

	mux.HandleFunc("POST /api/netdisk/assigned/resume", func(w http.ResponseWriter, r *http.Request) {
		if !requireMgr(w) {
			return
		}
		n, err := mgr.ResumeAllSyncFolders(r.Context())
		if err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":      true,
			"resumed": n,
		})
	})

	// 保存自定义网盘 SDK ClientID / ClientSecret
	mux.HandleFunc("POST /api/netdisk/config/sdk-client", func(w http.ResponseWriter, r *http.Request) {
		if !requireMgr(w) {
			return
		}
		var req struct {
			ClientID     string `json:"clientId"`
			ClientSecret string `json:"clientSecret"`
			ClearSecret  bool   `json:"clearSecret"`
		}
		if err := decodeJSONBody(r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		if req.ClearSecret {
			_ = mgr.Store().ClearNetdiskSDKClientSecret()
		}
		if err := mgr.Store().SaveNetdiskSDKClientCredentials(req.ClientID, req.ClientSecret); err != nil {
			writeJSON(w, http.StatusInternalServerError, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":     true,
			"config": mgr.GetConfig(),
		})
	})

	// 实时快照与 SSE 推送流
	mux.HandleFunc("GET /api/netdisk/snapshot", func(w http.ResponseWriter, r *http.Request) {
		if !requireMgr(w) {
			return
		}
		writeJSON(w, http.StatusOK, mgr.Hub().EnsureFresh(r.Context()))
	})

	mux.HandleFunc("GET /api/netdisk/events", func(w http.ResponseWriter, r *http.Request) {
		if !requireMgr(w) {
			return
		}
		flusher, ok := w.(http.Flusher)
		if !ok {
			writeJSON(w, http.StatusInternalServerError, errorResponse{Error: "当前环境不支持 SSE 推送"})
			return
		}

		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")
		w.Header().Set("X-Accel-Buffering", "no")

		if initial, err := json.Marshal(mgr.Hub().GetSnapshot()); err == nil {
			_, _ = fmt.Fprintf(w, "event: snapshot\ndata: %s\n\n", initial)
			flusher.Flush()
		}
		logSeq, initLogs := mgr.Hub().LogsSnapshot()
		if logBytes, err := json.Marshal(netdisk.NetdiskLogPayload{
			Seq:   logSeq,
			Logs:  initLogs,
			Reset: true,
		}); err == nil {
			_, _ = fmt.Fprintf(w, "event: log\ndata: %s\n\n", logBytes)
			flusher.Flush()
		}

		subID, ch := mgr.Hub().Subscribe()
		defer mgr.Hub().Unsubscribe(subID)

		keepAlive := time.NewTicker(15 * time.Second)
		defer keepAlive.Stop()

		for {
			select {
			case <-r.Context().Done():
				return
			case <-keepAlive.C:
				_, _ = fmt.Fprint(w, ": ping\n\n")
				flusher.Flush()
			case msg, open := <-ch:
				if !open {
					return
				}
				_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", msg.Event, msg.Data)
				flusher.Flush()
			}
		}
	})

	// 网盘实时诊断与卡顿日志（WS 事件 + 卡住检测）
	mux.HandleFunc("GET /api/netdisk/logs", func(w http.ResponseWriter, r *http.Request) {
		if !requireMgr(w) {
			return
		}
		seq, logs := mgr.Hub().LogsSnapshot()
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":   true,
			"seq":  seq,
			"logs": logs,
		})
	})

	mux.HandleFunc("POST /api/netdisk/logs/clear", func(w http.ResponseWriter, r *http.Request) {
		if !requireMgr(w) {
			return
		}
		mgr.Hub().ClearLogs()
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	})

	// 网盘账号管理（列表/保存/删除/一键激活）
	mux.HandleFunc("GET /api/netdisk/accounts", func(w http.ResponseWriter, r *http.Request) {
		if !requireMgr(w) {
			return
		}
		list, err := mgr.Store().ListNetdiskAccounts()
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "accounts": list})
	})

	mux.HandleFunc("POST /api/netdisk/accounts", func(w http.ResponseWriter, r *http.Request) {
		if !requireMgr(w) {
			return
		}
		var acc statsdb.NetdiskAccount
		if err := decodeJSONBody(r, &acc); err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		saved, err := mgr.Store().SaveNetdiskAccount(acc)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		list, _ := mgr.Store().ListNetdiskAccounts()
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "account": saved, "accounts": list})
	})

	mux.HandleFunc("DELETE /api/netdisk/accounts", func(w http.ResponseWriter, r *http.Request) {
		if !requireMgr(w) {
			return
		}
		id := strings.TrimSpace(r.URL.Query().Get("id"))
		if id == "" {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: "缺少账号 id"})
			return
		}
		if err := mgr.Store().DeleteNetdiskAccount(id); err != nil {
			writeJSON(w, http.StatusInternalServerError, errorResponse{Error: err.Error()})
			return
		}
		list, _ := mgr.Store().ListNetdiskAccounts()
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "accounts": list})
	})

	mux.HandleFunc("POST /api/netdisk/accounts/activate", func(w http.ResponseWriter, r *http.Request) {
		if !requireMgr(w) {
			return
		}
		var req struct {
			ID string `json:"id"`
		}
		if err := decodeJSONBody(r, &req); err != nil || strings.TrimSpace(req.ID) == "" {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: "缺少账号 id"})
			return
		}
		resp, accounts, err := mgr.ActivateAccount(r.Context(), req.ID)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":       resp.Code == 0,
			"response": resp,
			"accounts": accounts,
			"error":    netdiskRespError(resp),
		})
	})

	// 登录初始化、注销与连通性测试
	mux.HandleFunc("POST /api/netdisk/auth/init", func(w http.ResponseWriter, r *http.Request) {
		if !requireMgr(w) {
			return
		}
		var req netdisk.AuthInitRequest
		if err := decodeJSONBody(r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		resp, accounts, err := mgr.InitAuth(r.Context(), req)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":       resp.Code == 0,
			"response": resp,
			"accounts": accounts,
			"error":    netdiskRespError(resp),
		})
	})

	mux.HandleFunc("POST /api/netdisk/auth/test", func(w http.ResponseWriter, r *http.Request) {
		if !requireMgr(w) {
			return
		}
		var req netdisk.AuthInitRequest
		_ = decodeJSONBody(r, &req)
		elapsedMs, err := mgr.TestConnection(r.Context(), req)
		if err != nil {
			writeJSON(w, http.StatusOK, map[string]any{
				"ok":         false,
				"latencyMs":  elapsedMs,
				"needConfig": errors.Is(err, netdisk.ErrNeedClientSecret),
				"error":      err.Error(),
			})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":        true,
			"latencyMs": elapsedMs,
			"message":   fmt.Sprintf("连接正常 · %d ms", elapsedMs),
		})
	})

	mux.HandleFunc("POST /api/netdisk/auth/logout", func(w http.ResponseWriter, r *http.Request) {
		if !requireMgr(w) {
			return
		}
		resp, err := mgr.LogoutAuth(r.Context())
		if err != nil {
			writeJSON(w, http.StatusBadGateway, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":       resp.Code == 0,
			"response": resp,
			"error":    netdiskRespError(resp),
		})
	})

	// 线路热切换、限速与并发设置
	mux.HandleFunc("POST /api/netdisk/settings/upload-route", func(w http.ResponseWriter, r *http.Request) {
		if !requireMgr(w) {
			return
		}
		var req struct {
			Mode          string                       `json:"mode"`
			HostsMappings []statsdb.NetdiskHostMapping `json:"hostsMappings,omitempty"`
		}
		if err := decodeJSONBody(r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		cfg, applied, msg, err := mgr.SwitchUploadRoute(r.Context(), req.Mode, req.HostsMappings)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, errorResponse{Error: err.Error()})
			return
		}
		effMode, leaseSt := mgr.IntranetLeaseSnapshot()
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":            true,
			"mode":          cfg.UploadRouteMode,
			"effectiveMode": effMode,
			"intranetLease": leaseSt,
			"applied":       applied,
			"message":       msg,
			"config":        cfg,
		})
	})

	mux.HandleFunc("POST /api/netdisk/settings/speed-limit", func(w http.ResponseWriter, r *http.Request) {
		if !requireMgr(w) {
			return
		}
		var req netdisk.SpeedLimit
		if err := decodeJSONBody(r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		_, _ = mgr.Store().UpdateNetdiskConfig(func(c *statsdb.NetdiskConfig) {
			c.UploadSpeedLimitMB = float64(req.UploadLimit) / (1024 * 1024)
		})
		resp, err := mgr.DaemonClient().SetSpeedLimit(r.Context(), req)
		if err != nil {
			writeJSON(w, http.StatusBadGateway, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":       resp.Code == 0,
			"response": resp,
			"error":    netdiskRespError(resp),
		})
	})

	mux.HandleFunc("POST /api/netdisk/settings/concurrent-limit", func(w http.ResponseWriter, r *http.Request) {
		if !requireMgr(w) {
			return
		}
		var req netdisk.TransferConcurrentLimit
		if err := decodeJSONBody(r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		if req.UploadConcurrentLimit > 0 {
			_, _ = mgr.Store().UpdateNetdiskConfig(func(c *statsdb.NetdiskConfig) {
				c.UploadConcLimit = req.UploadConcurrentLimit
			})
		}
		resp, err := mgr.DaemonClient().SetTransferConcurrentLimit(r.Context(), req)
		if err != nil {
			writeJSON(w, http.StatusBadGateway, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":       resp.Code == 0,
			"response": resp,
			"error":    netdiskRespError(resp),
		})
	})

	// 守护进程生命周期与日志
	mux.HandleFunc("POST /api/netdisk/daemon/start", func(w http.ResponseWriter, r *http.Request) {
		if !requireMgr(w) {
			return
		}
		proc, err := mgr.StartDaemon()
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "process": proc})
	})

	mux.HandleFunc("POST /api/netdisk/daemon/stop", func(w http.ResponseWriter, r *http.Request) {
		if !requireMgr(w) {
			return
		}
		proc := mgr.StopDaemon()
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "process": proc})
	})

	mux.HandleFunc("POST /api/netdisk/daemon/restart", func(w http.ResponseWriter, r *http.Request) {
		if !requireMgr(w) {
			return
		}
		proc, err := mgr.RestartDaemon()
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "process": proc})
	})

	mux.HandleFunc("GET /api/netdisk/daemon/logs", func(w http.ResponseWriter, r *http.Request) {
		if !requireMgr(w) {
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":    true,
			"lines": mgr.DaemonManager().ReadRecentLogs(150),
		})
	})

	mux.HandleFunc("POST /api/netdisk/daemon/clean-logs", func(w http.ResponseWriter, r *http.Request) {
		if !requireMgr(w) {
			return
		}
		removed, freed := mgr.DaemonManager().CleanOldLogs()
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":         true,
			"removed":    removed,
			"freedBytes": freed,
		})
	})

	mux.HandleFunc("POST /api/netdisk/daemon/safe-exit", func(w http.ResponseWriter, r *http.Request) {
		if !requireMgr(w) {
			return
		}
		opts := netdisk.SafeExitOptions{LogoutSDK: true}
		var req struct {
			LogoutSDK        *bool `json:"logoutSdk"`
			DiscardLocalEdit bool  `json:"discardLocalEdit"`
		}
		if err := decodeJSONBody(r, &req); err == nil {
			if req.LogoutSDK != nil {
				opts.LogoutSDK = *req.LogoutSDK
			}
			opts.DiscardLocalEdit = req.DiscardLocalEdit
		}
		exitCtx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
		defer cancel()
		summary := mgr.SafeExitWithOptions(exitCtx, opts)
		errMsg := ""
		if summary.Blocked {
			errMsg = summary.Message
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":      !summary.Blocked,
			"summary": summary,
			"error":   errMsg,
		})
	})

	// 常用云端目录书签
	mux.HandleFunc("GET /api/netdisk/bookmarks", func(w http.ResponseWriter, r *http.Request) {
		if !requireMgr(w) {
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":        true,
			"bookmarks": mgr.Store().ListNetdiskBookmarks(),
		})
	})

	mux.HandleFunc("POST /api/netdisk/bookmarks", func(w http.ResponseWriter, r *http.Request) {
		if !requireMgr(w) {
			return
		}
		var bm statsdb.NetdiskBookmark
		if err := decodeJSONBody(r, &bm); err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		saved, err := mgr.Store().AddNetdiskBookmark(bm)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":        true,
			"bookmark":  saved,
			"bookmarks": mgr.Store().ListNetdiskBookmarks(),
		})
	})

	mux.HandleFunc("DELETE /api/netdisk/bookmarks", func(w http.ResponseWriter, r *http.Request) {
		if !requireMgr(w) {
			return
		}
		id := strings.TrimSpace(r.URL.Query().Get("id"))
		if id == "" {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: "缺少书签 id"})
			return
		}
		if err := mgr.Store().DeleteNetdiskBookmark(id); err != nil {
			writeJSON(w, http.StatusInternalServerError, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":        true,
			"bookmarks": mgr.Store().ListNetdiskBookmarks(),
		})
	})

	// 本地与云端目录树浏览
	mux.HandleFunc("GET /api/netdisk/local/fs", func(w http.ResponseWriter, r *http.Request) {
		dirPath := r.URL.Query().Get("path")
		includeFiles := r.URL.Query().Get("files") == "1" || strings.EqualFold(r.URL.Query().Get("files"), "true")
		keyword := r.URL.Query().Get("q")
		res, err := netdisk.ListLocalFS(dirPath, includeFiles, keyword)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "data": res})
	})

	mux.HandleFunc("GET /api/netdisk/cloud/fs", func(w http.ResponseWriter, r *http.Request) {
		if !requireMgr(w) {
			return
		}
		parentID, _ := strconv.ParseInt(strings.TrimSpace(r.URL.Query().Get("parentId")), 10, 64)
		space := strings.TrimSpace(r.URL.Query().Get("space"))
		curPath := r.URL.Query().Get("path")
		includeFiles := r.URL.Query().Get("files") == "1" || strings.EqualFold(r.URL.Query().Get("files"), "true")
		keyword := r.URL.Query().Get("q")

		res, err := mgr.ListCloudDir(r.Context(), space, parentID, curPath, includeFiles, keyword)
		if err != nil {
			writeJSON(w, http.StatusOK, map[string]any{
				"ok":         false,
				"needConfig": errors.Is(err, netdisk.ErrNeedClientSecret) || strings.Contains(err.Error(), "网盘设置"),
				"error":      err.Error(),
			})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "data": res})
	})

	mux.HandleFunc("POST /api/netdisk/cloud/mkdir", func(w http.ResponseWriter, r *http.Request) {
		if !requireMgr(w) {
			return
		}
		var req struct {
			ParentID    int64  `json:"parentId"`
			CurrentPath string `json:"currentPath"`
			Name        string `json:"name"`
		}
		if err := decodeJSONBody(r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		created, err := mgr.MkdirCloud(r.Context(), req.ParentID, req.CurrentPath, req.Name)
		if err != nil {
			writeJSON(w, http.StatusBadGateway, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "entry": created})
	})

	mux.HandleFunc("GET /api/netdisk/cloud/resolve", func(w http.ResponseWriter, r *http.Request) {
		if !requireMgr(w) {
			return
		}
		res, err := mgr.ResolveCloudPath(r.Context(), r.URL.Query().Get("space"), r.URL.Query().Get("path"))
		if err != nil {
			writeJSON(w, http.StatusOK, map[string]any{
				"ok":         false,
				"needConfig": errors.Is(err, netdisk.ErrNeedClientSecret),
				"error":      err.Error(),
			})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "data": res})
	})

	// 同步目录任务创建、重叠检查与控制
	mux.HandleFunc("POST /api/netdisk/folders/check-overlap", func(w http.ResponseWriter, r *http.Request) {
		if !requireMgr(w) {
			return
		}
		var req struct {
			Paths []string `json:"paths"`
		}
		if err := decodeJSONBody(r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":      true,
			"results": mgr.CheckOverlaps(r.Context(), req.Paths),
		})
	})

	mux.HandleFunc("POST /api/netdisk/folders/batch-create", func(w http.ResponseWriter, r *http.Request) {
		if !requireMgr(w) {
			return
		}
		var req struct {
			Items []netdisk.BatchFolderItem `json:"items"`
		}
		if err := decodeJSONBody(r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		if len(req.Items) == 0 {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: "请至少选择一组本地源文件夹和云端目的文件夹"})
			return
		}
		results, succeeded := mgr.BatchCreateFolders(r.Context(), req.Items)
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":        succeeded > 0,
			"total":     len(req.Items),
			"succeeded": succeeded,
			"failed":    len(req.Items) - succeeded,
			"results":   results,
		})
	})

	handleFolderOp := func(w http.ResponseWriter, r *http.Request, action, recordStatus string, op func(context.Context, string) (*netdisk.BaseResponse, error)) {
		if !requireMgr(w) {
			return
		}
		var req struct {
			LocalRootPath string `json:"localRootPath"`
		}
		if err := decodeJSONBody(r, &req); err != nil || strings.TrimSpace(req.LocalRootPath) == "" {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: "localRootPath 不能为空"})
			return
		}
		resp, err := op(r.Context(), req.LocalRootPath)
		if err != nil {
			writeJSON(w, http.StatusBadGateway, errorResponse{Error: err.Error()})
			return
		}
		if resp.Code == 0 {
			mgr.Store().MarkNetdiskFolderRecordStatus(req.LocalRootPath, recordStatus, "操作: "+action)
		}
		mgr.Hub().TriggerRefresh()
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":       resp.Code == 0,
			"response": resp,
			"error":    netdiskRespError(resp),
		})
	}

	mux.HandleFunc("POST /api/netdisk/folders/start", func(w http.ResponseWriter, r *http.Request) {
		handleFolderOp(w, r, "start", "scanning", mgr.DaemonClient().StartFolder)
	})
	mux.HandleFunc("POST /api/netdisk/folders/stop", func(w http.ResponseWriter, r *http.Request) {
		handleFolderOp(w, r, "stop", "stopped", mgr.DaemonClient().StopFolder)
	})
	mux.HandleFunc("POST /api/netdisk/folders/delete", func(w http.ResponseWriter, r *http.Request) {
		handleFolderOp(w, r, "delete", "deleted", mgr.DaemonClient().DeleteFolder)
	})

	mux.HandleFunc("GET /api/netdisk/folders/exceptions", func(w http.ResponseWriter, r *http.Request) {
		if !requireMgr(w) {
			return
		}
		folderID, err := strconv.ParseUint(r.URL.Query().Get("folderId"), 10, 64)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: "无效的 folderId"})
			return
		}
		offset, _ := strconv.Atoi(r.URL.Query().Get("offset"))
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		resp, err := mgr.DaemonClient().ListExceptions(r.Context(), folderID, offset, limit)
		if err != nil {
			writeJSON(w, http.StatusBadGateway, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": resp.Code == 0, "response": resp, "error": netdiskRespError(resp)})
	})

	// 单次批量上传与传输队列控制
	mux.HandleFunc("POST /api/netdisk/transfer/batch-upload", func(w http.ResponseWriter, r *http.Request) {
		if !requireMgr(w) {
			return
		}
		var req netdisk.BatchUploadRequest
		if err := decodeJSONBody(r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		results, succeeded, err := mgr.BatchUpload(r.Context(), req)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":        succeeded > 0,
			"total":     len(req.DestList),
			"succeeded": succeeded,
			"results":   results,
		})
	})

	mux.HandleFunc("POST /api/netdisk/transfer/action", func(w http.ResponseWriter, r *http.Request) {
		if !requireMgr(w) {
			return
		}
		var req struct {
			Action  string          `json:"action"`
			Payload json.RawMessage `json:"payload"`
		}
		if err := decodeJSONBody(r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		resp, err := mgr.TransferAction(r.Context(), req.Action, req.Payload)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":       resp.Code == 0,
			"response": resp,
			"error":    netdiskRespError(resp),
		})
	})

	// SQLite 历史任务查询、删除与 CSV 导出
	mux.HandleFunc("GET /api/netdisk/records/tasks", func(w http.ResponseWriter, r *http.Request) {
		if !requireMgr(w) {
			return
		}
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		offset, _ := strconv.Atoi(r.URL.Query().Get("offset"))
		items, total, err := mgr.Store().ListNetdiskTaskRecords(statsdb.NetdiskTaskRecordFilter{
			TaskType: r.URL.Query().Get("taskType"),
			Status:   r.URL.Query().Get("status"),
			Keyword:  r.URL.Query().Get("q"),
			Limit:    limit,
			Offset:   offset,
		})
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":    true,
			"total": total,
			"items": items,
			"stats": mgr.Store().GetNetdiskRecordStats(),
		})
	})

	mux.HandleFunc("DELETE /api/netdisk/records/tasks", func(w http.ResponseWriter, r *http.Request) {
		if !requireMgr(w) {
			return
		}
		id, _ := strconv.ParseInt(r.URL.Query().Get("id"), 10, 64)
		if err := mgr.Store().DeleteNetdiskTaskRecord(id); err != nil {
			writeJSON(w, http.StatusInternalServerError, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	})

	mux.HandleFunc("GET /api/netdisk/records/tasks/export", func(w http.ResponseWriter, r *http.Request) {
		if !requireMgr(w) {
			return
		}
		items, _, err := mgr.Store().ListNetdiskTaskRecords(statsdb.NetdiskTaskRecordFilter{
			TaskType: r.URL.Query().Get("taskType"),
			Status:   r.URL.Query().Get("status"),
			Keyword:  r.URL.Query().Get("q"),
			Limit:    500,
			Offset:   0,
		})
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, errorResponse{Error: err.Error()})
			return
		}
		w.Header().Set("Content-Type", "text/csv; charset=utf-8")
		w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=\"netdisk-upload-records-%s.csv\"", time.Now().Format("20060102-150405")))
		_, _ = w.Write([]byte{0xEF, 0xBB, 0xBF})
		cw := csv.NewWriter(w)
		_ = cw.Write([]string{"ID", "任务类型", "源路径", "云端目的路径", "云端ID", "状态", "进度(%)", "已完成文件", "总文件", "已完成字节", "总字节", "消息", "创建时间", "更新时间"})
		for _, it := range items {
			_ = cw.Write([]string{
				strconv.FormatInt(it.ID, 10),
				it.TaskType,
				it.SourcePath,
				it.DestPath,
				strconv.FormatInt(it.RemoteFileID, 10),
				it.Status,
				strconv.Itoa(it.Progress),
				strconv.FormatInt(it.FinishedFiles, 10),
				strconv.FormatInt(it.TotalFiles, 10),
				strconv.FormatInt(it.FinishedBytes, 10),
				strconv.FormatInt(it.TotalBytes, 10),
				it.Message,
				time.Unix(it.CreatedAt, 0).Format("2006-01-02 15:04:05"),
				time.Unix(it.UpdatedAt, 0).Format("2006-01-02 15:04:05"),
			})
		}
		cw.Flush()
	})
}
