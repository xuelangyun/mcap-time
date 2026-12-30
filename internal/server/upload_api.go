package server

import (
	"net/http"
	"strings"

	"mcap-time/internal/uploader"
)

type uploadRootRequest struct {
	Path   string `json:"path"`             // 待打开或添加的上传采集根目录
	Append bool   `json:"append,omitempty"` // 是否追加挂载（false 表示替换现有列表）
}

type uploadEnqueueRequest struct {
	IDs []string `json:"ids"` // 待加入上传队列的数据条目 ID 列表
}

type uploadIDRequest struct {
	ID           string `json:"id"`                     // 单条数据 ID（task/uuid）
	CancelUpload bool   `json:"cancelUpload,omitempty"` // 可选：撤销质检时同步取消尚未完成的自动上传
}

type uploadRetryRequest struct {
	ID        string   `json:"id,omitempty"`        // 单条数据 ID（task/uuid）
	IDs       []string `json:"ids,omitempty"`       // 可选：指定多条待重试数据 ID
	AllFailed bool     `json:"allFailed,omitempty"` // 可选：为 true 时批量重试当前所有上传失败条目
}

type uploadQCSessionRequest struct {
	Active bool `json:"active"` // 是否处于批量质检单条自动上传模式
}

type uploadReconcileRequest struct {
	Retry           bool  `json:"retry"`           // 是否强制重试处于退避期的失败条目
	Enqueue         *bool `json:"enqueue"`         // 是否加入队列并立即开始上传（nil 时默认 true）
	IncludeUploaded bool  `json:"includeUploaded"` // 是否同时复核本地已标“已上传”的条目
}

type uploadPauseRequest struct {
	Mode string `json:"mode,omitempty"` // immediate（立即暂停）| after_active（等待当前上传结束后暂停）
}

type uploadOSSCredentialsRequest struct {
	EpisodeID string `json:"episodeId,omitempty"` // 可选：指定用于申请 STS 凭据的合格条目 ID
}

type ejectFSRequest struct {
	Path  string   `json:"path,omitempty"`  // 单个目标目录路径
	Paths []string `json:"paths,omitempty"` // 多个目标目录路径（按物理磁盘去重）
}

type ejectFSResponse struct {
	OK           bool     `json:"ok"`
	DiskLabel    string   `json:"diskLabel,omitempty"`
	EjectedDisks []string `json:"ejectedDisks,omitempty"`
	EjectedRoots []string `json:"ejectedRoots,omitempty"`
	Offline      bool     `json:"offline,omitempty"`
	Message      string   `json:"message"`
}

// registerUploadRoutes 注册独立「数据上传」模块的 HTTP 接口与 SSE 事件流
func registerUploadRoutes(mux *http.ServeMux, mgr *uploader.Manager) {
	unavailable := func(w http.ResponseWriter) {
		writeJSON(w, http.StatusServiceUnavailable, errorResponse{Error: "上传模块未初始化"})
	}

	mux.HandleFunc("GET /api/upload/state", func(w http.ResponseWriter, r *http.Request) {
		if mgr == nil {
			unavailable(w)
			return
		}
		writeJSON(w, http.StatusOK, mgr.State())
	})

	mux.HandleFunc("GET /api/upload/events", func(w http.ResponseWriter, r *http.Request) {
		if mgr == nil {
			unavailable(w)
			return
		}
		mgr.ServeSSE(w, r)
	})

	mux.HandleFunc("POST /api/upload/auth/login", func(w http.ResponseWriter, r *http.Request) {
		if mgr == nil {
			unavailable(w)
			return
		}
		var req uploader.LoginRequest
		if err := decodeJSONBody(r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		req.Username = strings.TrimSpace(req.Username)
		if req.Username == "" || req.Password == "" {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: "请输入账号和密码"})
			return
		}
		state, err := mgr.Login(r.Context(), req)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, state)
	})

	mux.HandleFunc("POST /api/upload/auth/register", func(w http.ResponseWriter, r *http.Request) {
		if mgr == nil {
			unavailable(w)
			return
		}
		var req uploader.RegisterRequest
		if err := decodeJSONBody(r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		req.Username = strings.TrimSpace(req.Username)
		req.Supplier = strings.TrimSpace(req.Supplier)
		if req.Username == "" || req.Password == "" || req.Supplier == "" {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: "请完整填写账号、密码和所属供应商"})
			return
		}
		state, err := mgr.Register(r.Context(), req)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, state)
	})

	mux.HandleFunc("POST /api/upload/auth/logout", func(w http.ResponseWriter, r *http.Request) {
		if mgr == nil {
			unavailable(w)
			return
		}
		state, err := mgr.Logout(r.Context())
		if err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, state)
	})

	mux.HandleFunc("POST /api/upload/auth/refresh", func(w http.ResponseWriter, r *http.Request) {
		if mgr == nil {
			unavailable(w)
			return
		}
		state, err := mgr.RefreshCloud(r.Context())
		if err != nil {
			writeJSON(w, http.StatusBadGateway, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, state)
	})

	mux.HandleFunc("POST /api/upload/settings", func(w http.ResponseWriter, r *http.Request) {
		if mgr == nil {
			unavailable(w)
			return
		}
		var req uploader.UploadSettings
		if err := decodeJSONBody(r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		saved, err := mgr.UpdateSettings(req)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, saved)
	})

	mux.HandleFunc("POST /api/upload/root", func(w http.ResponseWriter, r *http.Request) {
		if mgr == nil {
			unavailable(w)
			return
		}
		var req uploadRootRequest
		if err := decodeJSONBody(r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		var (
			state uploader.LiveStateSnapshot
			err   error
		)
		if req.Append {
			state, err = mgr.AddRoot(r.Context(), req.Path)
		} else {
			state, err = mgr.OpenRoot(r.Context(), req.Path)
		}
		if err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, state)
	})

	mux.HandleFunc("POST /api/upload/roots/add", func(w http.ResponseWriter, r *http.Request) {
		if mgr == nil {
			unavailable(w)
			return
		}
		var req uploadRootRequest
		if err := decodeJSONBody(r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		state, err := mgr.AddRoot(r.Context(), req.Path)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, state)
	})

	mux.HandleFunc("POST /api/upload/roots/remove", func(w http.ResponseWriter, r *http.Request) {
		if mgr == nil {
			unavailable(w)
			return
		}
		var req uploadRootRequest
		if err := decodeJSONBody(r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		if strings.TrimSpace(req.Path) != "" {
			globalQCMedia.EvictPath(r.Context(), req.Path)
		}
		state, err := mgr.RemoveRoot(r.Context(), req.Path)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, state)
	})

	mux.HandleFunc("POST /api/upload/roots/eject", func(w http.ResponseWriter, r *http.Request) {
		if mgr == nil {
			unavailable(w)
			return
		}
		var req uploadRootRequest
		if err := decodeJSONBody(r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		for _, dir := range mgr.RelatedRootsForDisk(req.Path) {
			globalQCMedia.EvictPath(r.Context(), dir)
		}
		res, err := mgr.SafeEjectRoot(r.Context(), req.Path)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, res)
	})

	mux.HandleFunc("POST /api/upload/roots/eject-all", func(w http.ResponseWriter, r *http.Request) {
		if mgr == nil {
			unavailable(w)
			return
		}
		for _, dir := range mgr.MountedRoots() {
			globalQCMedia.EvictPath(r.Context(), dir)
		}
		res, err := mgr.SafeEjectAllRoots(r.Context())
		if err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, res)
	})

	mux.HandleFunc("POST /api/upload/refresh", func(w http.ResponseWriter, r *http.Request) {
		if mgr == nil {
			unavailable(w)
			return
		}
		state, err := mgr.RefreshLibrary(r.Context())
		if err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, state)
	})

	mux.HandleFunc("POST /api/upload/reconcile", func(w http.ResponseWriter, r *http.Request) {
		if mgr == nil {
			unavailable(w)
			return
		}
		var req uploadReconcileRequest
		if r.ContentLength != 0 {
			_ = decodeJSONBody(r, &req)
		}
		enqueue := true
		if req.Enqueue != nil {
			enqueue = *req.Enqueue
		}
		res, err := mgr.Reconcile(r.Context(), uploader.ReconcileOptions{
			Retry:           req.Retry,
			Enqueue:         enqueue,
			IncludeUploaded: req.IncludeUploaded,
		})
		if err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, res)
	})

	mux.HandleFunc("POST /api/upload/oss/credentials", func(w http.ResponseWriter, r *http.Request) {
		if mgr == nil {
			unavailable(w)
			return
		}
		var req uploadOSSCredentialsRequest
		if r.ContentLength != 0 {
			_ = decodeJSONBody(r, &req)
		}
		state, err := mgr.FetchOSSCredentials(r.Context(), req.EpisodeID)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, state)
	})

	mux.HandleFunc("POST /api/upload/enqueue", func(w http.ResponseWriter, r *http.Request) {
		if mgr == nil {
			unavailable(w)
			return
		}
		var req uploadEnqueueRequest
		if err := decodeJSONBody(r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		if len(req.IDs) == 0 {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: "请选择至少一条合格数据"})
			return
		}
		res, err := mgr.EnqueueIDs(req.IDs)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, res)
	})

	mux.HandleFunc("POST /api/upload/retry", func(w http.ResponseWriter, r *http.Request) {
		if mgr == nil {
			unavailable(w)
			return
		}
		var req uploadRetryRequest
		if r.ContentLength != 0 {
			if err := decodeJSONBody(r, &req); err != nil {
				writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
				return
			}
		}
		var (
			res uploader.ReconcileResult
			err error
		)
		if req.AllFailed || len(req.IDs) > 0 {
			res, err = mgr.RetryFailed(req.IDs)
		} else if strings.TrimSpace(req.ID) != "" {
			res, err = mgr.RetryID(req.ID)
		} else {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: "缺少数据条目 ID"})
			return
		}
		if err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, res)
	})

	mux.HandleFunc("POST /api/upload/retry-failed", func(w http.ResponseWriter, r *http.Request) {
		if mgr == nil {
			unavailable(w)
			return
		}
		var req uploadEnqueueRequest
		if r.ContentLength != 0 {
			if err := decodeJSONBody(r, &req); err != nil {
				writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
				return
			}
		}
		res, err := mgr.RetryFailed(req.IDs)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, res)
	})

	mux.HandleFunc("POST /api/upload/pause", func(w http.ResponseWriter, r *http.Request) {
		if mgr == nil {
			unavailable(w)
			return
		}
		var req uploadPauseRequest
		if r.ContentLength != 0 {
			_ = decodeJSONBody(r, &req)
		}
		writeJSON(w, http.StatusOK, mgr.PauseWithMode(req.Mode))
	})

	mux.HandleFunc("POST /api/upload/resume", func(w http.ResponseWriter, r *http.Request) {
		if mgr == nil {
			unavailable(w)
			return
		}
		writeJSON(w, http.StatusOK, mgr.ResumeAll())
	})

	mux.HandleFunc("POST /api/upload/cancel", func(w http.ResponseWriter, r *http.Request) {
		if mgr == nil {
			unavailable(w)
			return
		}
		var req uploadIDRequest
		if err := decodeJSONBody(r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		if strings.TrimSpace(req.ID) == "" {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: "缺少数据条目 ID"})
			return
		}
		writeJSON(w, http.StatusOK, mgr.CancelID(req.ID))
	})

	mux.HandleFunc("POST /api/upload/logs/clear", func(w http.ResponseWriter, r *http.Request) {
		if mgr == nil {
			unavailable(w)
			return
		}
		mgr.ClearLogs()
		writeJSON(w, http.StatusOK, okResponse{OK: true, Message: "日志已清空"})
	})

	mux.HandleFunc("POST /api/upload/review", func(w http.ResponseWriter, r *http.Request) {
		if mgr == nil {
			unavailable(w)
			return
		}
		var req uploader.ManualReviewRequest
		if err := decodeJSONBody(r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		if epDir := mgr.EpisodeDirectory(req.ID); epDir != "" {
			if strings.EqualFold(strings.TrimSpace(req.Status), "fail") || strings.Contains(strings.ToLower(epDir), "fail_data") {
				globalQCMedia.EvictPath(r.Context(), epDir)
			}
		}
		res, err := mgr.ManualReview(r.Context(), req)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, res)
	})

	mux.HandleFunc("POST /api/upload/review/undo", func(w http.ResponseWriter, r *http.Request) {
		if mgr == nil {
			unavailable(w)
			return
		}
		var req uploadIDRequest
		if err := decodeJSONBody(r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		if epDir := mgr.EpisodeDirectory(req.ID); epDir != "" && strings.Contains(strings.ToLower(epDir), "fail_data") {
			globalQCMedia.EvictPath(r.Context(), epDir)
		}
		res, err := mgr.UndoManualReviewWithOptions(r.Context(), req.ID, req.CancelUpload)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, res)
	})

	mux.HandleFunc("POST /api/upload/qc/session", func(w http.ResponseWriter, r *http.Request) {
		if mgr == nil {
			unavailable(w)
			return
		}
		var req uploadQCSessionRequest
		if err := decodeJSONBody(r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, mgr.SetBatchQCMode(req.Active))
	})

	mux.HandleFunc("GET /api/upload/tasks", func(w http.ResponseWriter, r *http.Request) {
		if mgr == nil {
			unavailable(w)
			return
		}
		q := strings.TrimSpace(r.URL.Query().Get("q"))
		allFlag := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("all")))
		includeAll := allFlag == "1" || allFlag == "true" || q != ""
		writeJSON(w, http.StatusOK, mgr.SearchCloudTasks(q, includeAll))
	})
}
