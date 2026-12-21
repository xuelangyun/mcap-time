package server

import (
	"encoding/json"
	"io"
	"net/http"

	"mcap-time/internal/selfupdate"
)

type updateProxyRequest struct {
	Proxy *string `json:"proxy"` // 可选自定义 GitHub 加速前缀（nil 表示保持当前配置，空串表示使用内置默认列表）
	Force bool    `json:"force"` // 后台有活跃任务时是否跳过等待立即执行更新
}

// registerUpdateRoutes 注册独立的程序自我更新 API（检查更新 / 获取状态 / 手动触发替换 / 取消等待）
func registerUpdateRoutes(mux *http.ServeMux, mgr *selfupdate.Manager) {
	if mgr == nil {
		return
	}

	mux.HandleFunc("GET /api/update/status", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, mgr.Status())
	})

	mux.HandleFunc("POST /api/update/check", func(w http.ResponseWriter, r *http.Request) {
		var req updateProxyRequest
		if r.Body != nil {
			_ = json.NewDecoder(io.LimitReader(r.Body, 8<<10)).Decode(&req)
		}
		proxyVal := ""
		hasProxy := false
		if req.Proxy != nil {
			proxyVal = *req.Proxy
			hasProxy = true
		}
		st, err := mgr.Check(r.Context(), proxyVal, hasProxy)
		if err != nil {
			writeJSON(w, http.StatusBadGateway, struct {
				selfupdate.Status
				Error string `json:"error"`
			}{
				Status: st,
				Error:  err.Error(),
			})
			return
		}
		writeJSON(w, http.StatusOK, st)
	})

	mux.HandleFunc("POST /api/update/apply", func(w http.ResponseWriter, r *http.Request) {
		if !isSameOriginLoopbackRequest(r) {
			writeJSON(w, http.StatusForbidden, errorResponse{Error: "自我更新仅允许从本机页面触发"})
			return
		}
		var req updateProxyRequest
		if r.Body != nil {
			_ = json.NewDecoder(io.LimitReader(r.Body, 8<<10)).Decode(&req)
		}
		proxyVal := ""
		hasProxy := false
		if req.Proxy != nil {
			proxyVal = *req.Proxy
			hasProxy = true
		}
		st, err := mgr.StartApply(proxyVal, hasProxy, req.Force)
		if err != nil {
			writeJSON(w, http.StatusConflict, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusAccepted, st)
	})

	mux.HandleFunc("POST /api/update/cancel", func(w http.ResponseWriter, r *http.Request) {
		if !isSameOriginLoopbackRequest(r) {
			writeJSON(w, http.StatusForbidden, errorResponse{Error: "仅允许从本机页面取消等待更新"})
			return
		}
		writeJSON(w, http.StatusOK, mgr.CancelPending())
	})
}
