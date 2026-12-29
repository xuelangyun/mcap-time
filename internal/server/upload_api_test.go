package server

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/fstest"

	"mcap-time/internal/uploader"
)

func TestUploadAPIRoutes(t *testing.T) {
	mgr, err := uploader.NewManager(uploader.ManagerOptions{
		StateDir: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("创建上传管理器失败: %v", err)
	}
	defer mgr.Close()

	webFS := fstest.MapFS{
		"web/index.html": {Data: []byte("<html></html>")},
	}
	handler, err := NewHandler(Config{
		WebFS:    webFS,
		Uploader: mgr,
	})
	if err != nil {
		t.Fatalf("NewHandler 失败: %v", err)
	}

	// 1) 获取上传状态
	req := httptest.NewRequest(http.MethodGet, "/api/upload/state", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/upload/state 状态码异常: %d", rec.Code)
	}
	var snap uploader.LiveStateSnapshot
	if err := json.Unmarshal(rec.Body.Bytes(), &snap); err != nil {
		t.Fatalf("解码状态快照失败: %v", err)
	}

	// 2) 非法并发数校验
	badBody := bytes.NewBufferString(`{"apiUrl":"http://8.141.26.175","concurrency":99}`)
	req2 := httptest.NewRequest(http.MethodPost, "/api/upload/settings", badBody)
	rec2 := httptest.NewRecorder()
	handler.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusBadRequest {
		t.Fatalf("非法设置应返回 400, 实际=%d", rec2.Code)
	}

	// 3) 合法设置保存
	goodBody := bytes.NewBufferString(`{"apiUrl":"http://8.141.26.175","useInternalEndpoint":true,"concurrency":5,"netWaitMinutes":15}`)
	req3 := httptest.NewRequest(http.MethodPost, "/api/upload/settings", goodBody)
	rec3 := httptest.NewRecorder()
	handler.ServeHTTP(rec3, req3)
	if rec3.Code != http.StatusOK {
		t.Fatalf("合法设置保存失败: %d %s", rec3.Code, rec3.Body.String())
	}

	// 4) 暂停（立即暂停 / 等待当前完成暂停）与恢复
	for _, tc := range []struct {
		path string
		body string
	}{
		{"/api/upload/pause", `{"mode":"after_active"}`},
		{"/api/upload/resume", `{}`},
		{"/api/upload/pause", `{"mode":"immediate"}`},
		{"/api/upload/resume", `{}`},
	} {
		r := httptest.NewRequest(http.MethodPost, tc.path, bytes.NewBufferString(tc.body))
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != http.StatusOK {
			t.Fatalf("POST %s (%s) 返回 %d", tc.path, tc.body, w.Code)
		}
	}

	// 4.5) 一键安全退出空目录列表应正常返回 200；通用 /api/fs/eject 缺参应返回 400
	ejectAllReq := httptest.NewRequest(http.MethodPost, "/api/upload/roots/eject-all", bytes.NewBufferString("{}"))
	ejectAllRec := httptest.NewRecorder()
	handler.ServeHTTP(ejectAllRec, ejectAllReq)
	if ejectAllRec.Code != http.StatusOK {
		t.Fatalf("POST /api/upload/roots/eject-all 返回 %d: %s", ejectAllRec.Code, ejectAllRec.Body.String())
	}

	fsEjectEmptyReq := httptest.NewRequest(http.MethodPost, "/api/fs/eject", bytes.NewBufferString("{}"))
	fsEjectEmptyRec := httptest.NewRecorder()
	handler.ServeHTTP(fsEjectEmptyRec, fsEjectEmptyReq)
	if fsEjectEmptyRec.Code != http.StatusBadRequest {
		t.Fatalf("POST /api/fs/eject 缺参应返回 400, 实际=%d", fsEjectEmptyRec.Code)
	}

	// 5) 未登录状态下按需获取 OSS 凭据应返回 400 错误
	credReq := httptest.NewRequest(http.MethodPost, "/api/upload/oss/credentials", bytes.NewBufferString("{}"))
	credRec := httptest.NewRecorder()
	handler.ServeHTTP(credRec, credReq)
	if credRec.Code != http.StatusBadRequest {
		t.Fatalf("未登录调用 POST /api/upload/oss/credentials 应返回 400, 实际=%d", credRec.Code)
	}

	// 6) 批量重试失败项接口与 /api/upload/retry 兼容参数校验（未登录 / 缺参应返回 400）
	for _, tc := range []struct {
		path string
		body string
	}{
		{"/api/upload/retry-failed", `{}`},
		{"/api/upload/retry", `{}`},
		{"/api/upload/retry", `{"allFailed":true}`},
	} {
		r := httptest.NewRequest(http.MethodPost, tc.path, bytes.NewBufferString(tc.body))
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != http.StatusBadRequest {
			t.Fatalf("POST %s (%s) 应返回 400, 实际=%d body=%s", tc.path, tc.body, w.Code, w.Body.String())
		}
	}
}
