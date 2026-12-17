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

	// 4) 暂停与恢复
	for _, path := range []string{"/api/upload/pause", "/api/upload/resume"} {
		r := httptest.NewRequest(http.MethodPost, path, bytes.NewBufferString("{}"))
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != http.StatusOK {
			t.Fatalf("POST %s 返回 %d", path, w.Code)
		}
	}

	// 5) 未登录状态下按需获取 OSS 凭据应返回 400 错误
	credReq := httptest.NewRequest(http.MethodPost, "/api/upload/oss/credentials", bytes.NewBufferString("{}"))
	credRec := httptest.NewRecorder()
	handler.ServeHTTP(credRec, credReq)
	if credRec.Code != http.StatusBadRequest {
		t.Fatalf("未登录调用 POST /api/upload/oss/credentials 应返回 400, 实际=%d", credRec.Code)
	}
}
