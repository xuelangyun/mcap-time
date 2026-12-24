package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"testing/fstest"

	"mcap-time/internal/cloudpg"
	"mcap-time/internal/statsdb"
)

func TestCloudStatsAPIOfflineResponses(t *testing.T) {
	store, err := statsdb.Open(filepath.Join(t.TempDir(), "srv_cloud.db"))
	if err != nil {
		t.Fatalf("statsdb.Open 失败: %v", err)
	}
	defer store.Close()

	cloudPG := cloudpg.NewManager(cloudpg.ManagerOptions{
		Store:      store,
		DSN:        "postgres://bad:bad@127.0.0.1:1/nope?sslmode=disable",
		AppVersion: "test",
	})
	defer cloudPG.Close()

	h, err := NewHandler(Config{
		WebFS: fstest.MapFS{
			"web/index.html": {Data: []byte("<html></html>")},
		},
		Store:   store,
		CloudPG: cloudPG,
	})
	if err != nil {
		t.Fatalf("NewHandler 失败: %v", err)
	}

	// 1. /api/config 应暴露 cloudPgEnabled=true
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/config", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/api/config 状态码异常: %d", rec.Code)
	}
	var cfg configResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &cfg); err != nil || !cfg.CloudPGEnabled {
		t.Fatalf("/api/config 未启用 cloudPgEnabled: err=%v cfg=%+v", err, cfg)
	}

	// 2. /api/cloud-stats/status 离线时应返回 200 OK 且 online=false
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/cloud-stats/status", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/api/cloud-stats/status 离线应返回 200，实际 %d", rec.Code)
	}
	var st cloudpg.CloudSyncStatusResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &st); err != nil || st.Online {
		t.Fatalf("/api/cloud-stats/status 返回异常: err=%v st=%+v", err, st)
	}

	// 3. /api/cloud-stats/summary、/episodes、/export 离线时应返回 503
	for _, route := range []string{
		"/api/cloud-stats/summary",
		"/api/cloud-stats/episodes",
		"/api/cloud-stats/episodes/ep-missing",
		"/api/cloud-stats/export/report.xlsx",
	} {
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, route, nil))
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("%s 离线时期望返回 503，实际 %d: %s", route, rec.Code, rec.Body.String())
		}
	}
}
