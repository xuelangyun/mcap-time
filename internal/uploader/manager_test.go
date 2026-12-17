package uploader

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestManagerEndToEndUploadAndMetadataRecovery(t *testing.T) {
	mockOSS := newMockOSSServer()
	ossSrv := httptest.NewServer(mockOSS)
	defer ossSrv.Close()

	var cloudMu sync.Mutex
	var completedIDs []string
	var firstAuthAttempt = true
	cloudMeta := json.RawMessage(`{"episode-uuid":"ep-001","task-id":"PRT-001","operator-id":"op-cloud"}`)

	cloudSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/policy":
			_ = json.NewEncoder(w).Encode(CloudPolicy{
				Locked:          false,
				RequiredVersion: "1.2.16",
				LatestVersion:   "1.2.16",
				LeaseSeconds:    30,
				Suppliers:       []CloudSupplier{{Name: "测试供应商", Abbr: "testsup"}},
				Statistics:      &CloudStatistics{TotalPassDurationSeconds: 120},
			})
		case "/api/login":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"token": "tok-123",
				"user": CloudUser{
					ID:           "user-1",
					Username:     "inspector1",
					Supplier:     "测试供应商",
					SupplierAbbr: "testsup",
				},
			})
		case "/api/bootstrap":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"user": CloudUser{
					ID:           "user-1",
					Username:     "inspector1",
					Supplier:     "测试供应商",
					SupplierAbbr: "testsup",
				},
				"tasks": []CloudTask{{ID: "PRT-001", Name: "抓取", SceneName: "scene_a"}},
				"items": []CloudItem{},
			})
		case "/api/logout":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		case "/api/packages", "/api/uploads/progress":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		case "/api/uploads/status":
			_ = json.NewEncoder(w).Encode(UploadStatusResponse{
				Reviews: []CloudReviewRecord{
					{
						ID:       "rev-001",
						SourceID: "PRT-001/ep-001",
						Status:   "pass",
						UserID:   "user-1",
					},
				},
			})
		case "/api/uploads/authorize":
			cloudMu.Lock()
			first := firstAuthAttempt
			firstAuthAttempt = false
			cloudMu.Unlock()
			if first {
				w.WriteHeader(http.StatusConflict)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"error": "meta mismatch",
					"code":  "RESUME_METADATA_MISMATCH",
					"details": map[string]any{
						"recovery": map[string]any{
							"kind":   "original-pass-metadata",
							"meta":   cloudMeta,
							"fields": []string{"operator-id"},
						},
					},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(UploadAuthorizeResponse{
				Status:   "authorized",
				UploadID: "up-001",
				Bucket:   AllowedBucket,
				Region:   AllowedRegion,
				Endpoint: PublicOSSEndpoint,
				Prefix:   "testsup/PRT-001/ep-001/",
				Credentials: &STSCredentials{
					AccessKeyID:     "ak-1",
					AccessKeySecret: "sk-1",
					SecurityToken:   "sts-1",
				},
			})
		case "/api/uploads/up-001/complete":
			cloudMu.Lock()
			completedIDs = append(completedIDs, "up-001")
			cloudMu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok": true,
				"upload": map[string]any{
					"uploadId":    "up-001",
					"completedAt": "2026-12-17T10:00:00Z",
				},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer cloudSrv.Close()

	// 准备测试数据目录
	rootDir := t.TempDir()
	epDir := filepath.Join(rootDir, "data_original", "PRT-001", "ep-001")
	if err := os.MkdirAll(epDir, 0o755); err != nil {
		t.Fatal(err)
	}
	srcMCAP := buildMinimalMCAPWithStats(t, 1765245338_000000000, 1765245358_000000000)
	mcapBytes, _ := os.ReadFile(srcMCAP)
	if err := os.WriteFile(filepath.Join(epDir, "ep-001.FIN.mcap"), mcapBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(epDir, ".qc_pass"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(epDir, "meta.json"), []byte(`{"episode-uuid":"ep-001","task-id":"PRT-001","operator-id":"op-local"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(epDir, "qc_record.json"), []byte(`{"episode_uuid":"ep-001","status":"pass","inspector":{"id":"user-1","username":"inspector1","supplier":"测试供应商"}}`), 0o600); err != nil {
		t.Fatal(err)
	}

	var uploadedMu sync.Mutex
	var uploadedCallbackID string

	stateDir := t.TempDir()
	mgr, err := NewManager(ManagerOptions{
		StateDir:            stateDir,
		CloudHTTPClient:     cloudSrv.Client(),
		OSSHTTPClient:       ossSrv.Client(),
		OverrideOSSEndpoint: ossSrv.URL,
		UseOSSPathStyle:     true,
		OnUploaded: func(episodeID string, receipt UploadReceipt) {
			uploadedMu.Lock()
			uploadedCallbackID = episodeID
			uploadedMu.Unlock()
		},
	})
	if err != nil {
		t.Fatalf("NewManager 失败: %v", err)
	}
	defer mgr.Close()

	if _, err := mgr.UpdateSettings(UploadSettings{
		APIURL:         cloudSrv.URL,
		Concurrency:    2,
		NetWaitMinutes: 5,
	}); err != nil {
		t.Fatalf("UpdateSettings 失败: %v", err)
	}
	loginSnap, err := mgr.Login(context.Background(), LoginRequest{Username: "inspector1", Password: "password123"})
	if err != nil {
		t.Fatalf("Login 失败: %v", err)
	}
	if !loginSnap.OSSConfig.LoggedIn || loginSnap.OSSConfig.Bucket != AllowedBucket || loginSnap.OSSConfig.Region != AllowedRegion || loginSnap.OSSConfig.SupplierAbbr != "testsup" {
		t.Fatalf("登录后 OSSConfig 快照异常: %+v", loginSnap.OSSConfig)
	}
	snap, err := mgr.OpenRoot(context.Background(), rootDir)
	if err != nil {
		t.Fatalf("OpenRoot 失败: %v", err)
	}
	if len(snap.Library.Episodes) != 1 {
		t.Fatalf("期望识别 1 条数据，实际 %d", len(snap.Library.Episodes))
	}
	// 等待片刻确认 OpenRoot 只做核对、不会自动入队上传
	time.Sleep(150 * time.Millisecond)
	afterOpen := mgr.State()
	if afterOpen.Summary.ActiveCount != 0 || afterOpen.Summary.QueuedCount != 0 {
		t.Fatalf("打开目录后不应自动开始上传: active=%d queued=%d", afterOpen.Summary.ActiveCount, afterOpen.Summary.QueuedCount)
	}

	// 按需获取 OSS STS 凭据（不触发上传与完成）
	credSnap, err := mgr.FetchOSSCredentials(context.Background(), "")
	if err != nil {
		t.Fatalf("FetchOSSCredentials 失败: %v", err)
	}
	if credSnap.OSSConfig.LastAccessKeyID != "ak-1" ||
		credSnap.OSSConfig.LastAccessKeySecret != "sk-1" ||
		credSnap.OSSConfig.LastSecurityToken != "sts-1" ||
		credSnap.OSSConfig.LastEpisodeID != "PRT-001/ep-001" ||
		credSnap.OSSConfig.LastPrefix != "testsup/PRT-001/ep-001/" {
		t.Fatalf("FetchOSSCredentials 未返回完整 STS 凭据: %+v", credSnap.OSSConfig)
	}
	if credSnap.Summary.ActiveCount != 0 || credSnap.Summary.QueuedCount != 0 {
		t.Fatalf("FetchOSSCredentials 不应触发队列或上传: active=%d queued=%d", credSnap.Summary.ActiveCount, credSnap.Summary.QueuedCount)
	}
	if _, statErr := os.Stat(filepath.Join(epDir, ".qc_upload.json")); !os.IsNotExist(statErr) {
		t.Fatalf("仅获取凭据不应提前生成 .qc_upload.json, err=%v", statErr)
	}
	if _, statErr := os.Stat(filepath.Join(stateDir, "last-oss-auth.json")); statErr != nil {
		t.Fatalf("未持久化 last-oss-auth.json: %v", statErr)
	}
	cloudMu.Lock()
	preCompN := len(completedIDs)
	cloudMu.Unlock()
	if preCompN != 0 {
		t.Fatalf("仅获取凭据不应调用 /complete, 实际=%d", preCompN)
	}

	recRes, err := mgr.Reconcile(context.Background(), ReconcileOptions{Retry: true, Enqueue: true})
	if err != nil {
		t.Fatalf("Reconcile 失败: %v", err)
	}
	if recRes.Queued != 1 {
		t.Fatalf("期望加入队列 1 条，实际: %+v", recRes)
	}

	// 等待后台上传与回执写盘完成
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		uploadedMu.Lock()
		cbID := uploadedCallbackID
		uploadedMu.Unlock()
		if cbID == "ep-001" {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	uploadedMu.Lock()
	cbID := uploadedCallbackID
	uploadedMu.Unlock()
	if cbID != "ep-001" {
		st := mgr.State()
		t.Fatalf("等待上传完成超时: tasks=%+v logs=%+v", st.Tasks, st.Logs)
	}

	if _, err := os.Stat(filepath.Join(epDir, ".qc_upload.json")); err != nil {
		t.Fatalf("未生成 .qc_upload.json 回执: %v", err)
	}
	if _, err := os.Stat(filepath.Join(epDir, ".qc-cloud-recovery")); err != nil {
		t.Fatalf("RESUME_METADATA_MISMATCH 未生成 .qc-cloud-recovery 备份: %v", err)
	}
	cloudMu.Lock()
	compN := len(completedIDs)
	cloudMu.Unlock()
	if compN != 1 {
		t.Fatalf("期望调用 1 次 /complete，实际 %d", compN)
	}

	finalSnap := mgr.State()
	if finalSnap.OSSConfig.LastPrefix != "testsup/PRT-001/ep-001/" ||
		finalSnap.OSSConfig.LastEpisodeID != "PRT-001/ep-001" ||
		finalSnap.OSSConfig.LastAccessKeyID != "ak-1" ||
		finalSnap.OSSConfig.LastAccessKeySecret != "sk-1" ||
		finalSnap.OSSConfig.LastSecurityToken != "sts-1" {
		t.Fatalf("上传完成后 OSSConfig 未更新完整 STS 凭据: %+v", finalSnap.OSSConfig)
	}

	// 验证重启复用 stateDir 后自动恢复已落盘的 OSS 凭据，且退出登录时清空
	mgr.Close()
	mgr2, err := NewManager(ManagerOptions{
		StateDir:        stateDir,
		CloudHTTPClient: cloudSrv.Client(),
		OSSHTTPClient:   ossSrv.Client(),
	})
	if err != nil {
		t.Fatalf("重建 Manager 失败: %v", err)
	}
	defer mgr2.Close()

	restoredSnap := mgr2.State()
	if restoredSnap.OSSConfig.LastAccessKeyID != "ak-1" ||
		restoredSnap.OSSConfig.LastAccessKeySecret != "sk-1" ||
		restoredSnap.OSSConfig.LastSecurityToken != "sts-1" ||
		restoredSnap.OSSConfig.LastEpisodeID != "PRT-001/ep-001" {
		t.Fatalf("重启后未自动恢复持久化的 OSS 凭据: %+v", restoredSnap.OSSConfig)
	}
	loggedOutSnap, err := mgr2.Logout(context.Background())
	if err != nil {
		t.Fatalf("Logout 失败: %v", err)
	}
	if loggedOutSnap.OSSConfig.LastAccessKeyID != "" || loggedOutSnap.OSSConfig.LastAccessKeySecret != "" {
		t.Fatalf("退出登录后应清空 OSS 凭据: %+v", loggedOutSnap.OSSConfig)
	}
	if _, statErr := os.Stat(filepath.Join(stateDir, "last-oss-auth.json")); !os.IsNotExist(statErr) {
		t.Fatalf("退出登录后应移除 last-oss-auth.json, err=%v", statErr)
	}
}
