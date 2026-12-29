package uploader

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"mcap-time/internal/schedule"
	"mcap-time/internal/statsdb"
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
				RequiredVersion: "1.2.18",
				LatestVersion:   "1.2.18",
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

	store, err := statsdb.Open(filepath.Join(t.TempDir(), "upload-stats.db"))
	if err != nil {
		t.Fatalf("打开 SQLite 失败: %v", err)
	}
	defer store.Close()

	stateDir := t.TempDir()
	mgr, err := NewManager(ManagerOptions{
		Store:               store,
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
		OnActualUploadCompleted: func(info ActualUploadCompletedInfo) {
			rawBytes, _ := json.Marshal(info.Receipt)
			var recSHA string
			if info.Receipt.Identity.RecordSHA256 != nil {
				recSHA = *info.Receipt.Identity.RecordSHA256
			}
			finBytes, _ := json.Marshal(info.FinFiles)
			_ = store.UpsertUploadedEpisode(statsdb.UploadedEpisodeIngestRequest{
				EpisodeID:          info.EpisodeID,
				RelativePath:       schedule.StripDriveToRelativePath(info.Directory),
				SourceBucket:       "data_original",
				TaskDir:            info.TaskDir,
				PrimaryFinFile:     info.PrimaryFinFile,
				FinFileSize:        info.FinFileSize,
				FinMtimeNS:         info.FinMtimeNS,
				GlobalStartNS:      info.GlobalStartNS,
				GlobalEndNS:        info.GlobalEndNS,
				GlobalDurationNS:   info.GlobalDurationNS,
				UploadStatus:       info.Receipt.Status,
				UploadID:           info.Receipt.UploadID,
				UploadPrefix:       info.Receipt.Prefix,
				UploadCompletedAt:  info.Receipt.CompletedAt,
				UploadFinalFile:    info.Receipt.Identity.FinalFile,
				UploadFinalSize:    info.Receipt.Identity.Size,
				UploadRecordSHA256: recSHA,
				UploadReceiptRaw:   string(rawBytes),
				MetaJSONRaw:        info.MetaJSONRaw,
				QCRecordRaw:        info.QCRecordRaw,
				FinFilesJSON:       string(finBytes),
			})
		},
	})
	if err != nil {
		t.Fatalf("NewManager 失败: %v", err)
	}
	defer mgr.Close()

	if _, err := mgr.UpdateSettings(UploadSettings{
		APIURL:         cloudSrv.URL,
		ClientVersion:  "1.2.18",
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
	for _, unexpected := range []string{"upload-settings.json", "last-oss-auth.json", "cloud", "metadata-recovery"} {
		if _, statErr := os.Stat(filepath.Join(stateDir, unexpected)); !os.IsNotExist(statErr) {
			t.Fatalf("接入 SQLite 后 stateDir 不应生成 %s, err=%v", unexpected, statErr)
		}
	}
	if _, found, err := store.LoadUploadSTSCredential("user-1"); err != nil || !found {
		t.Fatalf("未将 STS 凭据持久化到 SQLite upload_sts_credentials: found=%v err=%v", found, err)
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
	// 校验 SQLite upload_records 落盘、统计直入库与不生成多余本地文件
	upRecs, err := store.ListUploadRecords(10)
	if err != nil || len(upRecs) == 0 || upRecs[0].Status != "completed" || upRecs[0].ReceiptJSON == "" || upRecs[0].ManifestJSON == "" {
		t.Fatalf("SQLite upload_records 未记录完整上传 JSON: err=%v recs=%+v", err, upRecs)
	}
	dash, err := store.QuerySummary(statsdb.StatsFilter{})
	if err != nil || dash.KPI.UploadedCount != 1 || dash.KPI.PassCount != 1 || dash.KPI.PassDurationNS == 0 {
		t.Fatalf("本次实际上传完成后未计入人员时长统计: err=%v kpi=%+v", err, dash.KPI)
	}
	if hasOrig, err := store.HasOriginalMetaBackup(directorySHA256(epDir)); err != nil || !hasOrig {
		// RESUME_METADATA_MISMATCH 会触发 cloud_meta_recovery 记录
		recs := 0
		_ = store.DB().QueryRow(`SELECT COUNT(*) FROM upload_metadata_backups WHERE backup_kind = 'cloud_meta_recovery'`).Scan(&recs)
		if recs == 0 {
			t.Fatalf("RESUME_METADATA_MISMATCH 未将审计与恢复备份写入 upload_metadata_backups (hasOrig=%v err=%v)", hasOrig, err)
		}
	}

	// 验证重启复用 SQLite 后自动恢复已落盘的 OSS 凭据，且退出登录时清空
	mgr.Close()
	mgr2, err := NewManager(ManagerOptions{
		Store:           store,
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
	if _, found, err := store.LoadUploadSTSCredential("user-1"); err != nil || found {
		t.Fatalf("退出登录后应删除 SQLite upload_sts_credentials: found=%v err=%v", found, err)
	}
}

func TestReconcileHistoricalUploadDoesNotInsertStatsEpisode(t *testing.T) {
	cloudSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/policy":
			_ = json.NewEncoder(w).Encode(CloudPolicy{
				Locked:          false,
				RequiredVersion: "1.2.18",
				LatestVersion:   "1.2.18",
				LeaseSeconds:    30,
				Suppliers:       []CloudSupplier{{Name: "测试供应商", Abbr: "testsup"}},
			})
		case "/api/login":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"token": "tok-hist",
				"user":  CloudUser{ID: "user-h", Username: "hist1", Supplier: "测试供应商", SupplierAbbr: "testsup"},
			})
		case "/api/bootstrap":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"user":  CloudUser{ID: "user-h", Username: "hist1", Supplier: "测试供应商", SupplierAbbr: "testsup"},
				"tasks": []CloudTask{{ID: "PRT-002", Name: "历史对账"}},
				"items": []CloudItem{},
			})
		case "/api/packages", "/api/uploads/progress":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		case "/api/uploads/status":
			_ = json.NewEncoder(w).Encode(UploadStatusResponse{
				Uploads: []UploadStatusConfirmed{
					{
						SourceID:    "PRT-002/ep-hist-1",
						UploadID:    "up-hist-1",
						Prefix:      "testsup/PRT-002/ep-hist-1/",
						CompletedAt: "2026-12-16T08:00:00Z",
					},
				},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer cloudSrv.Close()

	rootDir := t.TempDir()
	epDir := filepath.Join(rootDir, "data_original", "PRT-002", "ep-hist-1")
	if err := os.MkdirAll(epDir, 0o755); err != nil {
		t.Fatal(err)
	}
	srcMCAP := buildMinimalMCAPWithStats(t, 1765245338_000000000, 1765245368_000000000)
	mcapBytes, _ := os.ReadFile(srcMCAP)
	_ = os.WriteFile(filepath.Join(epDir, "ep-hist-1.FIN.mcap"), mcapBytes, 0o600)
	_ = os.WriteFile(filepath.Join(epDir, ".qc_pass"), nil, 0o600)
	_ = os.WriteFile(filepath.Join(epDir, "meta.json"), []byte(`{"episode-uuid":"ep-hist-1"}`), 0o600)
	_ = os.WriteFile(filepath.Join(epDir, "qc_record.json"), []byte(`{"episode_uuid":"ep-hist-1","status":"pass"}`), 0o600)

	store, err := statsdb.Open(filepath.Join(t.TempDir(), "hist.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	var onUploadedCalled bool
	var onActualCalled bool
	mgr, err := NewManager(ManagerOptions{
		Store:           store,
		StateDir:        t.TempDir(),
		CloudHTTPClient: cloudSrv.Client(),
		OnUploaded: func(episodeID string, receipt UploadReceipt) {
			onUploadedCalled = true
			_ = store.MarkEpisodeUploaded(statsdb.UploadReceiptUpdate{
				EpisodeID:    episodeID,
				UploadStatus: receipt.Status,
				UploadID:     receipt.UploadID,
				UploadPrefix: receipt.Prefix,
			})
		},
		OnActualUploadCompleted: func(info ActualUploadCompletedInfo) {
			onActualCalled = true
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	_, _ = mgr.UpdateSettings(UploadSettings{APIURL: cloudSrv.URL, ClientVersion: "1.2.18", Concurrency: 2})
	if _, err := mgr.Login(context.Background(), LoginRequest{Username: "hist1", Password: "password123"}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.OpenRoot(context.Background(), rootDir); err != nil {
		t.Fatal(err)
	}
	recRes, err := mgr.Reconcile(context.Background(), ReconcileOptions{Retry: false, Enqueue: false})
	if err != nil {
		t.Fatal(err)
	}
	if recRes.Confirmed != 1 {
		t.Fatalf("期望对账确认 1 条历史已传数据，实际: %+v", recRes)
	}
	if !onUploadedCalled || onActualCalled {
		t.Fatalf("历史对账只应触发 OnUploaded 而不触发 OnActualUploadCompleted: uploaded=%v actual=%v", onUploadedCalled, onActualCalled)
	}
	sum, err := store.QuerySummary(statsdb.StatsFilter{})
	if err != nil {
		t.Fatal(err)
	}
	if sum.KPI.TotalCount != 0 {
		t.Fatalf("历史云端对账不应凭空新增未扫描条目到 episodes，实际 TotalCount=%d", sum.KPI.TotalCount)
	}
}

func TestResolveUploadEndpointProbeAndDefer(t *testing.T) {
	probeCalls := 0
	probeResult := true
	m := &Manager{
		opts: ManagerOptions{
			ProbeInternalEndpoint: func(ctx context.Context) bool {
				probeCalls++
				return probeResult
			},
		},
	}

	// 未开启内网时直接使用公网，不触发探测
	if got := m.resolveUploadEndpoint(context.Background(), false); got != PublicOSSEndpoint {
		t.Fatalf("期望公网 endpoint，实际 %s", got)
	}
	if probeCalls != 0 {
		t.Fatalf("公网模式不应探测内网，实际探测 %d 次", probeCalls)
	}

	// 探测成功走内网，且 60s TTL 内复用结果
	if got := m.resolveUploadEndpoint(context.Background(), true); got != InternalOSSEndpoint {
		t.Fatalf("探测成功应返回内网 endpoint，实际 %s", got)
	}
	if got := m.resolveUploadEndpoint(context.Background(), true); got != InternalOSSEndpoint {
		t.Fatalf("TTL 缓存内应继续返回内网 endpoint，实际 %s", got)
	}
	if probeCalls != 1 {
		t.Fatalf("TTL 内应仅探测 1 次，实际 %d 次", probeCalls)
	}

	// 运行期触发回退后，冷却期内直接走公网且不重新探测
	m.deferInternalEndpoint()
	if got := m.resolveUploadEndpoint(context.Background(), true); got != PublicOSSEndpoint {
		t.Fatalf("回退冷却期内应返回公网 endpoint，实际 %s", got)
	}
	if probeCalls != 1 {
		t.Fatalf("冷却期内不应重复探测，实际 %d 次", probeCalls)
	}

	// 冷却期结束后探测失败继续回退公网
	m.internalMu.Lock()
	m.internalRetryAt = m.internalRetryAt.Add(-InternalRetryDelay * 2)
	m.internalMu.Unlock()
	probeResult = false
	if got := m.resolveUploadEndpoint(context.Background(), true); got != PublicOSSEndpoint {
		t.Fatalf("探测失败应回退公网 endpoint，实际 %s", got)
	}
	if probeCalls != 2 {
		t.Fatalf("冷却期结束后应重新探测一次，实际 %d 次", probeCalls)
	}
}

func TestUploadLibraryMultiDirectoryDedupAndRoundRobin(t *testing.T) {
	base := t.TempDir()
	diskA := filepath.Join(base, "diskA")
	diskB := filepath.Join(base, "diskB")
	mkEp := func(root, task, uuid string) {
		epDir := filepath.Join(root, task, uuid)
		if err := os.MkdirAll(epDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(epDir, uuid+"_FIN.mcap"), []byte("mcap-bytes"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(epDir, ".qc_pass"), nil, 0o644); err != nil {
			t.Fatal(err)
		}
	}

	// diskA 有 ep1, ep2；diskB 有与 diskA 重复的 ep1 及独有的 ep3, ep4
	mkEp(diskA, "PRT-001", "ep1")
	mkEp(diskA, "PRT-001", "ep2")
	mkEp(diskB, "PRT-001", "ep1")
	mkEp(diskB, "PRT-002", "ep3")
	mkEp(diskB, "PRT-002", "ep4")

	lib := NewUploadLibrary()
	snap, added, err := lib.AddRoot(diskA)
	if err != nil || !added || len(snap.Directories) != 1 || len(snap.Episodes) != 2 {
		t.Fatalf("添加 diskA 异常: added=%v dirs=%d eps=%d err=%v", added, len(snap.Directories), len(snap.Episodes), err)
	}

	// 重叠子目录应被拒绝
	if _, _, err := lib.AddRoot(filepath.Join(diskA, "PRT-001")); err == nil {
		t.Fatalf("重叠子目录应返回错误")
	}

	// 添加 diskB：ep1 应被去重跳过（diskA 优先），diskB 计入 2 条、跳过 1 条重复
	snap, added, err = lib.AddRoot(diskB)
	if err != nil || !added || len(snap.Directories) != 2 || len(snap.Episodes) != 4 {
		t.Fatalf("添加 diskB 异常: added=%v dirs=%d eps=%d err=%v", added, len(snap.Directories), len(snap.Episodes), err)
	}
	if snap.Directories[1].Count != 2 || snap.Directories[1].Duplicates != 1 {
		t.Fatalf("diskB 去重统计异常: %+v", snap.Directories[1])
	}

	// 候选列表应在两块盘之间轮询交错排布（A, B, A, B）
	cands := lib.UploadCandidates(false)
	if len(cands) != 4 {
		t.Fatalf("期望 4 条候选，实际 %d", len(cands))
	}
	if cands[0].Row.Root != snap.Directories[0].Path || cands[1].Row.Root != snap.Directories[1].Path ||
		cands[2].Row.Root != snap.Directories[0].Path || cands[3].Row.Root != snap.Directories[1].Path {
		t.Fatalf("候选未按多目录轮询交错: %s, %s, %s, %s",
			cands[0].Row.Root, cands[1].Row.Root, cands[2].Row.Root, cands[3].Row.Root)
	}

	// 移除 diskA 后，diskB 的 ep1 应自动释放出来，共 3 条
	snap, removed := lib.RemoveRoot(diskA)
	if !removed || len(snap.Directories) != 1 || len(snap.Episodes) != 3 {
		t.Fatalf("移除 diskA 后状态异常: removed=%v dirs=%d eps=%d", removed, len(snap.Directories), len(snap.Episodes))
	}
}

func TestCloudAutoFollowVersion(t *testing.T) {
	var policyLocked bool
	var lastHeader string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lastHeader = r.Header.Get("X-Client-Version")
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/api/policy" {
			_ = json.NewEncoder(w).Encode(CloudPolicy{
				Locked:          policyLocked,
				RequiredVersion: "1.2.20",
				LatestVersion:   "1.2.21",
			})
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	var followedOld, followedNew string
	var followCount int
	cc, err := NewCloudClient(CloudClientOptions{
		StateDir:          t.TempDir(),
		APIURL:            srv.URL,
		AppVersion:        "1.2.18",
		HTTPClient:        srv.Client(),
		AutoFollowVersion: false,
		OnVersionFollow: func(oldVer, newVer string) {
			followCount++
			followedOld = oldVer
			followedNew = newVer
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// 关闭自动跟随时：过期应锁定且不触发回调
	if err := cc.Refresh(context.Background()); err != nil {
		t.Fatalf("刷新策略失败: %v", err)
	}
	snap := cc.Snapshot()
	if !snap.Locked || followCount != 0 || snap.AppVersion != "1.2.18" {
		t.Fatalf("关闭自动跟随时不应改写版本: locked=%v count=%d ver=%s reason=%s", snap.Locked, followCount, snap.AppVersion, snap.LockReason)
	}

	// 开启自动跟随时：应推进到 latestVersion 并触发回调（未登录时仅提示登录，不再因版本过期锁定）
	cc.SetAutoFollowVersion(true)
	if err := cc.Refresh(context.Background()); err != nil {
		t.Fatalf("开启自动跟随时刷新失败: %v", err)
	}
	snap = cc.Snapshot()
	if followCount != 1 || followedOld != "1.2.18" || followedNew != "1.2.21" || snap.AppVersion != "1.2.21" {
		t.Fatalf("自动跟随结果异常: count=%d %s->%s current=%s", followCount, followedOld, followedNew, snap.AppVersion)
	}
	if lastHeader != "1.2.18" {
		t.Fatalf("首次请求应携带旧版本 1.2.18，实际: %s", lastHeader)
	}

	// 再次刷新应携带新版本，不再重复触发回调
	if err := cc.Refresh(context.Background()); err != nil {
		t.Fatalf("跟随后的刷新不应失败: %v", err)
	}
	if lastHeader != "1.2.21" || followCount != 1 {
		t.Fatalf("跟随后的请求头或回调次数异常: header=%s count=%d", lastHeader, followCount)
	}

	// policy.Locked 为 true（非 UPDATE_REQUIRED）时仍应尊重锁定
	policyLocked = true
	if err := cc.Refresh(context.Background()); err != nil {
		t.Fatalf("锁定策略刷新不应返回网络错误: %v", err)
	}
	if !cc.Snapshot().Locked {
		t.Fatalf("policy.Locked 为 true 时应继续锁定")
	}
}

func TestCloudAutoFollowVersionUnlocksUpdateRequiredLockAndDefaultEnabled(t *testing.T) {
	if !defaultUploadSettings().AutoFollowVersion {
		t.Fatalf("默认上传设置应开启 AutoFollowVersion（不固定版本号）")
	}
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/api/policy" {
			calls.Add(1)
			ver := r.Header.Get("X-Client-Version")
			if ver != "1.2.21" {
				_ = json.NewEncoder(w).Encode(CloudPolicy{
					Locked:          true,
					Reason:          "UPDATE_REQUIRED",
					RequiredVersion: "1.2.21",
					LatestVersion:   "1.2.21",
				})
				return
			}
			_ = json.NewEncoder(w).Encode(CloudPolicy{
				Locked:          false,
				RequiredVersion: "1.2.21",
				LatestVersion:   "1.2.21",
			})
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	var followedNew string
	cc, err := NewCloudClient(CloudClientOptions{
		StateDir:          t.TempDir(),
		APIURL:            srv.URL,
		AppVersion:        "1.2.19",
		HTTPClient:        srv.Client(),
		AutoFollowVersion: true,
		OnVersionFollow: func(oldVer, newVer string) {
			followedNew = newVer
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := cc.Refresh(context.Background()); err != nil {
		t.Fatalf("刷新策略失败: %v", err)
	}
	snap := cc.Snapshot()
	if snap.AppVersion != "1.2.21" || followedNew != "1.2.21" {
		t.Fatalf("应自动更新兼容版本至 1.2.21: current=%s followed=%s", snap.AppVersion, followedNew)
	}
	cc.mu.Lock()
	updateRequired := cc.updateRequired
	cc.mu.Unlock()
	if updateRequired || strings.Contains(snap.LockReason, "低于云端要求") || (snap.Policy != nil && snap.Policy.Locked) {
		t.Fatalf("自动跟随并用新版本重刷策略后不应仍处于版本过期锁定态: updateRequired=%v reason=%s policy=%+v", updateRequired, snap.LockReason, snap.Policy)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("因 UPDATE_REQUIRED 自动更新后应立即重刷一次策略（共 2 次请求），实际 %d 次", got)
	}
}

func TestNextRetryScheduleBackoff(t *testing.T) {
	now := time.Unix(1700000000, 0)
	wantDelays := []time.Duration{
		30 * time.Second,
		60 * time.Second,
		120 * time.Second,
		240 * time.Second,
		5 * time.Minute,
		5 * time.Minute,
	}
	wantCounts := []int{1, 2, 3, 4, 5, 5}
	prevCount := 0
	for i, wantDelay := range wantDelays {
		count, retryAtMs, delay := nextRetrySchedule(prevCount, now)
		if count != wantCounts[i] || delay != wantDelay || retryAtMs != now.Add(wantDelay).UnixMilli() {
			t.Fatalf("第 %d 次退避异常: got count=%d delay=%v retryAt=%d, want count=%d delay=%v",
				i+1, count, delay, retryAtMs, wantCounts[i], wantDelay)
		}
		prevCount = count
	}
}

func TestRecordTaskErrorStateClassification(t *testing.T) {
	cc, err := NewCloudClient(CloudClientOptions{
		StateDir:   t.TempDir(),
		APIURL:     "http://127.0.0.1:1",
		AppVersion: ClientVersion,
	})
	if err != nil {
		t.Fatal(err)
	}
	mgr := &Manager{cloud: cc}

	// 1. 需人工修正的确定性错误：禁止自动重试
	manualOnly, delay := mgr.recordTaskErrorState("PRT-999/ep1", newManualFixError("任务目录无法唯一匹配本供应商的云端任务"))
	if !manualOnly || delay != 0 {
		t.Fatalf("确定性错误应标记 manualOnly=true, delay=0，实际: manualOnly=%v delay=%v", manualOnly, delay)
	}
	st, ok := cc.GetUploadState("PRT-999/ep1")
	if !ok || st.Status != "error" || !st.ManualRetryOnly || st.RetryAtUnixMs != 0 || st.RetryCount != 0 {
		t.Fatalf("确定性错误状态异常: %+v", st)
	}

	// 2. 临时故障：走指数退避自动重试
	manualOnly, delay1 := mgr.recordTaskErrorState("PRT-001/ep2", errors.New("network timeout"))
	if manualOnly || delay1 != 30*time.Second {
		t.Fatalf("首次临时错误应 30s 后重试，实际: manualOnly=%v delay=%v", manualOnly, delay1)
	}
	manualOnly, delay2 := mgr.recordTaskErrorState("PRT-001/ep2", errors.New("network timeout"))
	if manualOnly || delay2 != 60*time.Second {
		t.Fatalf("第二次临时错误应 60s 后重试，实际: manualOnly=%v delay=%v", manualOnly, delay2)
	}
	st2, ok := cc.GetUploadState("PRT-001/ep2")
	if !ok || st2.Status != "error" || st2.ManualRetryOnly || st2.RetryCount != 2 || st2.RetryAtUnixMs <= 0 {
		t.Fatalf("临时错误状态异常: %+v", st2)
	}
}

func TestReconcileIncludeUploaded(t *testing.T) {
	cloudSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/policy":
			_ = json.NewEncoder(w).Encode(CloudPolicy{
				Locked:          false,
				RequiredVersion: ClientVersion,
				LatestVersion:   ClientVersion,
				LeaseSeconds:    30,
			})
		case "/api/login":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"token": "tok-reconcile",
				"user":  CloudUser{ID: "u-rec", Username: "inspector-rec"},
			})
		case "/api/bootstrap":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"user":  CloudUser{ID: "u-rec", Username: "inspector-rec"},
				"tasks": []CloudTask{},
				"items": []CloudItem{},
			})
		case "/api/uploads/status":
			_ = json.NewEncoder(w).Encode(UploadStatusResponse{
				Uploads: []UploadStatusConfirmed{
					{SourceID: "T1/ep-ok", UploadID: "up-ok", Prefix: "p/ok", CompletedAt: "2026-12-17T00:00:00Z"},
					{SourceID: "T1/ep-backfill", UploadID: "up-bf", Prefix: "p/bf", CompletedAt: "2026-12-17T00:01:00Z"},
				},
			})
		default:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true}`))
		}
	}))
	defer cloudSrv.Close()

	dataRoot := filepath.Join(t.TempDir(), "data_original")
	makeEpisode := func(uuid string, withReceipt bool) string {
		dir := filepath.Join(dataRoot, "T1", uuid)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		fin := filepath.Join(dir, uuid+"_FIN.mcap")
		if err := os.WriteFile(fin, []byte("mcap-data-"+uuid), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := WriteEpisodeStatus(dir, "pass"); err != nil {
			t.Fatal(err)
		}
		if withReceipt {
			if _, err := WriteUploadReceipt(dir, fin, UploadConfirmation{
				UploadID:    "up-local-" + uuid,
				Prefix:      "p/" + uuid,
				CompletedAt: "2026-12-17T00:00:00Z",
			}); err != nil {
				t.Fatal(err)
			}
		}
		return dir
	}
	makeEpisode("ep-ok", true)
	missingDir := makeEpisode("ep-missing", true)
	makeEpisode("ep-backfill", false)

	mgr, err := NewManager(ManagerOptions{
		StateDir:        t.TempDir(),
		CloudHTTPClient: cloudSrv.Client(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	if _, err := mgr.UpdateSettings(UploadSettings{
		APIURL:         cloudSrv.URL,
		ClientVersion:  ClientVersion,
		Concurrency:    2,
		NetWaitMinutes: 5,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.Login(context.Background(), LoginRequest{Username: "inspector-rec", Password: "pw"}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.library.Open(dataRoot); err != nil {
		t.Fatal(err)
	}

	// 1. 默认 IncludeUploaded=false：跳过已上传的 2 条，仅检查 ep-backfill 并补回执 + 同步 upload_tasks
	res1, err := mgr.Reconcile(context.Background(), ReconcileOptions{Enqueue: false, IncludeUploaded: false})
	if err != nil {
		t.Fatal(err)
	}
	if res1.Checked != 1 || res1.Confirmed != 1 || res1.Verified != 0 || res1.MissingOnCloud != 0 {
		t.Fatalf("默认仅核对结果异常: %+v", res1)
	}
	if st, ok := mgr.cloud.GetUploadState("T1/ep-backfill"); !ok || st.Status != "completed" || st.UploadID != "up-bf" {
		t.Fatalf("补回执后 upload_tasks 状态未同步为 completed: ok=%v st=%+v", ok, st)
	}

	// 2. IncludeUploaded=true：复核全部 3 条已上传条目（2 条一致，1 条云端缺失且不删除本地回执）
	res2, err := mgr.Reconcile(context.Background(), ReconcileOptions{Enqueue: false, IncludeUploaded: true})
	if err != nil {
		t.Fatal(err)
	}
	if res2.Checked != 3 || res2.Verified != 2 || res2.Confirmed != 0 || res2.MissingOnCloud != 1 || len(res2.Errors) != 1 {
		t.Fatalf("全量复核结果异常: %+v", res2)
	}
	if res2.Errors[0].ID != "T1/ep-missing" {
		t.Fatalf("期望异常条目为 T1/ep-missing，实际=%+v", res2.Errors)
	}
	if _, err := os.Stat(filepath.Join(missingDir, uploadReceiptFile)); err != nil {
		t.Fatalf("复核模式不应删除本地 .qc_upload.json: %v", err)
	}
}

func TestCloudSyncPackagesMultiDiskInventorySigDedup(t *testing.T) {
	var syncCalls int
	var mu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/policy":
			_ = json.NewEncoder(w).Encode(CloudPolicy{
				Locked:          false,
				RequiredVersion: ClientVersion,
				LatestVersion:   ClientVersion,
				LeaseSeconds:    30,
			})
		case "/api/login":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"token": "tok-multi",
				"user":  CloudUser{ID: "u-multi", Username: "multi"},
			})
		case "/api/bootstrap":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"user":  CloudUser{ID: "u-multi", Username: "multi"},
				"tasks": []CloudTask{},
				"items": []CloudItem{},
			})
		case "/api/packages":
			mu.Lock()
			syncCalls++
			mu.Unlock()
			_, _ = w.Write([]byte(`{"ok":true}`))
		default:
			_, _ = w.Write([]byte(`{"ok":true}`))
		}
	}))
	defer srv.Close()

	cc, err := NewCloudClient(CloudClientOptions{
		StateDir:   t.TempDir(),
		APIURL:     srv.URL,
		AppVersion: ClientVersion,
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := cc.Login(context.Background(), LoginRequest{Username: "multi", Password: "pw"}); err != nil {
		t.Fatal(err)
	}

	epsA := []EpisodeRow{{ID: "T1/epA", FileName: "epA_FIN.mcap", Status: "pass"}}
	epsB := []EpisodeRow{{ID: "T2/epB", FileName: "epB_FIN.mcap", Status: "pass"}}

	// 连续两轮交替同步盘 A 与盘 B：签名按盘独立缓存，总共应仅上报 2 次而非 4 次
	for range 2 {
		if err := cc.SyncPackages(context.Background(), `E:\diskA\data_original`, epsA); err != nil {
			t.Fatal(err)
		}
		if err := cc.SyncPackages(context.Background(), `F:\diskB\data_original`, epsB); err != nil {
			t.Fatal(err)
		}
	}
	mu.Lock()
	gotCalls := syncCalls
	mu.Unlock()
	if gotCalls != 2 {
		t.Fatalf("多盘清单签名未按 diskID 独立去重：期望 2 次 /api/packages，实际 %d 次", gotCalls)
	}
}

func TestUploadLibraryDiskNamingProgressAndSQLiteTimingCache(t *testing.T) {
	store, err := statsdb.Open(filepath.Join(t.TempDir(), "upload_lib_cache.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	base := t.TempDir()
	rootA := filepath.Join(base, "diskA", "data_original")
	rootB := filepath.Join(base, "diskB", "data_original")
	mkEp := func(root, task, uuid string) string {
		dir := filepath.Join(root, task, uuid)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		fin := filepath.Join(dir, uuid+"_FIN.mcap")
		// 故意写入非 MCAP 占位内容以证明命中 SQLite 缓存时不会重新解析 MCAP 文件
		if err := os.WriteFile(fin, []byte("cached-placeholder-bytes-"+uuid), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := WriteEpisodeStatus(dir, "pass"); err != nil {
			t.Fatal(err)
		}
		return fin
	}
	finA := mkEp(rootA, "PRT-101", "ep_cache_a")
	_ = mkEp(rootB, "PRT-102", "ep_cache_b")

	infoA, err := os.Stat(finA)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.SaveScanBatch(statsdb.SaveBatchRequest{
		ScanRelativePath: "diskA/data_original",
		Episodes: []statsdb.EpisodeIngestRecord{
			{
				EpisodeID:        "ep_cache_a",
				RelativePath:     "diskA/data_original/PRT-101/ep_cache_a",
				OperateDate:      "2026-12-18",
				OperatorCode:     "op01",
				ScanStatus:       "ok",
				PrimaryFinFile:   filepath.Base(finA),
				FinFileSize:      infoA.Size(),
				FinMtimeNS:       infoA.ModTime().UnixNano(),
				GlobalStartNS:    1797000000000000000,
				GlobalEndNS:      1797000018250000000,
				GlobalDurationNS: 18_250_000_000,
			},
		},
	}); err != nil {
		t.Fatal(err)
	}

	lib := NewUploadLibraryWithStore(store)
	lib.RegisterRootPlaceholders([]string{rootA, rootB})
	initSnap := lib.Snapshot()
	if len(initSnap.Directories) != 2 || !initSnap.Directories[0].Scanning || !initSnap.Directories[1].Scanning {
		t.Fatalf("占位登记应保留 2 个目录且处于 scanning=true: %+v", initSnap.Directories)
	}
	if initSnap.Directories[0].Name == initSnap.Directories[1].Name {
		t.Fatalf("同名 data_original 目录应自动区分展示名称: %q vs %q", initSnap.Directories[0].Name, initSnap.Directories[1].Name)
	}
	if initSnap.Directories[0].DiskKey == "" || initSnap.Directories[0].DiskLabel == "" {
		t.Fatalf("应解析挂载磁盘分组键与标签: %+v", initSnap.Directories[0])
	}

	var maxScanned int
	var sawDiskProgress bool
	snap, err := lib.ScanWithContext(context.Background(), func(p UploadScanProgress) {
		if p.ScannedCount < maxScanned {
			t.Fatalf("多目录扫描进度不应倒退: prev=%d cur=%d", maxScanned, p.ScannedCount)
		}
		maxScanned = p.ScannedCount
		if len(p.Disks) > 0 && p.TotalRoots == 2 {
			sawDiskProgress = true
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	if !sawDiskProgress {
		t.Fatalf("未收到包含分盘明细的扫描进度回调")
	}
	if snap.Directories[0].Scanning || snap.Directories[1].Scanning {
		t.Fatalf("扫描完成后 scanning 应清零: %+v", snap.Directories)
	}
	var gotDur float64
	for _, ep := range snap.Episodes {
		if ep.UUID == "ep_cache_a" {
			gotDur = ep.DurationSeconds
		}
	}
	if gotDur != 18.25 {
		t.Fatalf("重启后应直接命中 SQLite timingCache 返回 18.25s，实际 %v", gotDur)
	}
}

func TestManagerAsyncStartupRestoreAndCancelReleasesSSE(t *testing.T) {
	store, err := statsdb.Open(filepath.Join(t.TempDir(), "startup_restore.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	root := filepath.Join(t.TempDir(), "data_original")
	epDir := filepath.Join(root, "PRT-200", "ep_restore_1")
	if err := os.MkdirAll(epDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(epDir, "ep_restore_1_FIN.mcap"), []byte("placeholder"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := WriteEpisodeStatus(epDir, "pass"); err != nil {
		t.Fatal(err)
	}
	if err := store.SaveUploadDirectories([]string{root}); err != nil {
		t.Fatal(err)
	}

	mgr, err := NewManager(ManagerOptions{
		Store:    store,
		StateDir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	// 等待异步恢复扫描完成
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		st := mgr.State()
		if len(st.Library.Episodes) == 1 && (st.ScanProgress == nil || !st.ScanProgress.Active) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	st := mgr.State()
	if len(st.Library.Episodes) != 1 || st.Library.Directories[0].Scanning {
		t.Fatalf("异步启动恢复未完成: eps=%d dirs=%+v", len(st.Library.Episodes), st.Library.Directories)
	}

	// 验证存在活跃 SSE 长连接时，调用 Cancel() 会立即释放连接而不阻塞退出
	sseDone := make(chan struct{})
	go func() {
		defer close(sseDone)
		req := httptest.NewRequest(http.MethodGet, "/api/upload/events", nil)
		rec := httptest.NewRecorder()
		mgr.ServeSSE(rec, req)
	}()
	time.Sleep(50 * time.Millisecond)
	mgr.Cancel()
	select {
	case <-sseDone:
	case <-time.After(2 * time.Second):
		t.Fatalf("调用 Cancel() 后 ServeSSE 未立即释放，将导致安全退出卡死")
	}
}

func TestCloudRefreshNotSkippedAfterSetAPIURLAndLogin(t *testing.T) {
	slowStarted := make(chan struct{}, 1)
	slowCanceled := make(chan struct{}, 1)
	slowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case slowStarted <- struct{}{}:
		default:
		}
		<-r.Context().Done()
		select {
		case slowCanceled <- struct{}{}:
		default:
		}
	}))
	defer slowSrv.Close()

	fastSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/policy":
			_ = json.NewEncoder(w).Encode(CloudPolicy{
				Locked:          false,
				RequiredVersion: ClientVersion,
				LatestVersion:   ClientVersion,
				LeaseSeconds:    30,
			})
		case "/api/login":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"token": "tok-fast",
				"user":  CloudUser{ID: "u-fast", Username: "fast-user"},
			})
		case "/api/bootstrap":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"user":  CloudUser{ID: "u-fast", Username: "fast-user"},
				"tasks": []CloudTask{},
				"items": []CloudItem{},
			})
		default:
			_, _ = w.Write([]byte(`{"ok":true}`))
		}
	}))
	defer fastSrv.Close()

	cc, err := NewCloudClient(CloudClientOptions{
		StateDir:   t.TempDir(),
		APIURL:     slowSrv.URL,
		AppVersion: ClientVersion,
		HTTPClient: slowSrv.Client(),
	})
	if err != nil {
		t.Fatal(err)
	}

	// 启动一个会阻塞在旧地址上的 Refresh，确保 c.refreshing=true
	oldDone := make(chan error, 1)
	go func() {
		oldDone <- cc.Refresh(context.Background())
	}()
	select {
	case <-slowStarted:
	case <-time.After(2 * time.Second):
		t.Fatalf("旧地址 Refresh 未启动")
	}

	// 切换至新地址并立即登录：新 Refresh 不应被旧 refreshing 跳过，且应立即取消旧请求并解锁
	if err := cc.SetAPIURL(fastSrv.URL); err != nil {
		t.Fatal(err)
	}
	if err := cc.Login(context.Background(), LoginRequest{Username: "fast-user", Password: "pw"}); err != nil {
		t.Fatalf("切换地址后登录失败: %v", err)
	}

	snap := cc.Snapshot()
	if !snap.LoggedIn || snap.Locked {
		t.Fatalf("切换地址并登录后应立即刷新解锁，实际 loggedIn=%v locked=%v reason=%q", snap.LoggedIn, snap.Locked, snap.LockReason)
	}

	select {
	case <-slowCanceled:
	case <-time.After(2 * time.Second):
		t.Fatalf("切换地址后旧地址在途 Refresh 未被取消")
	}
	select {
	case <-oldDone:
	case <-time.After(2 * time.Second):
		t.Fatalf("旧地址 Refresh 协程未及时退出")
	}

	// 旧请求退出后不应把已登录解锁状态覆盖回锁定
	snapAfter := cc.Snapshot()
	if !snapAfter.LoggedIn || snapAfter.Locked {
		t.Fatalf("旧 Refresh 退出后污染了新会话状态: loggedIn=%v locked=%v reason=%q", snapAfter.LoggedIn, snapAfter.Locked, snapAfter.LockReason)
	}
}

func TestManagerSummaryTotalETAAndBatchProgress(t *testing.T) {
	mgr, err := NewManager(ManagerOptions{
		StateDir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	// 构造 3 条合格未上传数据：ep1 正在传（FIN 10MB，完整包 15MB，已传 5MB），ep2 在排队（FIN 10MB），ep3 未入队（FIN 100MB）
	mgr.library.mu.Lock()
	mgr.library.roots = []*uploadRootState{{
		path:      "/mock",
		diskKey:   "mock",
		diskLabel: "mock",
		episodes: map[string]EpisodeRow{
			"T1/ep1": {ID: "T1/ep1", Root: "/mock", Task: "T1", UUID: "ep1", Status: "pass", Size: 10 * 1024 * 1024},
			"T1/ep2": {ID: "T1/ep2", Root: "/mock", Task: "T1", UUID: "ep2", Status: "pass", Size: 10 * 1024 * 1024},
			"T1/ep3": {ID: "T1/ep3", Root: "/mock", Task: "T1", UUID: "ep3", Status: "pass", Size: 100 * 1024 * 1024},
		},
		orderedIDs: []string{"T1/ep1", "T1/ep2", "T1/ep3"},
	}}
	mgr.library.rebuildLocked()
	mgr.library.mu.Unlock()

	mgr.cloud.UpdateUploadState("T1/ep1", func(st *UploadTaskState) {
		st.Status = "uploading"
		st.TotalBytes = 15 * 1024 * 1024
		st.TransferredBytes = 5 * 1024 * 1024
	}, false)

	// 模拟已有一条 10MB 数据在本批次完成，ep1 在 active，ep2 在 queue，ep3 未入队
	mgr.mu.Lock()
	mgr.batchDoneBytes = 10 * 1024 * 1024
	mgr.active["T1/ep1"] = &activeTaskHandle{cancel: func() {}, done: make(chan struct{})}
	mgr.queue["T1/ep2"] = EpisodeRow{ID: "T1/ep2", Size: 10 * 1024 * 1024}
	mgr.mu.Unlock()

	// 注入 30s 平滑速率：5 MiB/s（10 MiB / 2s）
	now := nowFloatSec()
	mgr.meter.mu.Lock()
	mgr.meter.total = 10 * 1024 * 1024
	mgr.meter.q = []meterPoint{
		{t: now - 2.0, total: 0},
		{t: now, total: 10 * 1024 * 1024},
	}
	mgr.meter.mu.Unlock()

	st := mgr.State()
	// 体积系数 = 15/10 = 1.5 -> ep2 估算 15 MiB；当前批次在途总额 = 15 + 15 = 30 MiB，已传 = 5 MiB，剩余 = 25 MiB（不含未入队的 ep3 100 MiB）
	wantRemaining := int64(25 * 1024 * 1024)
	wantTotal := int64(40 * 1024 * 1024)       // batchDone 10 + inFlight 30
	wantTransferred := int64(15 * 1024 * 1024) // batchDone 10 + inFlightDone 5
	if st.Summary.RemainingBytes != wantRemaining || st.Summary.TotalBatchBytes != wantTotal || st.Summary.TransferredBytes != wantTransferred {
		t.Fatalf("批次字节统计异常: remaining=%d(want %d) total=%d(want %d) transferred=%d(want %d)",
			st.Summary.RemainingBytes, wantRemaining, st.Summary.TotalBatchBytes, wantTotal, st.Summary.TransferredBytes, wantTransferred)
	}
	// 25 MiB / 5 MiB/s ≈ 5s
	if st.Summary.ETASeconds < 4.5 || st.Summary.ETASeconds > 5.6 {
		t.Fatalf("总剩余时间估算异常: got=%.2fs, want ~5s", st.Summary.ETASeconds)
	}
	if st.Summary.ETAFinishUnixMs <= time.Now().UnixMilli() {
		t.Fatalf("预计完成时间戳应晚于当前时间: %d", st.Summary.ETAFinishUnixMs)
	}

	// 暂停或断网等待时应清空 ETA，避免误导
	mgr.mu.Lock()
	mgr.paused = true
	mgr.mu.Unlock()
	pausedSt := mgr.State()
	if pausedSt.Summary.ETASeconds != 0 || pausedSt.Summary.ETAFinishUnixMs != 0 {
		t.Fatalf("暂停状态下不应返回 ETA: sec=%.2f finish=%d", pausedSt.Summary.ETASeconds, pausedSt.Summary.ETAFinishUnixMs)
	}

	mgr.mu.Lock()
	mgr.paused = false
	mgr.setNetWaitNoticeLocked("T1/ep1", "网络中断，等待恢复")
	mgr.mu.Unlock()
	waitSt := mgr.State()
	if waitSt.Summary.ETASeconds != 0 || waitSt.Summary.ETAFinishUnixMs != 0 {
		t.Fatalf("断网等待状态下不应返回 ETA: sec=%.2f finish=%d", waitSt.Summary.ETASeconds, waitSt.Summary.ETAFinishUnixMs)
	}

	// 清理测试中手工注入的 active 句柄，避免 defer mgr.Close() 等待；同时验证空闲态不再残留 networkWaitNotice
	mgr.mu.Lock()
	delete(mgr.active, "T1/ep1")
	delete(mgr.queue, "T1/ep2")
	mgr.mu.Unlock()
	idleSt := mgr.State()
	if idleSt.Summary.NetworkWaitNotice != "" {
		t.Fatalf("无活跃任务时不应残留 networkWaitNotice，实际 %q", idleSt.Summary.NetworkWaitNotice)
	}
}

func TestManagerUploadExcludesNonFinMcap(t *testing.T) {
	mockOSS := newMockOSSServer()
	ossSrv := httptest.NewServer(mockOSS)
	defer ossSrv.Close()

	var authMu sync.Mutex
	var authManifest []ManifestEntry

	cloudSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/policy":
			_ = json.NewEncoder(w).Encode(CloudPolicy{
				Locked:          false,
				RequiredVersion: "1.2.18",
				LatestVersion:   "1.2.18",
				LeaseSeconds:    30,
				Suppliers:       []CloudSupplier{{Name: "测试供应商", Abbr: "testsup"}},
			})
		case "/api/login":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"token": "tok-excl",
				"user": CloudUser{
					ID:           "user-excl",
					Username:     "inspector_excl",
					Supplier:     "测试供应商",
					SupplierAbbr: "testsup",
				},
			})
		case "/api/bootstrap":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"user": CloudUser{
					ID:           "user-excl",
					Username:     "inspector_excl",
					Supplier:     "测试供应商",
					SupplierAbbr: "testsup",
				},
				"tasks": []CloudTask{{ID: "PRT-001", Name: "抓取"}},
				"items": []CloudItem{},
			})
		case "/api/packages", "/api/uploads/progress":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		case "/api/uploads/status":
			_ = json.NewEncoder(w).Encode(UploadStatusResponse{
				Reviews: []CloudReviewRecord{
					{
						ID:       "rev-sync-01",
						SourceID: "PRT-001/ep-sync-01",
						Status:   "pass",
						UserID:   "user-excl",
					},
				},
			})
		case "/api/uploads/authorize":
			var req UploadAuthorizeRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			authMu.Lock()
			authManifest = append([]ManifestEntry(nil), req.Manifest...)
			authMu.Unlock()
			_ = json.NewEncoder(w).Encode(UploadAuthorizeResponse{
				Status:   "authorized",
				UploadID: "up-sync-01",
				Bucket:   AllowedBucket,
				Region:   AllowedRegion,
				Endpoint: PublicOSSEndpoint,
				Prefix:   "testsup/PRT-001/ep-sync-01/",
				Credentials: &STSCredentials{
					AccessKeyID:     "ak-excl",
					AccessKeySecret: "sk-excl",
					SecurityToken:   "sts-excl",
				},
			})
		case "/api/uploads/up-sync-01/complete":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok": true,
				"upload": map[string]any{
					"uploadId":    "up-sync-01",
					"completedAt": "2026-12-18T10:00:00Z",
				},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer cloudSrv.Close()

	rootDir := t.TempDir()
	epDir := filepath.Join(rootDir, "data_original", "PRT-001", "ep-sync-01")
	if err := os.MkdirAll(filepath.Join(epDir, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	srcMCAP := buildMinimalMCAPWithStats(t, 1765245338_000000000, 1765245358_000000000)
	mcapBytes, _ := os.ReadFile(srcMCAP)
	if err := os.WriteFile(filepath.Join(epDir, "ep-sync-01.FIN.mcap"), mcapBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	// 写入非 *FIN.mcap 的 .mcap 文件（含无效字节与子目录），验证扫描与上传均排除
	for _, excluded := range []string{"ep-sync-01.SYNC.mcap", "raw.mcap", filepath.Join("sub", "other.MCAP")} {
		if err := os.WriteFile(filepath.Join(epDir, excluded), []byte("not-a-fin-mcap"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(epDir, ".qc_pass"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(epDir, "meta.json"), []byte(`{"episode-uuid":"ep-sync-01","task-id":"PRT-001","operator-id":"op-1"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(epDir, "qc_record.json"), []byte(`{"episode_uuid":"ep-sync-01","status":"pass","inspector":{"id":"user-excl","username":"inspector_excl","supplier":"测试供应商"}}`), 0o600); err != nil {
		t.Fatal(err)
	}

	var uploadedMu sync.Mutex
	var uploadedDone bool

	store, err := statsdb.Open(filepath.Join(t.TempDir(), "upload-excl.db"))
	if err != nil {
		t.Fatalf("打开 SQLite 失败: %v", err)
	}
	defer store.Close()

	mgr, err := NewManager(ManagerOptions{
		Store:               store,
		StateDir:            t.TempDir(),
		CloudHTTPClient:     cloudSrv.Client(),
		OSSHTTPClient:       ossSrv.Client(),
		OverrideOSSEndpoint: ossSrv.URL,
		UseOSSPathStyle:     true,
		OnUploaded: func(episodeID string, receipt UploadReceipt) {
			if episodeID == "ep-sync-01" {
				uploadedMu.Lock()
				uploadedDone = true
				uploadedMu.Unlock()
			}
		},
	})
	if err != nil {
		t.Fatalf("NewManager 失败: %v", err)
	}
	defer mgr.Close()

	if _, err := mgr.UpdateSettings(UploadSettings{
		APIURL:         cloudSrv.URL,
		ClientVersion:  "1.2.18",
		Concurrency:    2,
		NetWaitMinutes: 5,
	}); err != nil {
		t.Fatalf("UpdateSettings 失败: %v", err)
	}
	if _, err := mgr.Login(context.Background(), LoginRequest{Username: "inspector_excl", Password: "password123"}); err != nil {
		t.Fatalf("Login 失败: %v", err)
	}

	snap, err := mgr.OpenRoot(context.Background(), rootDir)
	if err != nil {
		t.Fatalf("OpenRoot 失败: %v", err)
	}
	if len(snap.Library.Episodes) != 1 || snap.Library.Episodes[0].Error != "" {
		t.Fatalf("期望识别 1 条无错数据，实际: %+v", snap.Library.Episodes)
	}

	recRes, err := mgr.Reconcile(context.Background(), ReconcileOptions{Retry: true, Enqueue: true})
	if err != nil || recRes.Queued != 1 {
		t.Fatalf("Reconcile 入队异常: res=%+v err=%v", recRes, err)
	}

	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		uploadedMu.Lock()
		done := uploadedDone
		uploadedMu.Unlock()
		if done {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	uploadedMu.Lock()
	done := uploadedDone
	uploadedMu.Unlock()
	if !done {
		st := mgr.State()
		t.Fatalf("等待上传完成超时: tasks=%+v logs=%+v", st.Tasks, st.Logs)
	}

	authMu.Lock()
	gotManifest := append([]ManifestEntry(nil), authManifest...)
	authMu.Unlock()
	if len(gotManifest) != 3 {
		t.Fatalf("/authorize 清单期望 3 个文件，实际 %d: %+v", len(gotManifest), gotManifest)
	}
	wantPaths := []string{"ep-sync-01.FIN.mcap", "meta.json", "qc_record.json"}
	for i, want := range wantPaths {
		if gotManifest[i].Path != want {
			t.Fatalf("authManifest[%d] 期望 %s，实际 %s", i, want, gotManifest[i].Path)
		}
	}

	mockOSS.mu.Lock()
	objectKeys := make([]string, 0, len(mockOSS.objects))
	for k := range mockOSS.objects {
		objectKeys = append(objectKeys, k)
	}
	mockOSS.mu.Unlock()
	if len(objectKeys) != 3 {
		t.Fatalf("OSS 上传对象数量期望 3，实际 %d: %v", len(objectKeys), objectKeys)
	}
	for _, forbidden := range []string{
		"testsup/PRT-001/ep-sync-01/ep-sync-01.SYNC.mcap",
		"testsup/PRT-001/ep-sync-01/raw.mcap",
		"testsup/PRT-001/ep-sync-01/sub/other.MCAP",
	} {
		mockOSS.mu.Lock()
		_, exists := mockOSS.objects[forbidden]
		mockOSS.mu.Unlock()
		if exists {
			t.Fatalf("非 *FIN.mcap 文件不应上传到 OSS: %s", forbidden)
		}
	}

	upRecs, err := store.ListUploadRecords(10)
	if err != nil || len(upRecs) == 0 || upRecs[0].FileCount != 3 {
		t.Fatalf("upload_records 期望 FileCount=3，实际 err=%v recs=%+v", err, upRecs)
	}
	if _, err := os.Stat(filepath.Join(epDir, ".qc_upload.json")); err != nil {
		t.Fatalf("未生成 .qc_upload.json 回执: %v", err)
	}
}

func TestManagerLightweightStatusMethods(t *testing.T) {
	var nilMgr *Manager
	if nilMgr.ActiveCount() != 0 {
		t.Fatalf("nil Manager ActiveCount 应为 0")
	}
	if busy, _ := nilMgr.BusyStatus(); busy {
		t.Fatalf("nil Manager BusyStatus 应为 false")
	}

	mgr := &Manager{
		active: make(map[string]*activeTaskHandle),
	}
	if got := mgr.ActiveCount(); got != 0 {
		t.Fatalf("空闲时 ActiveCount 期望 0，实际 %d", got)
	}
	if busy, reason := mgr.BusyStatus(); busy || reason != "" {
		t.Fatalf("空闲时 BusyStatus 期望 (false, \"\")，实际 (%v, %q)", busy, reason)
	}

	mgr.mu.Lock()
	mgr.scanProgress = &UploadScanProgress{Active: true}
	mgr.mu.Unlock()
	if busy, reason := mgr.BusyStatus(); !busy || reason != "正在扫描上传目录" {
		t.Fatalf("扫描中 BusyStatus 异常: (%v, %q)", busy, reason)
	}

	mgr.mu.Lock()
	mgr.active["task/ep-1"] = &activeTaskHandle{}
	mgr.active["task/ep-2"] = &activeTaskHandle{}
	mgr.mu.Unlock()
	if got := mgr.ActiveCount(); got != 2 {
		t.Fatalf("活跃上传时 ActiveCount 期望 2，实际 %d", got)
	}
	if busy, reason := mgr.BusyStatus(); !busy || reason != "当前有 2 条数据正在上传" {
		t.Fatalf("活跃上传时 BusyStatus 异常: (%v, %q)", busy, reason)
	}
	mgr.mu.Lock()
	mgr.finalizing = map[string]*activeTaskHandle{"task/ep-3": {}}
	mgr.mu.Unlock()
	if got := mgr.ActiveCount(); got != 3 {
		t.Fatalf("包含收尾队列时 ActiveCount 期望 3，实际 %d", got)
	}
}

func TestManagerDecoupledFinalizationReleasesTransferSlot(t *testing.T) {
	mockOSS := newMockOSSServer()
	ossSrv := httptest.NewServer(mockOSS)
	defer ossSrv.Close()

	ep1CompleteEntered := make(chan struct{})
	releaseEp1Complete := make(chan struct{})
	var ep1CompleteOnce sync.Once

	var cloudMu sync.Mutex
	authorizedMap := make(map[string]string)

	cloudSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/policy":
			_ = json.NewEncoder(w).Encode(CloudPolicy{
				Locked:          false,
				RequiredVersion: "1.2.19",
				LatestVersion:   "1.2.19",
				LeaseSeconds:    30,
				Suppliers:       []CloudSupplier{{Name: "测试供应商", Abbr: "testsup"}},
			})
		case "/api/login":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"token": "tok-pipe",
				"user": CloudUser{
					ID:           "user-pipe",
					Username:     "inspector-pipe",
					Supplier:     "测试供应商",
					SupplierAbbr: "testsup",
				},
			})
		case "/api/bootstrap":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"user": CloudUser{
					ID:           "user-pipe",
					Username:     "inspector-pipe",
					Supplier:     "测试供应商",
					SupplierAbbr: "testsup",
				},
				"tasks": []CloudTask{{ID: "PRT-001", Name: "抓取", SceneName: "scene_a"}},
			})
		case "/api/logout", "/api/packages", "/api/uploads/progress":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		case "/api/uploads/status":
			_ = json.NewEncoder(w).Encode(UploadStatusResponse{
				Reviews: []CloudReviewRecord{
					{ID: "rev-1", SourceID: "PRT-001/ep-pipe-1", Status: "pass", UserID: "user-pipe"},
					{ID: "rev-2", SourceID: "PRT-001/ep-pipe-2", Status: "pass", UserID: "user-pipe"},
				},
			})
		case "/api/uploads/authorize":
			var req UploadAuthorizeRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			upID := "up-pipe-1"
			if req.RelativeDirectory == "PRT-001/ep-pipe-2" {
				upID = "up-pipe-2"
			}
			cloudMu.Lock()
			authorizedMap[upID] = req.RelativeDirectory
			cloudMu.Unlock()
			_ = json.NewEncoder(w).Encode(UploadAuthorizeResponse{
				Status:   "authorized",
				UploadID: upID,
				Bucket:   AllowedBucket,
				Region:   AllowedRegion,
				Endpoint: PublicOSSEndpoint,
				Prefix:   "testsup/" + req.RelativeDirectory + "/",
				Credentials: &STSCredentials{
					AccessKeyID:     "ak-pipe",
					AccessKeySecret: "sk-pipe",
					SecurityToken:   "sts-pipe",
				},
			})
		case "/api/uploads/up-pipe-1/complete":
			ep1CompleteOnce.Do(func() { close(ep1CompleteEntered) })
			select {
			case <-releaseEp1Complete:
			case <-r.Context().Done():
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok":     true,
				"upload": map[string]any{"uploadId": "up-pipe-1", "completedAt": "2026-12-22T10:00:01Z"},
			})
		case "/api/uploads/up-pipe-2/complete":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok":     true,
				"upload": map[string]any{"uploadId": "up-pipe-2", "completedAt": "2026-12-22T10:00:02Z"},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer cloudSrv.Close()

	dataRoot := filepath.Join(t.TempDir(), "data_original")
	for _, epUUID := range []string{"ep-pipe-1", "ep-pipe-2"} {
		epDir := filepath.Join(dataRoot, "PRT-001", epUUID)
		if err := os.MkdirAll(epDir, 0o755); err != nil {
			t.Fatal(err)
		}
		_ = os.WriteFile(filepath.Join(epDir, epUUID+".FIN.mcap"), []byte("mcap-data-"+epUUID), 0o600)
		_ = os.WriteFile(filepath.Join(epDir, "meta.json"), []byte(`{"episode-uuid":"`+epUUID+`","task-id":"PRT-001","operator-id":"op01"}`), 0o600)
		_ = os.WriteFile(filepath.Join(epDir, "qc_record.json"), []byte(`{"status":"pass","episode_uuid":"`+epUUID+`","inspector":{"id":"user-pipe","username":"inspector-pipe"}}`), 0o600)
		_ = os.WriteFile(filepath.Join(epDir, ".qc_pass"), nil, 0o600)
	}

	mgr, err := NewManager(ManagerOptions{
		StateDir:            t.TempDir(),
		CloudHTTPClient:     cloudSrv.Client(),
		OSSHTTPClient:       ossSrv.Client(),
		OverrideOSSEndpoint: ossSrv.URL,
		UseOSSPathStyle:     true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	if _, err := mgr.UpdateSettings(UploadSettings{
		APIURL:        cloudSrv.URL,
		ClientVersion: "1.2.19",
		Concurrency:   1, // 仅 1 个传输槽，验证包 1 进入收尾确认后立即释放传输槽给包 2
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.Login(context.Background(), LoginRequest{Username: "inspector-pipe", Password: "password123"}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.OpenRoot(context.Background(), dataRoot); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.Reconcile(context.Background(), ReconcileOptions{Retry: true, Enqueue: true}); err != nil {
		t.Fatal(err)
	}

	// 等待包 1 卡在 /complete 收尾阶段
	select {
	case <-ep1CompleteEntered:
	case <-time.After(10 * time.Second):
		t.Fatalf("等待 ep-pipe-1 进入 /complete 超时")
	}

	// 在包 1 尚未完成 /complete 时，包 2 必须已经被调度完成 OSS 上传和自己的 /complete
	deadline := time.Now().Add(10 * time.Second)
	ep2Done := false
	for time.Now().Before(deadline) {
		if st, ok := mgr.cloud.GetUploadState("PRT-001/ep-pipe-2"); ok && st.Status == "completed" {
			ep2Done = true
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	if !ep2Done {
		close(releaseEp1Complete)
		t.Fatalf("并发为 1 且包 1 阻塞在 /complete 时，包 2 未立即接管传输槽完成上传")
	}

	// 放行包 1 的 /complete，验证两包均完成且生成回执
	close(releaseEp1Complete)
	deadline = time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		st1, _ := mgr.cloud.GetUploadState("PRT-001/ep-pipe-1")
		if st1.Status == "completed" && mgr.ActiveCount() == 0 {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	if st1, _ := mgr.cloud.GetUploadState("PRT-001/ep-pipe-1"); st1.Status != "completed" {
		t.Fatalf("放行后 ep-pipe-1 应完成，实际状态=%s err=%s", st1.Status, st1.Error)
	}
	for _, epUUID := range []string{"ep-pipe-1", "ep-pipe-2"} {
		if _, err := os.Stat(filepath.Join(dataRoot, "PRT-001", epUUID, ".qc_upload.json")); err != nil {
			t.Fatalf("未生成 %s 的 .qc_upload.json 回执: %v", epUUID, err)
		}
	}
}

func TestSelectQueuedRowsOrderedByID(t *testing.T) {
	cloudCli, err := NewCloudClient(CloudClientOptions{StateDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	mgr := &Manager{
		cloud:      cloudCli,
		queue:      make(map[string]EpisodeRow),
		active:     make(map[string]*activeTaskHandle),
		finalizing: make(map[string]*activeTaskHandle),
	}
	// 移除多盘负载均衡与入队 FIFO 后，多盘排队也应严格按 ID 升序出队
	rows := []EpisodeRow{
		{ID: "PRT-900/ep-b1", Root: `F:\rosbagdata\data_original`},
		{ID: "PRT-100/ep-a2", Root: `E:\rosbagdata\data_original`},
		{ID: "PRT-100/ep-a1", Root: `E:\rosbagdata\data_original`},
		{ID: "PRT-900/ep-b2", Root: `F:\rosbagdata\data_original`},
	}
	mgr.mu.Lock()
	for _, r := range rows {
		mgr.queue[r.ID] = r
	}
	picked := mgr.selectQueuedRowsLocked(time.Now().UnixMilli(), 2, false)
	mgr.mu.Unlock()

	if len(picked) != 2 {
		t.Fatalf("期望挑选 2 条，实际 %d", len(picked))
	}
	if picked[0].ID != "PRT-100/ep-a1" || picked[1].ID != "PRT-100/ep-a2" {
		t.Fatalf("应严格按 ID 升序挑选，实际 %s, %s", picked[0].ID, picked[1].ID)
	}
}

func TestCloudSilentProgressReportThrottleAndIsolation(t *testing.T) {
	var progressHits atomic.Int32
	var progressStatus atomic.Int32
	progressStatus.Store(http.StatusInternalServerError)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/uploads/progress" {
			progressHits.Add(1)
			w.WriteHeader(int(progressStatus.Load()))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	cc, err := NewCloudClient(CloudClientOptions{
		StateDir:   t.TempDir(),
		APIURL:     srv.URL,
		AppVersion: "1.2.19",
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if cc.progressInterval != 15*time.Second {
		t.Fatalf("默认进度上报节流间隔期望 15s，实际 %v", cc.progressInterval)
	}

	// 故意将 lastVerified 设为已过期：若进度上报误走 doJSON 触发 CheckLease，将立刻导致客户端锁定
	cc.mu.Lock()
	cc.device = &DeviceCredential{Token: "tok-silent", User: CloudUser{ID: "u-1", Username: "tester"}}
	cc.locked = false
	cc.hardLocked = false
	cc.online = true
	cc.leaseMs = 5000
	cc.lastVerified = time.Now().Add(-10 * time.Second)
	cc.progressInterval = 180 * time.Millisecond
	cc.mu.Unlock()

	cc.UpdateUploadState("PRT-001/ep-1", func(st *UploadTaskState) {
		st.UploadID = "up-1"
		st.Status = "uploading"
		st.Progress = 0.2
	}, false)
	cc.UpdateUploadState("PRT-001/ep-1", func(st *UploadTaskState) {
		st.UploadID = "up-1"
		st.Status = "uploading"
		st.Progress = 0.5
	}, false)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && progressHits.Load() < 1 {
		time.Sleep(15 * time.Millisecond)
	}
	time.Sleep(60 * time.Millisecond)
	if got := progressHits.Load(); got != 1 {
		t.Fatalf("同状态节流窗口内期望仅上报 1 次，实际 %d 次", got)
	}

	// 状态变更应立即绕过同状态节流上报
	cc.UpdateUploadState("PRT-001/ep-1", func(st *UploadTaskState) {
		st.UploadID = "up-1"
		st.Status = "verifying"
		st.Progress = 1
	}, false)
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && progressHits.Load() < 2 {
		time.Sleep(15 * time.Millisecond)
	}
	if got := progressHits.Load(); got != 2 {
		t.Fatalf("状态变化后应立即触发第 2 次上报，实际 %d 次", got)
	}

	// 超过节流窗口后同状态应允许再次上报
	time.Sleep(210 * time.Millisecond)
	cc.UpdateUploadState("PRT-001/ep-1", func(st *UploadTaskState) {
		st.UploadID = "up-1"
		st.Status = "verifying"
		st.Progress = 1
	}, false)
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && progressHits.Load() < 3 {
		time.Sleep(15 * time.Millisecond)
	}
	if got := progressHits.Load(); got != 3 {
		t.Fatalf("超过节流间隔后应触发第 3 次上报，实际 %d 次", got)
	}

	snap := cc.Snapshot()
	if snap.Locked || snap.ConnectionWarning != "" {
		t.Fatalf("静默进度上报遇 500 不应触发锁定或告警: locked=%v warn=%q", snap.Locked, snap.ConnectionWarning)
	}
}

func TestCloudLeaseSoftGraceAndHardLockUpgrade(t *testing.T) {
	newTestMgr := func(t *testing.T, handler http.HandlerFunc) (*Manager, *httptest.Server) {
		t.Helper()
		srv := httptest.NewServer(handler)
		t.Cleanup(srv.Close)
		mgr, err := NewManager(ManagerOptions{
			StateDir:        t.TempDir(),
			CloudHTTPClient: srv.Client(),
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(mgr.Close)
		if _, err := mgr.UpdateSettings(UploadSettings{
			APIURL:        srv.URL,
			ClientVersion: "1.2.19",
			Concurrency:   2,
		}); err != nil {
			t.Fatal(err)
		}
		return mgr, srv
	}

	attachFakeActive := func(t *testing.T, mgr *Manager, epID string) context.Context {
		t.Helper()
		taskCtx, rawCancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		var closeOnce sync.Once
		cancel := func() {
			rawCancel()
			closeOnce.Do(func() { close(done) })
		}
		mgr.mu.Lock()
		mgr.active[epID] = &activeTaskHandle{cancel: cancel, done: done}
		mgr.mu.Unlock()
		t.Cleanup(func() {
			cancel()
			mgr.mu.Lock()
			delete(mgr.active, epID)
			mgr.mu.Unlock()
		})
		return taskCtx
	}

	// 1. 未经过首次验证的会话（lastVerified 为零值）调用 CheckLease 必须直接硬锁，不进入软锁宽限
	ccUnverified, err := NewCloudClient(CloudClientOptions{StateDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	ccUnverified.mu.Lock()
	ccUnverified.device = &DeviceCredential{Token: "tok-0", User: CloudUser{ID: "u-0"}}
	ccUnverified.locked = false
	ccUnverified.hardLocked = false
	ccUnverified.lastVerified = time.Time{}
	ccUnverified.mu.Unlock()
	ccUnverified.CheckLease()
	unvSnap := ccUnverified.Snapshot()
	if !unvSnap.Locked || !unvSnap.HardLocked || unvSnap.LeaseGraceExpired {
		t.Fatalf("未验证会话应直接硬锁且非宽限到期: %+v", unvSnap)
	}

	// 2. 已验证会话网络超时 -> 软锁放行在途 OSS 传输但阻止新包 -> 软锁期间遇 401 立刻硬锁且日志归因「云端强制锁定」而非「宽限期」
	var return401 atomic.Bool
	var initPolicyOnce sync.Once
	initPolicyDone := make(chan struct{})
	mgr1, _ := newTestMgr(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/api/policy" {
			if return401.Load() {
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = w.Write([]byte(`{"error":"token expired"}`))
				return
			}
			_, _ = w.Write([]byte(`{"requiredVersion":"1.2.19","latestVersion":"1.2.19","leaseSeconds":25,"locked":false}`))
			initPolicyOnce.Do(func() { close(initPolicyDone) })
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{}`))
	})
	select {
	case <-initPolicyDone:
	case <-time.After(3 * time.Second):
		t.Fatalf("等待 mgr1 初始策略刷新超时")
	}
	// 等待 UpdateSettings 异步发起的首次 Refresh 完全退出，避免与后续测试主动 Refresh 发生去重竞态
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); {
		mgr1.cloud.mu.Lock()
		busy := mgr1.cloud.refreshing
		mgr1.cloud.mu.Unlock()
		if !busy {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	taskCtx1 := attachFakeActive(t, mgr1, "PRT-001/ep-1")
	mgr1.mu.Lock()
	mgr1.cloudStateObserved = true
	mgr1.lastCloudLocked = false
	mgr1.lastCloudHardLock = false
	mgr1.mu.Unlock()

	mgr1.cloud.mu.Lock()
	mgr1.cloud.sessionEpoch++
	mgr1.cloud.device = &DeviceCredential{Token: "tok-1", User: CloudUser{ID: "u-1", Username: "op1"}}
	mgr1.cloud.bootstrappedAt = time.Now()
	mgr1.cloud.locked = false
	mgr1.cloud.hardLocked = false
	mgr1.cloud.online = true
	mgr1.cloud.leaseMs = 1000
	mgr1.cloud.leaseGrace = 120 * time.Second
	mgr1.cloud.lastVerified = time.Now().Add(-5 * time.Second)
	mgr1.cloud.mu.Unlock()

	mgr1.cloud.CheckLease()
	snapSoft := mgr1.cloud.Snapshot()
	if !snapSoft.Locked || snapSoft.HardLocked || snapSoft.LeaseGraceExpired {
		t.Fatalf("首次租约超时应进入软锁宽限: %+v", snapSoft)
	}
	if err := mgr1.cloud.AssertAllowed(); err == nil {
		t.Fatalf("软锁期间 AssertAllowed 应阻止新包调度")
	}
	if err := mgr1.cloud.AssertTransferAllowed(); err != nil {
		t.Fatalf("软锁宽限期内 AssertTransferAllowed 应放行在途 OSS 传输，实际报错: %v", err)
	}
	if taskCtx1.Err() != nil {
		t.Fatalf("软锁宽限期内不应误杀在途 OSS 传输")
	}

	// 软锁期间控制面返回 401 -> 必须立即硬锁并取消在途任务，日志归因应为「云端强制锁定」而非「宽限期」
	return401.Store(true)
	if err := mgr1.cloud.Refresh(context.Background()); err == nil {
		t.Fatalf("401 策略响应应返回错误")
	}
	snapHard401 := mgr1.cloud.Snapshot()
	if !snapHard401.Locked || !snapHard401.HardLocked || snapHard401.LeaseGraceExpired {
		t.Fatalf("401 应触发非宽限到期硬锁: %+v", snapHard401)
	}
	if taskCtx1.Err() == nil {
		t.Fatalf("401 硬锁必须立即中止在途 OSS 传输")
	}
	logs1, _ := mgr1.logBuf.Tail(20)
	joined1 := strings.Join(logs1, "\n")
	if !strings.Contains(joined1, "进入 120s 网络抖动宽限期") {
		t.Fatalf("缺少软锁宽限日志: %s", joined1)
	}
	if !strings.Contains(joined1, "云端强制锁定") || strings.Contains(joined1, "超过 120s 宽限期") {
		t.Fatalf("软锁期间 401 应记录「云端强制锁定」而非误报宽限期届满: %s", joined1)
	}

	// 3. 软锁持续超过宽限期 -> 自动升级为硬锁并中止在途传输，随后策略恢复时自动解锁并写恢复日志
	var allowPolicy atomic.Bool
	allowPolicy.Store(true)
	var initPolicy2Once sync.Once
	initPolicy2Done := make(chan struct{})
	mgr2, _ := newTestMgr(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/api/policy" && allowPolicy.Load() {
			_, _ = w.Write([]byte(`{"requiredVersion":"1.2.19","latestVersion":"1.2.19","leaseSeconds":25,"locked":false}`))
			initPolicy2Once.Do(func() { close(initPolicy2Done) })
			return
		}
		if r.URL.Path == "/api/bootstrap" {
			_, _ = w.Write([]byte(`{"user":{"id":"u-2","username":"op2","supplier":"s"},"tasks":[],"items":[]}`))
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	select {
	case <-initPolicy2Done:
	case <-time.After(3 * time.Second):
		t.Fatalf("等待 mgr2 初始策略刷新超时")
	}
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); {
		mgr2.cloud.mu.Lock()
		busy := mgr2.cloud.refreshing
		mgr2.cloud.mu.Unlock()
		if !busy {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	allowPolicy.Store(false)

	taskCtx2 := attachFakeActive(t, mgr2, "PRT-001/ep-2")
	mgr2.mu.Lock()
	mgr2.cloudStateObserved = true
	mgr2.lastCloudLocked = false
	mgr2.lastCloudHardLock = false
	mgr2.mu.Unlock()

	mgr2.cloud.mu.Lock()
	mgr2.cloud.sessionEpoch++
	mgr2.cloud.device = &DeviceCredential{Token: "tok-2", User: CloudUser{ID: "u-2", Username: "op2"}}
	mgr2.cloud.bootstrappedAt = time.Now()
	mgr2.cloud.locked = false
	mgr2.cloud.hardLocked = false
	mgr2.cloud.online = true
	mgr2.cloud.leaseMs = 1000
	mgr2.cloud.leaseGrace = 100 * time.Millisecond
	mgr2.cloud.lastVerified = time.Now().Add(-5 * time.Second)
	mgr2.cloud.mu.Unlock()

	mgr2.cloud.CheckLease()
	if taskCtx2.Err() != nil {
		t.Fatalf("宽限未届满时不应取消在途任务")
	}

	mgr2.cloud.mu.Lock()
	mgr2.cloud.leaseExpiredAt = time.Now().Add(-200 * time.Millisecond)
	mgr2.cloud.mu.Unlock()
	mgr2.cloud.CheckLease()

	snapGraceExp := mgr2.cloud.Snapshot()
	if !snapGraceExp.Locked || !snapGraceExp.HardLocked || !snapGraceExp.LeaseGraceExpired {
		t.Fatalf("宽限期届满应升级为 LeaseGraceExpired 硬锁: %+v", snapGraceExp)
	}
	if err := mgr2.cloud.AssertTransferAllowed(); err == nil {
		t.Fatalf("宽限期届满后 AssertTransferAllowed 应拒绝继续传输")
	}
	if taskCtx2.Err() == nil {
		t.Fatalf("宽限期届满后应立即中止在途任务")
	}

	allowPolicy.Store(true)
	if err := mgr2.cloud.Refresh(context.Background()); err != nil {
		t.Fatalf("网络恢复后 Refresh 失败: %v", err)
	}
	snapRecovered := mgr2.cloud.Snapshot()
	if snapRecovered.Locked || snapRecovered.HardLocked || snapRecovered.LeaseGraceExpired {
		t.Fatalf("策略恢复后应清除全部锁定标记: %+v", snapRecovered)
	}
	logs2, _ := mgr2.logBuf.Tail(20)
	joined2 := strings.Join(logs2, "\n")
	if !strings.Contains(joined2, "已安全中止 1 个在途任务并保留断点") {
		t.Fatalf("缺少宽限期届满中止日志: %s", joined2)
	}
	if !strings.Contains(joined2, "云端租约连接已恢复") {
		t.Fatalf("缺少租约恢复日志: %s", joined2)
	}
}

func TestManagerManifestMismatchFallbackToFullEpisodeFolder(t *testing.T) {
	mockOSS := newMockOSSServer()
	ossSrv := httptest.NewServer(mockOSS)
	defer ossSrv.Close()

	var authMu sync.Mutex
	var authAttemptManifests [][]ManifestEntry
	var completed atomic.Bool

	cloudSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/policy":
			_, _ = w.Write([]byte(`{
				"requiredVersion":"1.2.19",
				"latestVersion":"1.2.19",
				"leaseSeconds":30,
				"locked":false,
				"automaticAcceptance":false,
				"suppliers":[{"name":"TestSupplier","abbr":"testsup"}]
			}`))
		case "/api/login":
			_, _ = w.Write([]byte(`{
				"token":"tok-full-fallback",
				"user":{"id":"user-fb","username":"inspector-fb","supplier":"TestSupplier","supplierAbbr":"testsup"}
			}`))
		case "/api/bootstrap":
			_, _ = w.Write([]byte(`{
				"user":{"id":"user-fb","username":"inspector-fb","supplier":"TestSupplier","supplierAbbr":"testsup"},
				"tasks":[{"id":"PRT-001","name":"Task 1"}],
				"items":[],
				"metaDefaults":{}
			}`))
		case "/api/packages", "/api/uploads/progress":
			_, _ = w.Write([]byte(`{"ok":true}`))
		case "/api/uploads/status":
			_ = json.NewEncoder(w).Encode(UploadStatusResponse{
				Reviews: []CloudReviewRecord{
					{
						ID:       "rev-fb-01",
						SourceID: "PRT-001/ep-fb-01",
						Status:   "pass",
						UserID:   "user-fb",
					},
				},
			})
		case "/api/uploads/authorize":
			var req UploadAuthorizeRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			authMu.Lock()
			authAttemptManifests = append(authAttemptManifests, append([]ManifestEntry(nil), req.Manifest...))
			authMu.Unlock()

			// 模拟云端已按原版全目录清单登记了包含 SYNC.mcap 的文件列表：
			// 首次过滤清单缺少 SYNC.mcap 时拒绝，回退整文件夹清单后放行授权。
			hasSync := false
			for _, item := range req.Manifest {
				if item.Path == "ep-fb-01.SYNC.mcap" {
					hasSync = true
					break
				}
			}
			if !hasSync {
				w.WriteHeader(http.StatusConflict)
				_, _ = w.Write([]byte(`{"error":"采集原始文件与已登记清单不同，请核对原始文件；数据和上传断点已保留"}`))
				return
			}
			_, _ = w.Write([]byte(`{
				"uploadId":"up-fb-01",
				"status":"uploading",
				"resumed":true,
				"bucket":"prt-embodied-data",
				"region":"cn-beijing",
				"endpoint":"oss-cn-beijing.aliyuncs.com",
				"prefix":"testsup/PRT-001/ep-fb-01/",
				"credentials":{"accessKeyId":"ak-fb","accessKeySecret":"sk-fb","securityToken":"sts-fb"}
			}`))
		case "/api/uploads/up-fb-01/complete":
			completed.Store(true)
			_, _ = w.Write([]byte(`{"upload":{"id":"up-fb-01","status":"complete","completedAt":"2026-12-22T15:00:00Z"}}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer cloudSrv.Close()

	dataRoot := t.TempDir()
	epDir := filepath.Join(dataRoot, "PRT-001", "ep-fb-01")
	if err := os.MkdirAll(epDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(epDir, "ep-fb-01.FIN.mcap"), []byte("fin-mcap-data"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(epDir, "ep-fb-01.SYNC.mcap"), []byte("sync-mcap-data"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(epDir, "meta.json"), []byte(`{"episode-uuid":"ep-fb-01","task-id":"PRT-001"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(epDir, "qc_record.json"), []byte(`{"status":"pass","episode_uuid":"ep-fb-01"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(epDir, ".qc_pass"), nil, 0o600); err != nil {
		t.Fatal(err)
	}

	mgr, err := NewManager(ManagerOptions{
		StateDir:            t.TempDir(),
		CloudHTTPClient:     cloudSrv.Client(),
		OSSHTTPClient:       ossSrv.Client(),
		OverrideOSSEndpoint: ossSrv.URL,
		UseOSSPathStyle:     true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	if _, err := mgr.UpdateSettings(UploadSettings{
		APIURL:        cloudSrv.URL,
		ClientVersion: "1.2.19",
		Concurrency:   1,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.Login(context.Background(), LoginRequest{Username: "inspector-fb", Password: "password123"}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.OpenRoot(context.Background(), dataRoot); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.Reconcile(context.Background(), ReconcileOptions{Retry: true, Enqueue: true}); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		st, _ := mgr.cloud.GetUploadState("PRT-001/ep-fb-01")
		if completed.Load() && st.Status == "completed" {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	st, _ := mgr.cloud.GetUploadState("PRT-001/ep-fb-01")
	if !completed.Load() || st.Status != "completed" {
		logs, _ := mgr.logBuf.Tail(30)
		t.Fatalf("清单不一致回退整文件夹上传未完成: status=%s err=%s logs=%v", st.Status, st.Error, logs)
	}

	authMu.Lock()
	attempts := len(authAttemptManifests)
	firstLen := 0
	secondLen := 0
	if attempts >= 2 {
		firstLen = len(authAttemptManifests[0])
		secondLen = len(authAttemptManifests[1])
	}
	authMu.Unlock()
	if attempts != 2 || firstLen != 3 || secondLen != 4 {
		t.Fatalf("期望先用 3 文件过滤清单授权被拒后再用 4 文件全量清单重试成功，实际 attempts=%d first=%d second=%d", attempts, firstLen, secondLen)
	}

	mockOSS.mu.Lock()
	_, uploadedSync := mockOSS.objects["testsup/PRT-001/ep-fb-01/ep-fb-01.SYNC.mcap"]
	_, uploadedFin := mockOSS.objects["testsup/PRT-001/ep-fb-01/ep-fb-01.FIN.mcap"]
	mockOSS.mu.Unlock()
	if !uploadedFin || !uploadedSync {
		t.Fatalf("回退全量上传后 OSS 应同时包含 FIN.mcap 与 SYNC.mcap: fin=%v sync=%v", uploadedFin, uploadedSync)
	}
	if _, err := os.Stat(filepath.Join(epDir, ".qc_upload.json")); err != nil {
		t.Fatalf("回退全量上传完成后未生成 .qc_upload.json 回执: %v", err)
	}
}

func TestManagerBatchQCModeSerialAutoUploadAndUndo(t *testing.T) {
	mockOSS := newMockOSSServer()
	var inFlightUploads atomic.Int32
	var maxInFlight atomic.Int32
	blockEp1 := make(chan struct{})
	ep1Started := make(chan struct{})
	var ep1StartedOnce sync.Once

	ossSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut && strings.Contains(r.URL.Path, "FIN.mcap") {
			cur := inFlightUploads.Add(1)
			for {
				prev := maxInFlight.Load()
				if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
					break
				}
			}
			defer inFlightUploads.Add(-1)
			if strings.Contains(r.URL.Path, "ep-qc-1") {
				ep1StartedOnce.Do(func() { close(ep1Started) })
				select {
				case <-blockEp1:
				case <-r.Context().Done():
					return
				}
			}
		}
		mockOSS.ServeHTTP(w, r)
	}))
	defer ossSrv.Close()
	var unblockEp1Once sync.Once
	unblockEp1 := func() { unblockEp1Once.Do(func() { close(blockEp1) }) }
	defer unblockEp1()

	var completedMu sync.Mutex
	completedIDs := make(map[string]bool)

	cloudSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/api/policy":
			_, _ = w.Write([]byte(`{
				"requiredVersion":"1.2.19",
				"latestVersion":"1.2.19",
				"leaseSeconds":30,
				"locked":false,
				"automaticAcceptance":false,
				"suppliers":[{"name":"TestSupplier","abbr":"testsup"}]
			}`))
		case r.URL.Path == "/api/login":
			_, _ = w.Write([]byte(`{
				"token":"tok-qc-auto",
				"user":{"id":"user-qc","username":"inspector-qc","supplier":"TestSupplier","supplierAbbr":"testsup"}
			}`))
		case r.URL.Path == "/api/bootstrap":
			_, _ = w.Write([]byte(`{
				"user":{"id":"user-qc","username":"inspector-qc","supplier":"TestSupplier","supplierAbbr":"testsup"},
				"tasks":[{"id":"PRT-001","name":"Task 1"}],
				"items":[],
				"metaDefaults":{}
			}`))
		case r.URL.Path == "/api/packages" || r.URL.Path == "/api/uploads/progress":
			_, _ = w.Write([]byte(`{"ok":true}`))
		case r.URL.Path == "/api/reviews":
			var req ReviewSubmission
			_ = json.NewDecoder(r.Body).Decode(&req)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"review": CloudReviewRecord{
					ID:        "rev-" + req.EpisodeID,
					SourceID:  req.SourceID,
					EpisodeID: req.EpisodeID,
					Status:    req.Status,
					UserID:    "user-qc",
				},
			})
		case r.URL.Path == "/api/uploads/status":
			_ = json.NewEncoder(w).Encode(UploadStatusResponse{
				Reviews: []CloudReviewRecord{
					{ID: "rev-ep-qc-1", SourceID: "PRT-001/ep-qc-1", EpisodeID: "ep-qc-1", Status: "pass", UserID: "user-qc"},
					{ID: "rev-ep-qc-2", SourceID: "PRT-001/ep-qc-2", EpisodeID: "ep-qc-2", Status: "pass", UserID: "user-qc"},
				},
			})
		case r.URL.Path == "/api/uploads/authorize":
			var req UploadAuthorizeRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			epUUID := filepath.Base(filepath.FromSlash(req.RelativeDirectory))
			_ = json.NewEncoder(w).Encode(UploadAuthorizeResponse{
				UploadID: "up-" + epUUID,
				Status:   "uploading",
				Bucket:   AllowedBucket,
				Region:   AllowedRegion,
				Endpoint: PublicOSSEndpoint,
				Prefix:   "testsup/" + req.RelativeDirectory + "/",
				Credentials: &STSCredentials{
					AccessKeyID:     "ak-qc",
					AccessKeySecret: "sk-qc",
					SecurityToken:   "sts-qc",
				},
			})
		case strings.HasPrefix(r.URL.Path, "/api/uploads/") && strings.HasSuffix(r.URL.Path, "/complete"):
			upID := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/api/uploads/"), "/complete")
			completedMu.Lock()
			completedIDs[upID] = true
			completedMu.Unlock()
			_, _ = w.Write([]byte(`{"upload":{"id":"` + upID + `","status":"complete","completedAt":"2026-12-22T15:40:00Z"}}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer cloudSrv.Close()

	dataRoot := t.TempDir()
	makePassEp := func(uuid string) {
		epDir := filepath.Join(dataRoot, "PRT-001", uuid)
		if err := os.MkdirAll(epDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(epDir, uuid+".FIN.mcap"), []byte("fin-data-"+uuid), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(epDir, "meta.json"), []byte(`{"episode-uuid":"`+uuid+`","task-id":"PRT-001","environment-id":"env-1","operator-id":"op-1"}`), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(epDir, "qc_record.json"), []byte(`{"status":"pass","episode_uuid":"`+uuid+`","inspector":{"id":"user-qc","username":"inspector-qc"}}`), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(epDir, ".qc_pass"), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	makePassEp("ep-qc-1")
	makePassEp("ep-qc-2")
	// 第 3 条保持待质检，随后手动标合格并测试 Z 键撤销取消自动上传
	ep3Dir := filepath.Join(dataRoot, "PRT-001", "ep-qc-3")
	if err := os.MkdirAll(ep3Dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ep3Dir, "ep-qc-3.FIN.mcap"), []byte("fin-data-ep-qc-3"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ep3Dir, "meta.json"), []byte(`{"episode-uuid":"ep-qc-3","task-id":"PRT-001","environment-id":"env-1","operator-id":"op-1"}`), 0o600); err != nil {
		t.Fatal(err)
	}

	mgr, err := NewManager(ManagerOptions{
		StateDir:            t.TempDir(),
		CloudHTTPClient:     cloudSrv.Client(),
		OSSHTTPClient:       ossSrv.Client(),
		OverrideOSSEndpoint: ossSrv.URL,
		UseOSSPathStyle:     true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	// 配置高并发 4 包，验证批量质检模式必须强制收敛为严格 1 条串行上传
	if _, err := mgr.UpdateSettings(UploadSettings{
		APIURL:        cloudSrv.URL,
		ClientVersion: "1.2.19",
		Concurrency:   4,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.Login(context.Background(), LoginRequest{Username: "inspector-qc", Password: "password123"}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.OpenRoot(context.Background(), dataRoot); err != nil {
		t.Fatal(err)
	}

	// 进入批量质检模式：已有 2 条 pass 自动入队，但同一时间只能传 ep-qc-1
	snapOn := mgr.SetBatchQCMode(true)
	if !snapOn.BatchQCActive {
		t.Fatalf("开启批量质检模式后 BatchQCActive 应为 true")
	}

	select {
	case <-ep1Started:
	case <-time.After(6 * time.Second):
		t.Fatalf("进入批量质检后 ep-qc-1 未自动开始上传")
	}
	time.Sleep(180 * time.Millisecond)

	// 验证 ep-qc-2 处于排队中而未并发启动
	mgr.mu.Lock()
	activeN := len(mgr.active) + len(mgr.finalizing)
	_, ep2Queued := mgr.queue["PRT-001/ep-qc-2"]
	mgr.mu.Unlock()
	if activeN != 1 || !ep2Queued {
		t.Fatalf("批量质检期间应严格 1 条串行上传且 ep-qc-2 排队等待: active+fin=%d ep2Queued=%v", activeN, ep2Queued)
	}
	if gotMax := maxInFlight.Load(); gotMax != 1 {
		t.Fatalf("批量质检期间最大并发 OSS 上传数应为 1，实际 %d", gotMax)
	}

	// 手动将 ep-qc-3 设为合格（模拟批量质检点合格）后，测试 Z 键撤销（cancelUpload=true）可安全撤出排队状态
	ep3File := filepath.Join(ep3Dir, "ep-qc-3.FIN.mcap")
	ep3Stat, err := os.Stat(ep3File)
	if err != nil {
		t.Fatal(err)
	}
	mgr.library.mu.Lock()
	mgr.library.timingCache[ep3File] = timingCacheEntry{
		identity: fileIdentityString(ep3Stat),
		timing: RecordingTiming{
			StartTimeNs:     "1700000000000000000",
			EndTimeNs:       "1700000012000000000",
			StartTimeUnix:   "1700000000",
			EndTimeUnix:     "1700000012",
			DurationSeconds: 12,
			Source:          "mcap",
		},
	}
	mgr.library.mu.Unlock()
	mgr.library.mutateEpisode("PRT-001/ep-qc-3", func(cur *EpisodeRow) bool {
		cur.DurationSeconds = 12
		return true
	})
	revRes, err := mgr.ManualReview(context.Background(), ManualReviewRequest{
		ID:          "PRT-001/ep-qc-3",
		Status:      "pass",
		TaskOutcome: TaskOutcomeSuccess,
		AutoUpload:  true,
	})
	if err != nil {
		t.Fatalf("批量质检提交 ep-qc-3 合格失败: %v", err)
	}
	if !revRes.AutoQueued {
		t.Fatalf("批量质检标为合格后应自动加入上传队列（warning=%q）", revRes.Warning)
	}
	if !mgr.isReserved("PRT-001/ep-qc-3") {
		t.Fatalf("ep-qc-3 应已进入上传队列")
	}

	undoRes, err := mgr.UndoManualReviewWithOptions(context.Background(), "PRT-001/ep-qc-3", true)
	if err != nil {
		t.Fatalf("批量质检 Z 键撤销刚自动入队的条目失败: %v", err)
	}
	if undoRes.Episode.Status != "pending" || mgr.isReserved("PRT-001/ep-qc-3") {
		t.Fatalf("撤销后 ep-qc-3 应恢复 pending 且移出上传队列: status=%s reserved=%v", undoRes.Episode.Status, mgr.isReserved("PRT-001/ep-qc-3"))
	}

	// 放行 ep-qc-1，验证 ep-qc-1 完成后再依次自动完成 ep-qc-2，全程最大并发始终为 1
	unblockEp1()
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		completedMu.Lock()
		done1 := completedIDs["up-ep-qc-1"]
		done2 := completedIDs["up-ep-qc-2"]
		completedMu.Unlock()
		if done1 && done2 && mgr.ActiveCount() == 0 {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	completedMu.Lock()
	done1 := completedIDs["up-ep-qc-1"]
	done2 := completedIDs["up-ep-qc-2"]
	done3 := completedIDs["up-ep-qc-3"]
	completedMu.Unlock()
	if !done1 || !done2 || done3 {
		t.Fatalf("期望 ep-qc-1/2 串行完成且已撤销的 ep-qc-3 未上传: done1=%v done2=%v done3=%v", done1, done2, done3)
	}
	if gotMax := maxInFlight.Load(); gotMax != 1 {
		t.Fatalf("批量质检全程最大并发应保持为 1，实际 %d", gotMax)
	}

	// 关闭批量质检模式，验证 BatchQCActive 复原
	snapOff := mgr.SetBatchQCMode(false)
	if snapOff.BatchQCActive {
		t.Fatalf("退出批量质检模式后 BatchQCActive 应为 false")
	}
}

func TestManualReviewFailDoesNotCreateSyntheticCancelledUploadTask(t *testing.T) {
	rootDir := t.TempDir()
	epDir := filepath.Join(rootDir, "PRT-001", "ep-fail-recheck")
	if err := os.MkdirAll(epDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(epDir, "ep-fail-recheck.FIN.mcap"), []byte("dummy-mcap"), 0o644); err != nil {
		t.Fatal(err)
	}

	mgr, err := NewManager(ManagerOptions{
		StateDir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	if _, err := mgr.OpenRoot(context.Background(), rootDir); err != nil {
		t.Fatal(err)
	}
	const epID = "PRT-001/ep-fail-recheck"

	// 1. 从未上传过的条目首次标为不合格，不应凭空生成 cancelled 上传任务记录
	res1, err := mgr.ManualReview(context.Background(), ManualReviewRequest{
		ID:          epID,
		Status:      "fail",
		TaskOutcome: TaskOutcomeFailure,
	})
	if err != nil {
		t.Fatalf("首次标记不合格失败: %v", err)
	}
	if res1.Episode.Status != "fail" {
		t.Fatalf("期望状态为 fail，实际 %s", res1.Episode.Status)
	}
	if st, ok := mgr.cloud.GetUploadState(epID); ok {
		t.Fatalf("从未上传过的不合格条目不应生成上传任务状态，实际得到: %+v", st)
	}

	// 2. 点击重新质检恢复待检，再次标为不合格，仍不应生成 cancelled 上传任务记录
	undoRes, err := mgr.UndoManualReview(context.Background(), epID)
	if err != nil {
		t.Fatalf("重新质检恢复待检失败: %v", err)
	}
	if undoRes.Episode.Status != "pending" {
		t.Fatalf("期望恢复为 pending，实际 %s", undoRes.Episode.Status)
	}
	res2, err := mgr.ManualReview(context.Background(), ManualReviewRequest{
		ID:          epID,
		Status:      "fail",
		TaskOutcome: TaskOutcomeFailure,
	})
	if err != nil {
		t.Fatalf("重新质检后再次标记不合格失败: %v", err)
	}
	if res2.Episode.Status != "fail" {
		t.Fatalf("期望状态为 fail，实际 %s", res2.Episode.Status)
	}
	if st, ok := mgr.cloud.GetUploadState(epID); ok {
		t.Fatalf("重新质检后再次标不合格不应生成上传任务状态，实际得到: %+v", st)
	}

	// 3. 若此前确实存在失败的上传任务记录，重新质检或改判不合格时应直接清理该任务记录并通过 patch 通知移除
	mgr.cloud.UpdateUploadState(epID, func(st *UploadTaskState) {
		st.Status = "error"
		st.Error = "network timeout"
		st.RetryCount = 2
		st.RetryAtUnixMs = time.Now().Add(time.Minute).UnixMilli()
		st.ManualRetryOnly = true
	}, true)
	undoRes2, err := mgr.UndoManualReview(context.Background(), epID)
	if err != nil {
		t.Fatalf("二次恢复待检失败: %v", err)
	}
	if st, ok := mgr.cloud.GetUploadState(epID); ok {
		t.Fatalf("重新质检恢复待检后应清理旧的上传任务记录，实际仍存在: %+v", st)
	}
	if undoRes2.Patch == nil || len(undoRes2.Patch.RemovedTaskIDs) != 1 || undoRes2.Patch.RemovedTaskIDs[0] != epID {
		t.Fatalf("重新质检清理任务记录后应返回 removedTaskIds=[%s]，实际: %+v", epID, undoRes2.Patch)
	}

	mgr.cloud.UpdateUploadState(epID, func(st *UploadTaskState) {
		st.Status = "error"
		st.Error = "network timeout"
	}, true)
	res3, err := mgr.ManualReview(context.Background(), ManualReviewRequest{
		ID:          epID,
		Status:      "fail",
		TaskOutcome: TaskOutcomeFailure,
	})
	if err != nil {
		t.Fatalf("带旧错误记录再次标记不合格失败: %v", err)
	}
	if st, ok := mgr.cloud.GetUploadState(epID); ok {
		t.Fatalf("改判不合格后应直接删除旧上传任务记录而非保留 cancelled，实际: %+v", st)
	}
	if res3.Patch == nil || len(res3.Patch.RemovedTaskIDs) != 1 || res3.Patch.RemovedTaskIDs[0] != epID {
		t.Fatalf("改判不合格清理任务记录后应返回 removedTaskIds=[%s]，实际: %+v", epID, res3.Patch)
	}

	// 4. CancelID：仅排队尚未开始上传（transferredBytes=0）时直接删除任务记录回到等待上传；已产生传输字节时才保留 cancelled
	mgr.cloud.UpdateUploadState(epID, func(st *UploadTaskState) {
		st.Status = "queued"
		st.TransferredBytes = 0
	}, true)
	mgr.CancelID(epID)
	if st, ok := mgr.cloud.GetUploadState(epID); ok {
		t.Fatalf("尚未开始上传的排队任务取消后应直接删除任务记录，实际得到: %+v", st)
	}

	mgr.cloud.UpdateUploadState(epID, func(st *UploadTaskState) {
		st.Status = "uploading"
		st.TransferredBytes = 1024 * 1024
	}, true)
	mgr.CancelID(epID)
	if st, ok := mgr.cloud.GetUploadState(epID); !ok || st.Status != "cancelled" {
		t.Fatalf("已开始传输的任务取消后应保留 cancelled 状态，实际: ok=%v st=%+v", ok, st)
	}
}

func TestManualReviewTriggersOnManualReviewedCallback(t *testing.T) {
	baseDir := t.TempDir()
	rootDir := filepath.Join(baseDir, "data_original")
	epDir := filepath.Join(rootDir, "PRT-001_site_001_op05", "20261224_120000_000_ep_cb")
	if err := os.MkdirAll(epDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(epDir, "20261224_120000_000_ep_cb.FIN.mcap"), []byte("dummy-mcap"), 0o644); err != nil {
		t.Fatal(err)
	}

	var events []ManualReviewedInfo
	mgr, err := NewManager(ManagerOptions{
		StateDir: t.TempDir(),
		OnManualReviewed: func(info ManualReviewedInfo) {
			events = append(events, info)
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	if _, err := mgr.OpenRoot(context.Background(), rootDir); err != nil {
		t.Fatal(err)
	}
	const epID = "PRT-001_site_001_op05/20261224_120000_000_ep_cb"

	// 1. 标记不合格（1.2.24 起 fail 亦需填写 taskOutcome，缺省应报错）
	if _, err := mgr.ManualReview(context.Background(), ManualReviewRequest{
		ID:     epID,
		Status: "fail",
	}); err == nil || !strings.Contains(err.Error(), "请先选择任务结果") {
		t.Fatalf("期望 fail 缺省 taskOutcome 报错，实际: %v", err)
	}
	if _, err := mgr.ManualReview(context.Background(), ManualReviewRequest{
		ID:          epID,
		Status:      "fail",
		TaskOutcome: TaskOutcomeFailure,
	}); err != nil {
		t.Fatalf("标记不合格失败: %v", err)
	}
	// 2. 撤销为待质检
	if _, err := mgr.UndoManualReview(context.Background(), epID); err != nil {
		t.Fatalf("撤销质检失败: %v", err)
	}
	// 3. 标记合格
	if _, err := mgr.ManualReview(context.Background(), ManualReviewRequest{
		ID:          epID,
		Status:      "pass",
		TaskOutcome: "Success",
	}); err != nil {
		t.Fatalf("标记合格失败: %v", err)
	}

	if len(events) != 3 {
		t.Fatalf("期望触发 3 次 OnManualReviewed，实际 %d: %+v", len(events), events)
	}
	if events[0].QCStatus != "fail" || !strings.Contains(filepath.ToSlash(events[0].Directory), "/fail_data/") {
		t.Fatalf("第 1 次回调应为 fail 且位于 fail_data，实际: %+v", events[0])
	}
	if events[1].QCStatus != "pending" || !strings.Contains(filepath.ToSlash(events[1].Directory), "/data_original/") {
		t.Fatalf("第 2 次回调应为 pending 且移回 data_original，实际: %+v", events[1])
	}
	if events[2].QCStatus != "pass" || !strings.Contains(filepath.ToSlash(events[2].Directory), "/data_original/") {
		t.Fatalf("第 3 次回调应为 pass 且位于 data_original，实际: %+v", events[2])
	}
}

func TestUploadLifecycleSyncsLibraryAndReviewToStatsDB(t *testing.T) {
	store, err := statsdb.Open(filepath.Join(t.TempDir(), "lifecycle_sync.db"))
	if err != nil {
		t.Fatalf("statsdb.Open 失败: %v", err)
	}
	defer store.Close()

	baseDir := t.TempDir()
	rootDir := filepath.Join(baseDir, "data_original")
	epDir := filepath.Join(rootDir, "PRT-801_site_002_op12", "20261224_170000_000_ep_sync")
	if err := os.MkdirAll(epDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(epDir, "20261224_170000_000_ep_sync.FIN.mcap"), []byte("dummy-mcap"), 0o644); err != nil {
		t.Fatal(err)
	}

	mgr, err := NewManager(ManagerOptions{
		Store:              store,
		StateDir:           t.TempDir(),
		SyncLibraryToStats: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	// 1. 挂载目录后应自动批量入库到本地 SQLite episodes 表
	if _, err := mgr.OpenRoot(context.Background(), rootDir); err != nil {
		t.Fatalf("OpenRoot 失败: %v", err)
	}
	const uuid = "20261224_170000_000_ep_sync"
	const epID = "PRT-801_site_002_op12/" + uuid
	d, err := store.GetEpisodeDetail(uuid)
	if err != nil {
		t.Fatalf("挂载目录后未同步到 SQLite episodes: %v", err)
	}
	if d.OperatorCode != "op12" || d.QCStatus != "pending" {
		t.Fatalf("挂载目录入库字段异常: %+v", d)
	}

	// 2. 手动质检不合格与改判合格应实时更新 SQLite
	if _, err := mgr.ManualReview(context.Background(), ManualReviewRequest{ID: epID, Status: "fail", TaskOutcome: TaskOutcomeFailure}); err != nil {
		t.Fatalf("标记不合格失败: %v", err)
	}
	d, _ = store.GetEpisodeDetail(uuid)
	if d.QCStatus != "fail" || d.SourceBucket != "fail_data" {
		t.Fatalf("标记不合格后 SQLite 未同步: %+v", d)
	}
	if _, err := mgr.ManualReview(context.Background(), ManualReviewRequest{ID: epID, Status: "pass", TaskOutcome: TaskOutcomeSuccess}); err != nil {
		t.Fatalf("改判合格失败: %v", err)
	}
	d, _ = store.GetEpisodeDetail(uuid)
	if d.QCStatus != "pass" || d.SourceBucket != "data_original" {
		t.Fatalf("改判合格后 SQLite 未同步: %+v", d)
	}

	// 3. 任务状态跃迁（error -> uploading）应记录并自动清空 upload 失败原因
	mgr.cloud.UpdateUploadState(epID, func(st *UploadTaskState) {
		st.UUID = uuid
		st.Status = "error"
		st.Error = "OSS timeout"
	}, true)
	d, _ = store.GetEpisodeDetail(uuid)
	if d.LiveStatus != "error" || d.FailureStage != "upload" || d.FailureReason != "OSS timeout" {
		t.Fatalf("上传报错未同步到 SQLite: %+v", d)
	}
	mgr.cloud.UpdateUploadState(epID, func(st *UploadTaskState) {
		st.UUID = uuid
		st.Status = "uploading"
		st.Progress = 0.5
		st.Error = ""
	}, true)
	d, _ = store.GetEpisodeDetail(uuid)
	if d.LiveStatus != "uploading" || d.FailureStage != "" || d.FailureReason != "" {
		t.Fatalf("重新上传后未清空 upload 失败原因: %+v", d)
	}
}

func TestCaptureLiveTransferReportSpeedResetAndMeterSampling(t *testing.T) {
	mgr, err := NewManager(ManagerOptions{
		StateDir: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("NewManager 失败: %v", err)
	}
	defer mgr.Close()
	// 测试向 active/finalizing 注入了桩句柄，需在 mgr.Close() 前清理，避免 stopActiveTasks 无限等待桩句柄退出
	defer func() {
		mgr.mu.Lock()
		clear(mgr.active)
		clear(mgr.finalizing)
		clear(mgr.netWaitNotices)
		mgr.mu.Unlock()
	}()

	// 向全局 meter 注入最近 1 秒 20 MB/s 的滑窗采样，模拟刚结束传输但 5 秒窗口内仍有残留速率
	now := nowFloatSec()
	mgr.meter.mu.Lock()
	mgr.meter.total = 20 * 1024 * 1024
	mgr.meter.q = []meterPoint{
		{t: now - 1.0, total: 0},
		{t: now, total: 20 * 1024 * 1024},
	}
	mgr.meter.mu.Unlock()

	// 1. 无活跃任务时，TotalSpeedBPS 必须立即归零，不得上报滑窗残留速率
	rep := mgr.CaptureLiveTransferReport()
	if rep.ActiveUploads != 0 || rep.TotalSpeedBPS != 0 {
		t.Fatalf("无活跃上传时 TotalSpeedBPS 应归零，实际: %+v", rep)
	}

	const taskID = "PRT-900/ep-speed-1"
	mgr.cloud.UpdateUploadState(taskID, func(st *UploadTaskState) {
		st.UUID = "ep-speed-1"
		st.Status = "uploading"
		st.Progress = 0.4
		st.SpeedBytesPerSecond = 99 * 1024 * 1024 // 故意写入静止的高速旧值，验证不会直接沿用
	}, false)

	newClosedHandle := func() *activeTaskHandle {
		done := make(chan struct{})
		close(done)
		return &activeTaskHandle{
			cancel: func() {},
			done:   done,
		}
	}

	// 2. 仅在 finalizing（收尾校验）时，总速率与单包速率均应为 0
	mgr.mu.Lock()
	mgr.finalizing[taskID] = newClosedHandle()
	mgr.mu.Unlock()
	rep = mgr.CaptureLiveTransferReport()
	if rep.ActiveUploads != 1 || rep.TotalSpeedBPS != 0 || len(rep.Items) != 1 || rep.Items[0].SpeedBytesPerSecond != 0 {
		t.Fatalf("仅收尾校验阶段时速度应归零，实际: %+v", rep)
	}

	// 3. 活跃 uploading 但单包 Meter 停滞超 5 秒时，单包速度应自动归零而非沿用 99 MB/s 旧值
	stalePkgMeter := NewMeter()
	stalePkgMeter.mu.Lock()
	stalePkgMeter.total = 10 * 1024 * 1024
	stalePkgMeter.q = []meterPoint{
		{t: now - 8.0, total: 0},
		{t: now - 6.0, total: 10 * 1024 * 1024},
	}
	stalePkgMeter.mu.Unlock()

	activeH := newClosedHandle()
	activeH.meter.Store(stalePkgMeter)
	mgr.mu.Lock()
	delete(mgr.finalizing, taskID)
	mgr.active[taskID] = activeH
	mgr.mu.Unlock()

	rep = mgr.CaptureLiveTransferReport()
	if rep.TotalSpeedBPS <= 0 {
		t.Fatalf("有活跃上传且全局 meter 有效时 TotalSpeedBPS 应 > 0，实际 %v", rep.TotalSpeedBPS)
	}
	if len(rep.Items) != 1 || rep.Items[0].SpeedBytesPerSecond != 0 {
		t.Fatalf("单包 Meter 停滞超 5 秒时单包速度应自动归零，实际: %+v", rep.Items)
	}

	// 4. 单包 Meter 有实时流量时，单包速度应返回实时采样值
	livePkgMeter := NewMeter()
	livePkgMeter.mu.Lock()
	livePkgMeter.total = 10 * 1024 * 1024
	livePkgMeter.q = []meterPoint{
		{t: now - 1.0, total: 0},
		{t: now, total: 10 * 1024 * 1024},
	}
	livePkgMeter.mu.Unlock()
	activeH.meter.Store(livePkgMeter)

	rep = mgr.CaptureLiveTransferReport()
	if len(rep.Items) != 1 || rep.Items[0].SpeedBytesPerSecond <= 5*1024*1024 {
		t.Fatalf("单包 Meter 活跃时应返回实时采样速率，实际: %+v", rep.Items)
	}

	// 5. 状态切换为 verifying 或处于暂停/断网等待态时，速度立即归零
	mgr.cloud.UpdateUploadState(taskID, func(st *UploadTaskState) {
		st.Status = "verifying"
	}, false)
	rep = mgr.CaptureLiveTransferReport()
	if len(rep.Items) != 1 || rep.Items[0].SpeedBytesPerSecond != 0 {
		t.Fatalf("verifying 阶段单包速度应归零，实际: %+v", rep.Items)
	}

	mgr.cloud.UpdateUploadState(taskID, func(st *UploadTaskState) {
		st.Status = "uploading"
	}, false)
	mgr.mu.Lock()
	mgr.paused = true
	mgr.mu.Unlock()
	rep = mgr.CaptureLiveTransferReport()
	if rep.TotalSpeedBPS != 0 || (len(rep.Items) > 0 && rep.Items[0].SpeedBytesPerSecond != 0) {
		t.Fatalf("暂停状态下总速率与单包速率均应归零，实际: %+v", rep)
	}

	mgr.mu.Lock()
	mgr.paused = false
	mgr.setNetWaitNoticeLocked(taskID, "等待网络恢复")
	mgr.mu.Unlock()
	rep = mgr.CaptureLiveTransferReport()
	if rep.TotalSpeedBPS != 0 || (len(rep.Items) > 0 && rep.Items[0].SpeedBytesPerSecond != 0) {
		t.Fatalf("断网等待状态下总速率与单包速率均应归零，实际: %+v", rep)
	}
}

func TestRetryFailedIncludesBackoffAndManualFixAndSkipsInFlight(t *testing.T) {
	cloudSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/policy":
			_ = json.NewEncoder(w).Encode(CloudPolicy{
				Locked:          false,
				RequiredVersion: ClientVersion,
				LatestVersion:   ClientVersion,
				LeaseSeconds:    30,
			})
		case "/api/login":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"token": "tok-retry-failed",
				"user":  CloudUser{ID: "u-rf", Username: "inspector-rf"},
			})
		case "/api/bootstrap":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"user":  CloudUser{ID: "u-rf", Username: "inspector-rf"},
				"tasks": []CloudTask{},
				"items": []CloudItem{},
			})
		default:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true}`))
		}
	}))
	defer cloudSrv.Close()

	dataRoot := filepath.Join(t.TempDir(), "data_original")
	makePassEpisode := func(uuid string) string {
		dir := filepath.Join(dataRoot, "T1", uuid)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		fin := filepath.Join(dir, uuid+"_FIN.mcap")
		if err := os.WriteFile(fin, []byte("mcap-"+uuid), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, ".qc_pass"), nil, 0o644); err != nil {
			t.Fatal(err)
		}
		return "T1/" + uuid
	}

	idBackoff := makePassEpisode("ep-backoff")
	idManual := makePassEpisode("ep-manual")
	idInFlight := makePassEpisode("ep-inflight")

	mgr, err := NewManager(ManagerOptions{
		StateDir:        t.TempDir(),
		CloudHTTPClient: cloudSrv.Client(),
	})
	if err != nil {
		t.Fatalf("NewManager 失败: %v", err)
	}
	defer mgr.Close()

	if _, err := mgr.UpdateSettings(UploadSettings{
		APIURL:              cloudSrv.URL,
		ClientVersion:       ClientVersion,
		UseInternalEndpoint: false,
		Concurrency:         2,
		NetWaitMinutes:      5,
	}); err != nil {
		t.Fatalf("UpdateSettings 失败: %v", err)
	}
	if _, err := mgr.Login(context.Background(), LoginRequest{Username: "inspector-rf", Password: "pw"}); err != nil {
		t.Fatalf("Login 失败: %v", err)
	}
	if _, err := mgr.OpenRoot(context.Background(), dataRoot); err != nil {
		t.Fatalf("OpenRoot 失败: %v", err)
	}
	// 暂停调度，避免入队后后台 worker 抢跑改变 queued 状态
	mgr.PauseAll()

	for _, id := range []string{idBackoff, idManual, idInFlight} {
		mgr.cloud.SaveReviewCache(id, CloudReviewRecord{
			ID:     "rev-" + id,
			Status: "pass",
			UserID: "u-rf",
		})
	}

	// 1. ep-backoff：模拟临时错误进入 30s 自动退避，且停留在 m.queue 中
	rowBackoff, err := mgr.library.Locate(idBackoff)
	if err != nil {
		t.Fatalf("Locate backoff 失败: %v", err)
	}
	mgr.handleEpisodeFailure(rowBackoff, errors.New("temporary network error"))
	// 强制确保测试下即使 paused=true 也把状态设为退避中 error 且在 m.queue
	mgr.mu.Lock()
	mgr.enqueueBackLocked(rowBackoff)
	mgr.mu.Unlock()
	mgr.recordTaskErrorState(idBackoff, errors.New("temporary network error"))

	// 2. ep-manual：模拟云端无质检记录（ManualRetryOnly=true，不在 m.queue 中）
	mgr.recordTaskErrorState(idManual, wrapManualFixError(&CloudAPIError{
		Status:  http.StatusNotFound,
		Code:    "REVIEW_NOT_FOUND",
		Message: "云端没有这条数据的质检记录",
	}))

	// 3. ep-inflight：模拟正在上传的活跃任务（即使状态刚设为 error 也不应被 RetryFailed 抢占）
	mgr.recordTaskErrorState(idInFlight, errors.New("transient"))
	doneCh := make(chan struct{})
	close(doneCh)
	mgr.mu.Lock()
	mgr.active[idInFlight] = &activeTaskHandle{cancel: func() {}, done: doneCh}
	mgr.mu.Unlock()
	defer func() {
		mgr.mu.Lock()
		delete(mgr.active, idInFlight)
		mgr.mu.Unlock()
	}()

	res, err := mgr.RetryFailed(nil)
	if err != nil {
		t.Fatalf("RetryFailed 失败: %v", err)
	}
	if res.Queued != 2 || len(res.Errors) != 0 {
		t.Fatalf("RetryFailed 应重新入队退避中与手动修正两类共 2 条失败项，实际: %+v", res)
	}

	for _, id := range []string{idBackoff, idManual} {
		st, ok := mgr.cloud.GetUploadState(id)
		if !ok || st.Status != "queued" || st.RetryAtUnixMs != 0 || st.RetryCount != 0 || st.ManualRetryOnly || st.Error != "" {
			t.Fatalf("批量重试后 %s 应回到干净 queued 状态，实际: %+v", id, st)
		}
	}
	if stInFlight, _ := mgr.cloud.GetUploadState(idInFlight); stInFlight.Status != "error" {
		t.Fatalf("在途任务 %s 不应被 RetryFailed 修改状态，实际: %+v", idInFlight, stInFlight)
	}
}

func TestRecoverCloudRecordErrorClassification(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"404 review not found", &CloudAPIError{Status: http.StatusNotFound, Code: "REVIEW_NOT_FOUND", Message: "云端没有这条数据的质检记录"}, true},
		{"400 bad request", &CloudAPIError{Status: http.StatusBadRequest, Code: "PASS_REQUIRED", Message: "需要质检合格"}, true},
		{"403 forbidden", &CloudAPIError{Status: http.StatusForbidden, Message: "无权恢复"}, true},
		{"409 conflict", &CloudAPIError{Status: http.StatusConflict, Message: "状态冲突"}, true},
		{"422 unprocessable", &CloudAPIError{Status: http.StatusUnprocessableEntity, Message: "元数据校验失败"}, true},
		{"401 unauthorized", &CloudAPIError{Status: http.StatusUnauthorized, Message: "登录已过期"}, false},
		{"408 timeout", &CloudAPIError{Status: http.StatusRequestTimeout, Message: "请求超时"}, false},
		{"426 outdated", &CloudAPIError{Status: http.StatusUpgradeRequired, Code: "CLIENT_OUTDATED", Message: "版本过旧"}, false},
		{"429 rate limited", &CloudAPIError{Status: http.StatusTooManyRequests, Message: "请求频繁"}, false},
		{"503 server error", &CloudAPIError{Status: http.StatusServiceUnavailable, Message: "服务暂不可用"}, false},
		{"plain network error", errors.New("connection reset by peer"), false},
	}
	for _, tc := range cases {
		if got := isRecoverRecordManualFixError(tc.err); got != tc.want {
			t.Fatalf("isRecoverRecordManualFixError(%s) = %v, want %v", tc.name, got, tc.want)
		}
	}

	orig := &CloudAPIError{Status: http.StatusNotFound, Code: "REVIEW_NOT_FOUND", Message: "云端没有这条数据的质检记录"}
	wrapped := wrapManualFixError(orig)
	if !isManualFixError(wrapped) {
		t.Fatalf("wrapManualFixError 包装后应满足 isManualFixError=true")
	}
	var target *CloudAPIError
	if !errors.As(wrapped, &target) || target.Code != "REVIEW_NOT_FOUND" {
		t.Fatalf("wrapManualFixError 必须保留 Unwrap 链以匹配 CloudAPIError，实际: %+v", target)
	}
	cc, err := NewCloudClient(CloudClientOptions{StateDir: t.TempDir(), APIURL: "http://127.0.0.1:1", AppVersion: ClientVersion})
	if err != nil {
		t.Fatal(err)
	}
	mgr := &Manager{cloud: cc}
	manualOnly, delay := mgr.recordTaskErrorState("T1/ep-norev", wrapped)
	if !manualOnly || delay != 0 {
		t.Fatalf("云端无质检记录错误应停止自动退避重试，实际: manualOnly=%v delay=%v", manualOnly, delay)
	}
}

func TestUploadCompletePGSyncPatchRaceAndNotifyPGSynced(t *testing.T) {
	store, err := statsdb.Open(filepath.Join(t.TempDir(), "pg_badge_race.db"))
	if err != nil {
		t.Fatalf("statsdb.Open 失败: %v", err)
	}
	defer store.Close()

	dataRoot := filepath.Join(t.TempDir(), "data_original")
	const epUUID = "20261228_120000_000_ep_race"
	epDir := filepath.Join(dataRoot, "PRT-101", epUUID)
	if err := os.MkdirAll(epDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(epDir, epUUID+"_FIN.mcap"), []byte("mcap-race-data"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(epDir, ".qc_pass"), nil, 0o644); err != nil {
		t.Fatal(err)
	}

	// 先在 SQLite 中预置一条已同步至 PG（pg_synced=1）的未上传 pass 记录
	if err := store.SyncUploadLibraryBatch([]statsdb.UploadLibrarySyncItem{
		{
			EpisodeID:      epUUID,
			RelativePath:   "data_original/PRT-101/" + epUUID,
			SourceBucket:   "data_original",
			TaskDir:        "PRT-101",
			PrimaryFinFile: epUUID + "_FIN.mcap",
			QCStatus:       "pass",
			Uploaded:       false,
		},
	}); err != nil {
		t.Fatalf("SyncUploadLibraryBatch 失败: %v", err)
	}
	initBundles, err := store.LoadUnsyncedEpisodes(0, 10)
	if err != nil || len(initBundles) != 1 {
		t.Fatalf("LoadUnsyncedEpisodes 失败: err=%v len=%d", err, len(initBundles))
	}
	if err := store.MarkEpisodesPGSynced([]statsdb.EpisodeSyncAck{{EpisodeID: epUUID, SyncSeq: initBundles[0].SyncSeq}}); err != nil {
		t.Fatalf("MarkEpisodesPGSynced(init) 失败: %v", err)
	}

	mgr, err := NewManager(ManagerOptions{
		StateDir: t.TempDir(),
		Store:    store,
		OnUploaded: func(episodeID string, receipt UploadReceipt) {
			_ = store.MarkEpisodeUploaded(statsdb.UploadReceiptUpdate{
				EpisodeID:         episodeID,
				UploadStatus:      receipt.Status,
				UploadID:          receipt.UploadID,
				UploadPrefix:      receipt.Prefix,
				UploadCompletedAt: receipt.CompletedAt,
			})
		},
	})
	if err != nil {
		t.Fatalf("NewManager 失败: %v", err)
	}
	defer mgr.Close()

	if _, err := mgr.OpenRoot(context.Background(), dataRoot); err != nil {
		t.Fatalf("OpenRoot 失败: %v", err)
	}
	rowID := "PRT-101/" + epUUID
	row, err := mgr.library.Locate(rowID)
	if err != nil {
		t.Fatalf("Locate 失败: %v", err)
	}
	// 清空前期扫描残留脏 ID
	_, _ = mgr.sse.drainDirtyIDs()

	// 1. 触发本地回执落盘与 OnUploaded（将 SQLite pg_synced 重置为 0）
	if _, err := mgr.completeLocalReceiptWithLog(row, "up-race-1", "sup/PRT-101/"+epUUID, "2026-12-28T12:05:00Z", ""); err != nil {
		t.Fatalf("completeLocalReceiptWithLog 失败: %v", err)
	}
	dirtyEps, _ := mgr.sse.drainDirtyIDs()
	foundDirty := false
	for _, id := range dirtyEps {
		if id == rowID {
			foundDirty = true
			break
		}
	}
	if !foundDirty {
		t.Fatalf("completeLocalReceiptWithLog 在 OnUploaded 后应标记脏 episode 以便推送最新 pgSynced=false，实际 dirty=%v", dirtyEps)
	}
	patch1, _ := mgr.capturePatchForSSE([]string{rowID}, nil)
	if len(patch1.Episodes) != 1 || !patch1.Episodes[0].Uploaded || patch1.Episodes[0].PGSynced {
		t.Fatalf("上传完成落库但尚未同步 PG 时，patch 必须为 Uploaded=true 且 PGSynced=false，实际: %+v", patch1.Episodes)
	}

	// 2. 模拟云端 PG 同步回写 pg_synced=1 并触发 NotifyPGSynced
	afterBundles, err := store.LoadUnsyncedEpisodes(initBundles[0].SyncSeq, 10)
	if err != nil || len(afterBundles) != 1 {
		t.Fatalf("上传完成后应产生新的未同步记录: err=%v len=%d", err, len(afterBundles))
	}
	if err := store.MarkEpisodesPGSynced([]statsdb.EpisodeSyncAck{{EpisodeID: epUUID, SyncSeq: afterBundles[0].SyncSeq}}); err != nil {
		t.Fatalf("MarkEpisodesPGSynced(after) 失败: %v", err)
	}
	mgr.NotifyPGSynced([]string{epUUID})
	dirtyAfterSync, _ := mgr.sse.drainDirtyIDs()
	if len(dirtyAfterSync) != 1 || dirtyAfterSync[0] != rowID {
		t.Fatalf("NotifyPGSynced 应将两级 ID %s 标为脏条目，实际: %v", rowID, dirtyAfterSync)
	}
	patch2, _ := mgr.capturePatchForSSE([]string{rowID}, nil)
	if len(patch2.Episodes) != 1 || !patch2.Episodes[0].PGSynced || patch2.Episodes[0].PGSyncedAt == "" {
		t.Fatalf("PG 同步回写后 patch 应返回 PGSynced=true 且含时间戳，实际: %+v", patch2.Episodes)
	}
}
