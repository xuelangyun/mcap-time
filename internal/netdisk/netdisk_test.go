package netdisk

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"mcap-time/internal/statsdb"
)

func openTestStore(t *testing.T) *statsdb.Store {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "test.db")
	st, err := statsdb.Open(dbPath)
	if err != nil {
		t.Fatalf("打开测试 SQLite 失败: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func TestNetdiskStorePersistenceAndSecretEncryption(t *testing.T) {
	st := openTestStore(t)

	cfg := st.GetNetdiskConfig()
	if cfg.DaemonPort != statsdb.DefaultNetdiskDaemonPort() {
		t.Fatalf("默认端口不匹配: got %d", cfg.DaemonPort)
	}
	if cfg.UploadRouteMode != "auto" {
		t.Fatalf("默认路由模式应为 auto, got %q", cfg.UploadRouteMode)
	}
	if len(cfg.Bookmarks) == 0 {
		t.Fatalf("应自动初始化默认 /backup 书签")
	}

	saved, err := st.SaveNetdiskAccount(statsdb.NetdiskAccount{
		Name:       "测试网盘",
		Endpoint:   "https://disk.simiyun.cn/v8",
		AuthMode:   "pwd",
		Username:   "tester",
		Password:   "super-secret-123",
		TenantCode: "T001",
		IsActive:   true,
	})
	if err != nil {
		t.Fatalf("保存网盘账号失败: %v", err)
	}
	if saved.Password != "" || !saved.HasPassword {
		t.Fatalf("返回结果应脱敏且标记 HasPassword=true")
	}

	// 留空密码更新账号不应覆盖原密文
	updated, err := st.SaveNetdiskAccount(statsdb.NetdiskAccount{
		ID:         saved.ID,
		Name:       "测试网盘-改名",
		Endpoint:   "https://disk.simiyun.cn/v8",
		AuthMode:   "pwd",
		Username:   "tester",
		Password:   "",
		TenantCode: "T001",
		IsActive:   true,
	})
	if err != nil {
		t.Fatalf("留空密码更新账号失败: %v", err)
	}
	if !updated.HasPassword {
		t.Fatalf("留空密码更新后 HasPassword 应保持 true")
	}

	dec, err := st.GetNetdiskAccountWithSecrets(saved.ID)
	if err != nil {
		t.Fatalf("解密账号失败: %v", err)
	}
	if dec.Password != "super-secret-123" || dec.Name != "测试网盘-改名" {
		t.Fatalf("解密后的密码或名称不符合预期: name=%q pwd=%q", dec.Name, dec.Password)
	}

	// 验证安全退出续传点存取
	if err := st.SaveNetdiskResumeState(statsdb.NetdiskResumeState{
		ActiveFolders: []string{`E:\data_original`},
		ResumeUpload:  true,
		CleanExit:     true,
	}); err != nil {
		t.Fatalf("保存续传点失败: %v", err)
	}
	rs, err := st.LoadNetdiskResumeState()
	if err != nil || rs == nil || !rs.ResumeUpload || len(rs.ActiveFolders) != 1 {
		t.Fatalf("读取续传点异常: %+v err=%v", rs, err)
	}
	if err := st.ClearNetdiskResumeState(); err != nil {
		t.Fatalf("清理续传点失败: %v", err)
	}
	if rs2, _ := st.LoadNetdiskResumeState(); rs2 != nil {
		t.Fatalf("清理后续传点应为空")
	}
}

func TestFlexStringAndCloudPathNormalization(t *testing.T) {
	var task TransferTask
	raw := `{"TaskId":12,"Direction":1,"RemoteFileId":9988,"TaskState":"running","Progress":42.5}`
	if err := json.Unmarshal([]byte(raw), &task); err != nil {
		t.Fatalf("解析 FlexString 失败: %v", err)
	}
	if task.Direction != "1" || task.RemoteFileID != "9988" || task.TaskState != "running" {
		t.Fatalf("FlexString 解析值异常: %+v", task)
	}

	if got := CleanCloudPath("/全部文件/项目A/子目录/"); got != "/项目A/子目录" {
		t.Fatalf("CleanCloudPath 结果异常: got %q", got)
	}
	if got := FormatCloudRecordPath("org", "/星途旗航/叠衣服", 1024); got != "[部门空间] /星途旗航/叠衣服 (#1024)" {
		t.Fatalf("FormatCloudRecordPath 结果异常: got %q", got)
	}
}

func TestRouteProxyHotSwitchAndManagerBatchFlow(t *testing.T) {
	st := openTestStore(t)

	// 模拟本机 file-sync 守护进程 HTTP 接口
	var proxyCalled bool
	var createdFolder CreateFolderInput
	mockDaemon := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/ping":
			_, _ = w.Write([]byte(`{"Code":0,"Message":"OK","Data":"running"}`))
		case "/api/networkProxy":
			proxyCalled = true
			_, _ = w.Write([]byte(`{"Code":0,"Message":"OK"}`))
		case "/api/folder/create":
			_ = json.NewDecoder(r.Body).Decode(&createdFolder)
			_, _ = w.Write([]byte(`{"Code":0,"Message":"OK","Data":{"LocalRootPath":"D:\\demo","FolderStatus":"created"}}`))
		case "/api/folder/start":
			_, _ = w.Write([]byte(`{"Code":0,"Message":"OK","Data":{"LocalRootPath":"D:\\demo","FolderStatus":"scanning"}}`))
		case "/api/folder/list":
			_, _ = w.Write([]byte(`{"Code":0,"Message":"OK","Data":[]}`))
		case "/api/file/list":
			_, _ = w.Write([]byte(`{"Code":0,"Message":"OK","Data":{"TransferDetail":{},"TaskList":[]}}`))
		case "/api/edit-local/logout":
			_, _ = w.Write([]byte(`{"Code":0,"Message":"OK","Data":{"Ready":true,"Outstanding":[]}}`))
		case "/api/file-session/listRunningSessions":
			_, _ = w.Write([]byte(`{"Code":0,"Message":"OK","Data":[]}`))
		case "/api/logout", "/api/stop":
			_, _ = w.Write([]byte(`{"Code":0,"Message":"OK"}`))
		default:
			_, _ = w.Write([]byte(`{"Code":0,"Message":"OK"}`))
		}
	}))
	defer mockDaemon.Close()

	u, err := url.Parse(mockDaemon.URL)
	if err != nil {
		t.Fatal(err)
	}
	port, _ := strconv.Atoi(u.Port())
	_, err = st.UpdateNetdiskConfig(func(c *statsdb.NetdiskConfig) {
		c.DaemonHost = u.Hostname()
		c.DaemonPort = port
		c.AutoManage = false
		c.AutoLogin = false
	})
	if err != nil {
		t.Fatal(err)
	}

	mgr, err := NewManager(ManagerOptions{
		Store:     st,
		StateDir:  t.TempDir(),
		AutoStart: false,
	})
	if err != nil {
		t.Fatalf("NewManager 失败: %v", err)
	}
	defer mgr.Cancel()

	cfg, applied, _, err := mgr.SwitchUploadRoute(context.Background(), "hosts", statsdb.DefaultNetdiskHostMappings())
	if err != nil {
		t.Fatalf("切换内网 Hosts 路由失败: %v", err)
	}
	if cfg.UploadRouteMode != "hosts" || !applied || !proxyCalled {
		t.Fatalf("路由热切换未生效: mode=%s applied=%v proxyCalled=%v", cfg.UploadRouteMode, applied, proxyCalled)
	}

	results, okCnt := mgr.BatchCreateFolders(context.Background(), []BatchFolderItem{
		{
			SyncMode:         1,
			LocalRootPath:    `D:\demo`,
			RemoteRootPath:   "/backup/demo",
			RemoteRootPathID: -1,
			AutoBackup:       true,
			AutoCreatePath:   true,
			AutoStart:        true,
		},
	})
	if okCnt != 1 || len(results) != 1 || !results[0].OK {
		t.Fatalf("批量创建目录任务失败: ok=%d results=%+v", okCnt, results)
	}
	if createdFolder.SyncMode != 1 || createdFolder.RemoteRootPath != "/backup/demo" {
		t.Fatalf("发往守护进程的 CreateFolderInput 不匹配: %+v", createdFolder)
	}

	recs, total, err := st.ListNetdiskTaskRecords(statsdb.NetdiskTaskRecordFilter{Limit: 10})
	if err != nil || total != 1 || len(recs) != 1 || recs[0].TaskType != "sync_up" {
		t.Fatalf("历史任务记录落库异常: total=%d recs=%+v err=%v", total, recs, err)
	}
}

func TestAssignedHashDedupAndAutoUploadAfterOSS(t *testing.T) {
	st := openTestStore(t)

	// 构造真实临时任务目录与两条数据（ep1 与 ep2 内容完全相同模拟重复上传，ep3 为未传 OSS 条目）
	root := t.TempDir()
	taskDir := filepath.Join(root, "PRT-584_site_006_op11")
	ep1Dir := filepath.Join(taskDir, "20261230_100001_ep1")
	ep2Dir := filepath.Join(taskDir, "20261230_100002_ep2_renamed")
	ep3Dir := filepath.Join(taskDir, "20261230_100003_ep3_pending")
	for _, d := range []string{ep1Dir, ep2Dir, ep3Dir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	payload := []byte("mcap-identical-video-payload-for-hash-dedup")
	ep1File := filepath.Join(ep1Dir, "data.FIN.mcap")
	ep2File := filepath.Join(ep2Dir, "data_copy.FIN.mcap")
	if err := os.WriteFile(ep1File, payload, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(ep2File, payload, 0o644); err != nil {
		t.Fatal(err)
	}

	var createdFolders []CreateFolderInput
	mockDaemon := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/ping":
			_, _ = w.Write([]byte(`{"Code":0,"Message":"OK","Data":"running"}`))
		case "/api/folder/list":
			_, _ = w.Write([]byte(`{"Code":0,"Message":"OK","Data":[]}`))
		case "/api/folder/create":
			var in CreateFolderInput
			_ = json.NewDecoder(r.Body).Decode(&in)
			createdFolders = append(createdFolders, in)
			_, _ = w.Write([]byte(`{"Code":0,"Message":"OK","Data":{"LocalRootPath":"` + filepath.ToSlash(in.LocalRootPath) + `","FolderStatus":"created"}}`))
		case "/api/folder/start":
			_, _ = w.Write([]byte(`{"Code":0,"Message":"OK","Data":{"FolderStatus":"scanning"}}`))
		case "/api/file/list":
			_, _ = w.Write([]byte(`{"Code":0,"Message":"OK","Data":{"TransferDetail":{},"TaskList":[]}}`))
		default:
			_, _ = w.Write([]byte(`{"Code":0,"Message":"OK"}`))
		}
	}))
	defer mockDaemon.Close()

	u, _ := url.Parse(mockDaemon.URL)
	port, _ := strconv.Atoi(u.Port())
	_, err := st.UpdateNetdiskConfig(func(c *statsdb.NetdiskConfig) {
		c.DaemonHost = u.Hostname()
		c.DaemonPort = port
		c.AutoManage = false
		c.AutoLogin = false
		c.AutoUploadAfterOSS = true
		c.AutoUploadAllowFailures = false
		c.HashDedupEnabled = true
		c.AutoDestSpace = "all"
		c.AutoDestPath = "/archive"
		c.AutoDestFileID = -1
	})
	if err != nil {
		t.Fatal(err)
	}

	mgr, err := NewManager(ManagerOptions{
		Store:        st,
		StateDir:     t.TempDir(),
		AutoStart:    false,
		DisableProxy: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Cancel()

	// 1. 数据上传扫描后自动分配 ep1（并附带未传的 ep3 作为排除项）
	mgr.SyncAssignedEpisodes(AssignedSyncRequest{
		Uploaded: []AssignedEpisodeInput{
			{
				ID:          "PRT-584_site_006_op11/20261230_100001_ep1",
				EpisodeID:   "20261230_100001_ep1",
				TaskDir:     "PRT-584_site_006_op11",
				TaskDirPath: taskDir,
				Directory:   ep1Dir,
				FileName:    "data.FIN.mcap",
				FilePath:    ep1File,
				FileSize:    int64(len(payload)),
				Source:      "scan",
			},
		},
		UnuploadedByTask: []TaskExcludeGroup{
			{
				TaskDirPath:    taskDir,
				ExcludeSubdirs: []string{"20261230_100003_ep3_pending"},
			},
		},
		ReplaceAllExisting: true,
	})

	// 若开启不允许失败项，存在失败时应跳过自动上传
	skipRes := mgr.TriggerAfterOSSBatch(context.Background(), OSSBatchCompletedInput{
		CompletedEpisodes: 1,
		FailedEpisodes:    1,
	})
	if skipRes.Status != "skipped_failures" {
		t.Fatalf("存在失败项时应跳过自动接力，实际: %+v", skipRes)
	}

	// 无失败项时自动开始上传至设定路径，并自动排除未传的 ep3（要求零预哈希阻塞，直接交给 file-sync）
	startRes := mgr.TriggerAfterOSSBatch(context.Background(), OSSBatchCompletedInput{
		CompletedEpisodes: 1,
		FailedEpisodes:    0,
	})
	if startRes.Status != "started" || startRes.StartedDirs != 1 || len(createdFolders) != 1 {
		t.Fatalf("自动接力上传网盘失败: res=%+v folders=%+v", startRes, createdFolders)
	}
	if createdFolders[0].RemoteRootPath != "/archive/PRT-584_site_006_op11" {
		t.Fatalf("网盘目标路径拼接错误: got %q", createdFolders[0].RemoteRootPath)
	}
	if !slices.Contains(createdFolders[0].ExcludePaths, "20261230_100003_ep3_pending") {
		t.Fatalf("未排除待质检/未上传条目: excludes=%v", createdFolders[0].ExcludePaths)
	}

	// 2. 模拟守护进程同步 100% 完成，触发零 I/O 去重记录入库
	mgr.OnFoldersSnapshotUpdated([]FolderProgress{
		{
			FolderInfo: FolderInfo{
				SyncMode:       1,
				LocalRootPath:  taskDir,
				RemoteRootPath: "/archive/PRT-584_site_006_op11",
				FolderStatus:   "listening",
				Progress:       100,
				ExcludePaths:   []string{"20261230_100003_ep3_pending"},
			},
		},
	})
	if cnt := st.CountNetdiskFileHashes(); cnt != 1 {
		t.Fatalf("同步完成后应登记 1 条去重记录，实际 %d", cnt)
	}

	// 3. 模拟重启清空内存队列后重新扫描同一条目 ep1：零 I/O 命中本地去重库并跳过上传
	mgr.assignedMu.Lock()
	clear(mgr.assigned)
	mgr.assignedMu.Unlock()
	mgr.SyncAssignedEpisodes(AssignedSyncRequest{
		Uploaded: []AssignedEpisodeInput{
			{
				ID:          "PRT-584_site_006_op11/20261230_100001_ep1",
				EpisodeID:   "20261230_100001_ep1",
				TaskDir:     "PRT-584_site_006_op11",
				TaskDirPath: taskDir,
				Directory:   ep1Dir,
				FileName:    "data.FIN.mcap",
				FilePath:    ep1File,
				FileSize:    int64(len(payload)),
				Source:      "scan",
			},
		},
		ReplaceAllExisting: true,
	})
	sameRes := mgr.StartAutoUploadAssigned(context.Background(), 0, true)
	if sameRes.Status != "all_duplicate" || sameRes.DuplicateCount != 1 {
		t.Fatalf("重启后重扫已传条目应零 I/O 命中去重跳过上传，实际: %+v", sameRes)
	}

	// 4. 若 OSS 上传记录已有主文件 SHA-256，改名同内容副本 ep2 也可零 I/O 通过内容哈希识别为重复并跳过
	knownSHA := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	if err := st.UpsertNetdiskFileHash(statsdb.NetdiskFileHash{
		ContentSHA256: knownSHA,
		DestKey:       netdiskDestKey(st.GetNetdiskConfig()),
		EpisodeID:     "20261230_100001_ep1",
		TaskDir:       "PRT-584_site_006_op11",
		FileName:      "data.FIN.mcap",
		FileSize:      int64(len(payload)),
		Source:        "local_sync",
	}); err != nil {
		t.Fatalf("写入真实哈希记录失败: %v", err)
	}
	if err := st.UpsertUploadRecord(statsdb.UploadRecordEntry{
		SourceID:     "PRT-584_site_006_op11/20261230_100002_ep2_renamed",
		UploadID:     "up-ep2",
		EpisodeID:    "20261230_100002_ep2_renamed",
		TaskDir:      "PRT-584_site_006_op11",
		Status:       "completed",
		ManifestJSON: `[{"path":"data_copy.FIN.mcap","size":` + strconv.Itoa(len(payload)) + `,"sha256":"` + knownSHA + `"}]`,
	}); err != nil {
		t.Fatalf("写入测试 OSS upload_records 失败: %v", err)
	}
	mgr.SyncAssignedEpisodes(AssignedSyncRequest{
		Uploaded: []AssignedEpisodeInput{
			{
				ID:          "PRT-584_site_006_op11/20261230_100002_ep2_renamed",
				EpisodeID:   "20261230_100002_ep2_renamed",
				TaskDir:     "PRT-584_site_006_op11",
				TaskDirPath: taskDir,
				Directory:   ep2Dir,
				FileName:    "data_copy.FIN.mcap",
				FilePath:    ep2File,
				FileSize:    int64(len(payload)),
				Source:      "scan",
			},
		},
		ReplaceAllExisting: true,
	})
	dedupRes := mgr.StartAutoUploadAssigned(context.Background(), 0, true)
	if dedupRes.Status != "all_duplicate" || dedupRes.DuplicateCount != 1 {
		t.Fatalf("改名同内容文件复用 OSS SHA-256 后应零 I/O 命中去重跳过上传，实际: %+v", dedupRes)
	}
	if len(createdFolders) != 1 {
		t.Fatalf("命中去重后不应再次创建上传任务，实际调用次数 %d", len(createdFolders))
	}
}

func TestEnrichAssignedItemsWithFoldersAndFileCompleted(t *testing.T) {
	st := openTestStore(t)
	root := t.TempDir()
	taskDir := filepath.Join(root, "PRT-584_site_006_op11")
	ep1Dir := filepath.Join(taskDir, "20261230_100001_ep1")
	ep2Dir := filepath.Join(taskDir, "20261230_100002_ep2")

	items := []AssignedEpisodeItem{
		{
			ID:          "PRT-584_site_006_op11/20261230_100001_ep1",
			EpisodeID:   "20261230_100001_ep1",
			TaskDir:     "PRT-584_site_006_op11",
			TaskDirPath: taskDir,
			Directory:   ep1Dir,
			FileName:    "data_1.FIN.mcap",
			FileSize:    1024 * 1024,
			Status:      "uploading",
		},
		{
			ID:          "PRT-584_site_006_op11/20261230_100002_ep2",
			EpisodeID:   "20261230_100002_ep2",
			TaskDir:     "PRT-584_site_006_op11",
			TaskDirPath: taskDir,
			Directory:   ep2Dir,
			FileName:    "data_2.FIN.mcap",
			FileSize:    2048 * 1024,
			Status:      "uploading",
		},
	}

	folders := []FolderProgress{
		{
			FolderInfo: FolderInfo{
				SyncMode:      1,
				LocalRootPath: taskDir,
				FolderStatus:  "transferring",
			},
			ActiveFiles: []ActiveFileItem{
				{
					Filename:   `20261230_100001_ep1\data_1.FIN.mcap`,
					Speed:      12 * 1024 * 1024,
					SpeedType:  "upload",
					Progress:   64,
					TaskStatus: "running",
				},
			},
		},
	}

	enriched, sum := enrichAssignedItemsWithFolders(items, folders)
	if len(enriched) != 2 || sum.Uploading != 2 {
		t.Fatalf("汇总异常: len=%d sum=%+v", len(enriched), sum)
	}
	if enriched[0].TransferStage != "uploading" || enriched[0].Progress != 64 || enriched[0].SpeedBytesPerSecond != 12*1024*1024 || enriched[0].CurrentFile != "data_1.FIN.mcap" {
		t.Fatalf("ep1 实时进度/速度未正确映射: %+v", enriched[0])
	}
	if enriched[1].TransferStage != "queued" || enriched[1].SpeedBytesPerSecond != 0 {
		t.Fatalf("ep2 应处于排队上传状态: %+v", enriched[1])
	}

	// 验证单文件同步完成回调能实时把 ep1 跃迁为 uploaded 并登记去重记录
	mgr, err := NewManager(ManagerOptions{
		Store:        st,
		StateDir:     t.TempDir(),
		AutoStart:    false,
		DisableProxy: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Cancel()

	mgr.SyncAssignedEpisodes(AssignedSyncRequest{
		Uploaded: []AssignedEpisodeInput{
			{
				ID:          items[0].ID,
				EpisodeID:   items[0].EpisodeID,
				TaskDir:     items[0].TaskDir,
				TaskDirPath: items[0].TaskDirPath,
				Directory:   items[0].Directory,
				FileName:    items[0].FileName,
				FileSize:    items[0].FileSize,
			},
		},
		ReplaceAllExisting: true,
	})
	mgr.OnFileSyncCompleted(taskDir, `20261230_100001_ep1\data_1.FIN.mcap`)

	snapItems, snapSum := mgr.snapshotAssigned()
	if len(snapItems) != 1 || snapItems[0].Status != "uploaded" || snapItems[0].Progress != 100 || snapSum.Uploaded != 1 {
		t.Fatalf("单文件完成后状态应实时跃迁为 uploaded: items=%+v sum=%+v", snapItems, snapSum)
	}
	if cnt := st.CountNetdiskFileHashes(); cnt != 1 {
		t.Fatalf("单文件完成后应登记 1 条去重记录，实际 %d", cnt)
	}
}

// mockIntranetLeaseHub 模拟 PostgreSQL 分布式内网互斥租约表，用于并发与多机回落单测
type mockIntranetLeaseHub struct {
	pgOnline   bool
	holderID   string
	holderHost string
	holderIP   string
}

type mockLeaseClient struct {
	hub      *mockIntranetLeaseHub
	clientID string
	hostname string
	localIP  string
}

func (c *mockLeaseClient) TryAcquireIntranetLease(_ context.Context, _ time.Duration) IntranetLeaseResult {
	if !c.hub.pgOnline {
		return IntranetLeaseResult{PGOnline: false, Acquired: false, Error: "pg offline"}
	}
	if c.hub.holderID == "" || c.hub.holderID == c.clientID {
		c.hub.holderID = c.clientID
		c.hub.holderHost = c.hostname
		c.hub.holderIP = c.localIP
		return IntranetLeaseResult{
			PGOnline:       true,
			Acquired:       true,
			HolderClientID: c.clientID,
			HolderHostname: c.hostname,
			HolderLocalIP:  c.localIP,
			ExpiresAt:      time.Now().Add(45 * time.Second),
		}
	}
	return IntranetLeaseResult{
		PGOnline:       true,
		Acquired:       false,
		HolderClientID: c.hub.holderID,
		HolderHostname: c.hub.holderHost,
		HolderLocalIP:  c.hub.holderIP,
		ExpiresAt:      time.Now().Add(45 * time.Second),
	}
}

func (c *mockLeaseClient) ReleaseIntranetLease(_ context.Context) error {
	if c.hub.holderID == c.clientID {
		c.hub.holderID = ""
		c.hub.holderHost = ""
		c.hub.holderIP = ""
	}
	return nil
}

func (c *mockLeaseClient) QueryIntranetLease(_ context.Context) IntranetLeaseResult {
	if !c.hub.pgOnline {
		return IntranetLeaseResult{PGOnline: false}
	}
	return IntranetLeaseResult{
		PGOnline:       true,
		Acquired:       c.hub.holderID == c.clientID,
		HolderClientID: c.hub.holderID,
		HolderHostname: c.hub.holderHost,
		HolderLocalIP:  c.hub.holderIP,
	}
}

func TestIntranetLeaseExclusivityAndPublicFallback(t *testing.T) {
	hub := &mockIntranetLeaseHub{pgOnline: true}

	newNode := func(clientID, host, ip string) *Manager {
		t.Helper()
		st := openTestStore(t)
		mockDaemon := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"Code":0,"Message":"OK","Data":"running"}`))
		}))
		t.Cleanup(mockDaemon.Close)
		u, _ := url.Parse(mockDaemon.URL)
		port, _ := strconv.Atoi(u.Port())
		_, _ = st.UpdateNetdiskConfig(func(c *statsdb.NetdiskConfig) {
			c.DaemonHost = u.Hostname()
			c.DaemonPort = port
			c.AutoManage = false
			c.AutoLogin = false
		})
		mgr, err := NewManager(ManagerOptions{Store: st, StateDir: t.TempDir(), AutoStart: false})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(mgr.Cancel)
		mgr.SetIntranetLeaseCoordinator(&mockLeaseClient{hub: hub, clientID: clientID, hostname: host, localIP: ip})
		return mgr
	}

	nodeA := newNode("node_A", "PC-A", "10.20.1.10")
	nodeB := newNode("node_B", "PC-B", "10.20.1.11")

	// 1. 默认即为 auto 自动分流：空闲状态（未在上传网盘）下均不占用 PG 1G 内网槽位
	if got := nodeA.GetConfig().UploadRouteMode; got != "auto" {
		t.Fatalf("默认上传线路应为 auto 自动分流，实际 %q", got)
	}
	if hub.holderID != "" {
		t.Fatalf("空闲状态下不应占用 PG 内网槽位，实际 holder=%q", hub.holderID)
	}

	// 2. 节点 A 在默认 auto 模式下开始上传网盘：自动抢占 1G 内网槽位，实际生效 hosts
	nodeA.assignedMu.Lock()
	nodeA.assigned["t1/ep1"] = &AssignedEpisodeItem{ID: "t1/ep1", Status: "uploading"}
	nodeA.assignedMu.Unlock()
	_, msgA := nodeA.ApplyUploadRouteForUpload(context.Background())
	effA, stA := nodeA.IntranetLeaseSnapshot()
	if effA != "hosts" || !stA.HeldBySelf || stA.FallbackPublic || nodeA.uploadProxy.Mode() != "hosts" || hub.holderID != "node_A" {
		t.Fatalf("nodeA 默认 auto 上传时应自动占用 1G 内网 hosts，实际 eff=%s proxy=%s holder=%s st=%+v msg=%s", effA, nodeA.uploadProxy.Mode(), hub.holderID, stA, msgA)
	}

	// 3. 节点 B 也开始上传网盘：因 1G 内网正由 A 跑满，B 自动分流至 2G 公网 public（合计利用 1G+2G=3G 带宽）
	nodeB.assignedMu.Lock()
	nodeB.assigned["t2/ep2"] = &AssignedEpisodeItem{ID: "t2/ep2", Status: "uploading"}
	nodeB.assignedMu.Unlock()
	_, msgB := nodeB.ApplyUploadRouteForUpload(context.Background())
	effB, stB := nodeB.IntranetLeaseSnapshot()
	if effB != "public" || stB.HeldBySelf || !stB.FallbackPublic || stB.HolderHostname != "PC-A" || nodeB.uploadProxy.Mode() != "public" {
		t.Fatalf("nodeB 在 1G 内网被 A 跑满时应自动分流 2G 公网 public，实际 eff=%s proxy=%s st=%+v msg=%s", effB, nodeB.uploadProxy.Mode(), stB, msgB)
	}

	// 4. 节点 A 上传结束变为空闲：自动释放 PG 租约，随后正在上传的节点 B 立刻接管内网 hosts
	nodeA.assignedMu.Lock()
	nodeA.assigned["t1/ep1"].Status = "uploaded"
	nodeA.assignedMu.Unlock()
	_, _ = nodeA.ApplyUploadRouteToDaemon(context.Background())
	if hub.holderID != "" {
		t.Fatalf("nodeA 传完空闲后应立即释放内网租约，实际 holder=%q", hub.holderID)
	}
	_, _ = nodeB.ApplyUploadRouteToDaemon(context.Background())
	effB, stB = nodeB.IntranetLeaseSnapshot()
	if effB != "hosts" || !stB.HeldBySelf || stB.FallbackPublic || nodeB.uploadProxy.Mode() != "hosts" || hub.holderID != "node_B" {
		t.Fatalf("nodeA 释放后正在上传的 nodeB 应成功接管内网 hosts，实际 eff=%s proxy=%s holder=%s st=%+v", effB, nodeB.uploadProxy.Mode(), hub.holderID, stB)
	}

	// 5. 带宽跑满导致 PG 临时慢/超时：本地租约仍在宽限期内（>12s）时应继续保持 1G 内网不抖动
	hub.pgOnline = false
	_, _ = nodeB.ApplyUploadRouteToDaemon(context.Background())
	effB, stB = nodeB.IntranetLeaseSnapshot()
	if effB != "hosts" || !stB.HeldBySelf || stB.FallbackPublic || stB.PGOnline || nodeB.uploadProxy.Mode() != "hosts" {
		t.Fatalf("本地租约未过期前 PG 抖动应保持 1G 内网 hosts，实际 eff=%s proxy=%s st=%+v", effB, nodeB.uploadProxy.Mode(), stB)
	}

	// 6. 本地租约宽限期耗尽（距过期 <= 12s）且 PG 仍不可用：安全退让回 2G 公网 public
	nodeB.leaseMu.Lock()
	nodeB.leaseStatus.ExpiresAtUnix = time.Now().Add(5 * time.Second).Unix()
	nodeB.leaseMu.Unlock()
	_, _ = nodeB.ApplyUploadRouteToDaemon(context.Background())
	effB, stB = nodeB.IntranetLeaseSnapshot()
	if effB != "public" || stB.HeldBySelf || !stB.FallbackPublic || stB.PGOnline || nodeB.uploadProxy.Mode() != "public" {
		t.Fatalf("租约宽限期耗尽且 PG 离线时必须回落公网 public，实际 eff=%s proxy=%s st=%+v", effB, nodeB.uploadProxy.Mode(), stB)
	}
}

func TestDaemonManagerStartSingleflightAndPortReuse(t *testing.T) {
	// 1. 模拟本机端口已有在线 file-sync（响应 /api/ping），Start 应直接复用且不尝试拉起二进制
	pingSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/ping" {
			_ = json.NewEncoder(w).Encode(BaseResponse{Code: 0, Data: json.RawMessage(`"running"`)})
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer pingSrv.Close()
	u, err := url.Parse(pingSrv.URL)
	if err != nil {
		t.Fatalf("解析测试服务地址失败: %v", err)
	}
	pingPort, err := strconv.Atoi(u.Port())
	if err != nil {
		t.Fatalf("解析测试端口失败: %v", err)
	}

	reuseMgr := NewDaemonManager("non-existent-file-sync-binary", t.TempDir(), pingPort, IOOptions{})
	if err := reuseMgr.Start(pingPort, ""); err != nil {
		t.Fatalf("本机端口已有在线 file-sync 时 Start 应直接复用返回 nil，实际: %v", err)
	}

	// 2. 端口被非 file-sync 程序占用（返回非 JSON 文本）：Start 应明确报错而不是重复拉起
	otherSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte("not file-sync"))
	}))
	defer otherSrv.Close()
	otherU, _ := url.Parse(otherSrv.URL)
	otherPort, _ := strconv.Atoi(otherU.Port())

	occMgr := NewDaemonManager("non-existent-file-sync-binary", t.TempDir(), otherPort, IOOptions{})
	if err := occMgr.Start(otherPort, ""); err == nil || !strings.Contains(err.Error(), "已被其他程序占用") {
		t.Fatalf("端口被其他程序占用时应返回明确报错，实际: %v", err)
	}

	// 3. 并发调用 Start：验证单飞防重入，8 个并发协程合流执行仅触发 1 次端口探测且共享返回结果
	var probeCalls int64
	gate := make(chan struct{})
	sfMgr := NewDaemonManager("non-existent-file-sync-binary", t.TempDir(), 23998, IOOptions{})
	sfMgr.probePortFunc = func(port int, authToken string) daemonPortProbeState {
		atomic.AddInt64(&probeCalls, 1)
		<-gate
		return daemonPortFileSyncOnline
	}

	const workers = 8
	errs := make(chan error, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- sfMgr.Start(23998, "")
		}()
	}
	time.Sleep(40 * time.Millisecond)
	close(gate)
	wg.Wait()
	close(errs)

	if got := atomic.LoadInt64(&probeCalls); got != 1 {
		t.Fatalf("并发 Start 应合流为单飞执行，期望探测 1 次，实际 %d 次", got)
	}
	for e := range errs {
		if e != nil {
			t.Fatalf("单飞合流后的并发 Start 均应返回 nil，实际: %v", e)
		}
	}

	// 4. 停止期间拒绝并发启动
	sfMgr.mu.Lock()
	sfMgr.stopping = true
	sfMgr.mu.Unlock()
	if err := sfMgr.Start(23998, ""); err == nil || !strings.Contains(err.Error(), "正在停止中") {
		t.Fatalf("停止期间调用 Start 应被拦截，实际: %v", err)
	}
}

