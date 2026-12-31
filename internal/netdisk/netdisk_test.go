package netdisk

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net"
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

func TestNetdiskUploadStrictlyAlignedWithManifest(t *testing.T) {
	st := openTestStore(t)
	root := t.TempDir()
	taskDir := filepath.Join(root, "PRT-601_site_002_op03")

	// 1. 合法待传条目 ep1：含有效文件 + 各种应严格对齐 manifest.go 排除的杂项文件
	ep1Dir := filepath.Join(taskDir, "20261231_100001_ep1")
	ep1Frames := filepath.Join(ep1Dir, "frames")
	ep1Temp := filepath.Join(ep1Dir, "temp")
	ep1Yujian := filepath.Join(ep1Dir, "yujian")
	for _, d := range []string{ep1Frames, ep1Temp, ep1Yujian} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	ep1Fin := filepath.Join(ep1Dir, "rec_001.FIN.mcap")
	mustWrite := func(path, content string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatalf("写入测试文件失败(%s): %v", path, err)
		}
	}
	// 应保留上传的合法文件
	mustWrite(ep1Fin, "fin-mcap-data")
	mustWrite(filepath.Join(ep1Dir, "meta.json"), `{"episode":"ep1"}`)
	mustWrite(filepath.Join(ep1Dir, "qc_record.json"), `{"status":"pass"}`)
	mustWrite(filepath.Join(ep1Frames, "001.jpg"), "jpg")
	// 必须按 manifest.go 排除的内部文件/目录
	mustWrite(filepath.Join(ep1Dir, "rec_001.SYNC.mcap"), "sync-mcap-should-exclude")
	mustWrite(filepath.Join(ep1Dir, "extra_raw.mcap"), "raw-mcap-should-exclude")
	mustWrite(filepath.Join(ep1Dir, ".qc_pass"), "pass")
	mustWrite(filepath.Join(ep1Dir, ".qc_upload.json"), `{"status":"completed"}`)
	mustWrite(filepath.Join(ep1Dir, ".DS_Store"), "ds")
	mustWrite(filepath.Join(ep1Dir, "meta.before-qc.json"), `{}`)
	mustWrite(filepath.Join(ep1Dir, "Thumbs.db"), "thumbs")
	mustWrite(filepath.Join(ep1Dir, "debug.log"), "log")
	mustWrite(filepath.Join(ep1Frames, "cache.tmp"), "tmp")
	mustWrite(filepath.Join(ep1Temp, "scratch.bin"), "scratch")
	mustWrite(filepath.Join(ep1Yujian, "ignored.txt"), "yujian")

	// 2. 含 .qc_fail 标记的条目 ep_fail：即使误进 pending 也必须整条拦截排除
	epFailDir := filepath.Join(taskDir, "20261231_100002_ep_fail")
	if err := os.MkdirAll(epFailDir, 0o755); err != nil {
		t.Fatal(err)
	}
	epFailFin := filepath.Join(epFailDir, "bad.FIN.mcap")
	mustWrite(epFailFin, "bad-fin")
	mustWrite(filepath.Join(epFailDir, ".qc_fail"), "fail")

	// 3. 尚未上传 OSS 的条目 ep_unuploaded + 增量补传条目 ep2
	epUnuploadedDir := filepath.Join(taskDir, "20261231_100003_ep_unuploaded")
	ep2Dir := filepath.Join(taskDir, "20261231_100004_ep2")
	for _, d := range []string{epUnuploadedDir, ep2Dir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	mustWrite(filepath.Join(epUnuploadedDir, "u.FIN.mcap"), "unuploaded")
	ep2Fin := filepath.Join(ep2Dir, "ep2.FIN.mcap")
	mustWrite(ep2Fin, "ep2-fin")
	mustWrite(filepath.Join(ep2Dir, "ep2.SYNC.mcap"), "ep2-sync")
	mustWrite(filepath.Join(ep2Dir, ".qc_pass"), "pass")

	// 4. 任务根目录下的杂项：yujian、空废目录、隐藏目录、散落文件
	for _, d := range []string{
		filepath.Join(taskDir, "yujian"),
		filepath.Join(taskDir, "empty_junk"),
		filepath.Join(taskDir, ".hidden_dir"),
	} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	mustWrite(filepath.Join(taskDir, "stray_note.txt"), "stray")
	mustWrite(filepath.Join(taskDir, "stray.FIN.mcap"), "stray-mcap")

	var (
		createdFolders []CreateFolderInput
		existingFolder *FolderInfo
		addedExcludes  []string
		delExcludes    []string
		updatedSetting *folderSettingPayload
	)
	mockDaemon := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/ping":
			_, _ = w.Write([]byte(`{"Code":0,"Message":"OK","Data":"running"}`))
		case "/api/folder/list":
			if existingFolder != nil {
				b, _ := json.Marshal([]FolderInfo{*existingFolder})
				_, _ = w.Write([]byte(`{"Code":0,"Message":"OK","Data":` + string(b) + `}`))
			} else {
				_, _ = w.Write([]byte(`{"Code":0,"Message":"OK","Data":[]}`))
			}
		case "/api/folder/create":
			var in CreateFolderInput
			_ = json.NewDecoder(r.Body).Decode(&in)
			createdFolders = append(createdFolders, in)
			existingFolder = &FolderInfo{
				FolderID:       42,
				SyncMode:       in.SyncMode,
				LocalRootPath:  in.LocalRootPath,
				RemoteRootPath: in.RemoteRootPath,
				ExcludePaths:   append([]string(nil), in.ExcludePaths...),
				Scheduler:      in.Scheduler,
				AutoBackup:     in.AutoBackup,
				FolderStatus:   "created",
			}
			_, _ = w.Write([]byte(`{"Code":0,"Message":"OK","Data":{"FolderId":42,"LocalRootPath":"` + filepath.ToSlash(in.LocalRootPath) + `","FolderStatus":"created"}}`))
		case "/api/folder/add/excludePath":
			var p folderExcludePayload
			_ = json.NewDecoder(r.Body).Decode(&p)
			addedExcludes = append(addedExcludes, p.ExcludePaths...)
			_, _ = w.Write([]byte(`{"Code":0,"Message":"OK"}`))
		case "/api/folder/del/excludePath":
			var p folderExcludePayload
			_ = json.NewDecoder(r.Body).Decode(&p)
			delExcludes = append(delExcludes, p.ExcludePaths...)
			_, _ = w.Write([]byte(`{"Code":0,"Message":"OK"}`))
		case "/api/folder/setting":
			var p folderSettingPayload
			_ = json.NewDecoder(r.Body).Decode(&p)
			updatedSetting = &p
			_, _ = w.Write([]byte(`{"Code":0,"Message":"OK"}`))
		case "/api/folder/start":
			_, _ = w.Write([]byte(`{"Code":0,"Message":"OK","Data":{"FolderStatus":"scanning"}}`))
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

	// 第一轮：同步 ep1 与误入的 ep_fail
	mgr.SyncAssignedEpisodes(AssignedSyncRequest{
		Uploaded: []AssignedEpisodeInput{
			{
				ID:          "PRT-601_site_002_op03/20261231_100001_ep1",
				EpisodeID:   "20261231_100001_ep1",
				TaskDir:     "PRT-601_site_002_op03",
				TaskDirPath: taskDir,
				Directory:   ep1Dir,
				FileName:    "rec_001.FIN.mcap",
				FilePath:    ep1Fin,
				FileSize:    13,
				Source:      "scan",
			},
			{
				ID:          "PRT-601_site_002_op03/20261231_100002_ep_fail",
				EpisodeID:   "20261231_100002_ep_fail",
				TaskDir:     "PRT-601_site_002_op03",
				TaskDirPath: taskDir,
				Directory:   epFailDir,
				FileName:    "bad.FIN.mcap",
				FilePath:    epFailFin,
				FileSize:    7,
				Source:      "scan",
			},
		},
		UnuploadedByTask: []TaskExcludeGroup{
			{
				TaskDirPath:    taskDir,
				ExcludeSubdirs: []string{"20261231_100003_ep_unuploaded"},
			},
		},
		ReplaceAllExisting: true,
	})

	res := mgr.StartAutoUploadAssigned(context.Background(), 0, true)
	if res.Status != "started" || len(createdFolders) != 1 {
		t.Fatalf("期望启动 1 个任务目录，实际 res=%+v folders=%d", res, len(createdFolders))
	}

	gotEx := createdFolders[0].ExcludePaths
	gotFilters := createdFolders[0].FilterByNames
	mustExcludeDirs := []string{
		// 顶层非待传目录、杂项目录、散落文件与含 .qc_fail 的条目
		"20261231_100002_ep_fail",
		"20261231_100003_ep_unuploaded",
		"20261231_100004_ep2",
		"yujian",
		"empty_junk",
		".hidden_dir",
		"stray_note.txt",
		"stray.FIN.mcap",
		// ep1 内部的忽略子目录（file-sync ExcludePaths 作用于目录级排除）
		"20261231_100001_ep1/temp",
		"20261231_100001_ep1/yujian",
	}
	for _, want := range mustExcludeDirs {
		if !slices.Contains(gotEx, want) {
			t.Fatalf("ExcludePaths 缺少应排除目录/顶层杂项 %q，实际列表: %v", want, gotEx)
		}
	}
	mustKeep := []string{
		"20261231_100001_ep1",
		"20261231_100001_ep1/rec_001.FIN.mcap",
		"20261231_100001_ep1/meta.json",
		"20261231_100001_ep1/qc_record.json",
		"20261231_100001_ep1/frames",
		"20261231_100001_ep1/frames/001.jpg",
	}
	for _, keep := range mustKeep {
		if slices.Contains(gotEx, keep) {
			t.Fatalf("合法文件/目录 %q 不应被加入 ExcludePaths: %v", keep, gotEx)
		}
	}

	// 按 file-sync 真实 newIgnoreFileJudge 正则编译逻辑校验 FilterByNames：
	// 1. 每一项必须可编译（零 regexp.MustCompile panic，禁止 bare * 与 .*）；
	// 2. 必须精准命中 *.SYNC.mcap、非常规 .mcap、隐藏/临时/杂项及根目录非核心散落文件；
	// 3. 绝不能误伤合法 UUID 目录、*FIN.mcap、meta.json、qc_record.json、图片帧等。
	if slices.Contains(gotFilters, ".*") || slices.Contains(gotFilters, "*.SYNC.mcap") {
		t.Fatalf("FilterByNames 不得包含导致 file-sync 全过滤或 panic 的 .* / *.SYNC.mcap，实际: %v", gotFilters)
	}
	matchFilter := func(filters []string, filename string) bool {
		t.Helper()
		for _, f := range filters {
			re, err := compileFileSyncFilterPattern(f)
			if err != nil {
				t.Fatalf("FilterByNames 项 %q 在 file-sync 正则编译失败: %v", f, err)
			}
			if re != nil && re.MatchString(filename) {
				return true
			}
		}
		return false
	}
	for _, blockedFile := range []string{
		"rec_001.SYNC.mcap",
		"R001GBDDAAAE0819_20261230_170455_657_000.SYNC.mcap",
		"lower.sync.mcap",
		"extra_raw.mcap",
		".qc_pass",
		".qc_upload.json",
		".DS_Store",
		"meta.before-qc.json",
		"Thumbs.db",
		"debug.log",
		"cache.tmp",
		"stray_note.txt",
	} {
		if !matchFilter(gotFilters, blockedFile) {
			t.Fatalf("FilterByNames 未拦截应排除文件 %q，实际规则: %v", blockedFile, gotFilters)
		}
	}
	for _, allowedName := range []string{
		"20261231_100001_ep1",
		"20261230_170455_657_f0e1e40366dc48699702375beeede8c8",
		"rec_001.FIN.mcap",
		"R001GBDDAAAE0819_20261230_170455_657_000.FIN.mcap",
		"meta.json",
		"qc_record.json",
		"frames",
		"001.jpg",
	} {
		if matchFilter(gotFilters, allowedName) {
			t.Fatalf("FilterByNames 误杀了合法目录/文件 %q，实际规则: %v", allowedName, gotFilters)
		}
	}

	// 验证含 .qc_fail 的条目已被标记为 error
	mgr.assignedMu.RLock()
	failItem := mgr.assigned["PRT-601_site_002_op03/20261231_100002_ep_fail"]
	mgr.assignedMu.RUnlock()
	if failItem == nil || failItem.Status != "error" || !strings.Contains(failItem.Message, ".qc_fail") {
		t.Fatalf("含 .qc_fail 的条目应被拦截标记 error，实际: %+v", failItem)
	}

	// 第二轮：增量补传 ep2（复用已有 file-sync 目录），验证放行 ep2、保留正在上传的 ep1、精确排除 ep2 内部杂项并同步 FilterByNames
	mgr.SyncAssignedEpisodes(AssignedSyncRequest{
		Uploaded: []AssignedEpisodeInput{
			{
				ID:          "PRT-601_site_002_op03/20261231_100001_ep1",
				EpisodeID:   "20261231_100001_ep1",
				TaskDir:     "PRT-601_site_002_op03",
				TaskDirPath: taskDir,
				Directory:   ep1Dir,
				FileName:    "rec_001.FIN.mcap",
				FilePath:    ep1Fin,
				FileSize:    13,
				Source:      "scan",
			},
			{
				ID:          "PRT-601_site_002_op03/20261231_100004_ep2",
				EpisodeID:   "20261231_100004_ep2",
				TaskDir:     "PRT-601_site_002_op03",
				TaskDirPath: taskDir,
				Directory:   ep2Dir,
				FileName:    "ep2.FIN.mcap",
				FilePath:    ep2Fin,
				FileSize:    7,
				Source:      "oss_batch",
			},
		},
		UnuploadedByTask: []TaskExcludeGroup{
			{
				TaskDirPath:    taskDir,
				ExcludeSubdirs: []string{"20261231_100003_ep_unuploaded"},
			},
		},
		ReplaceAllExisting: true,
	})

	res2 := mgr.StartAutoUploadAssigned(context.Background(), 0, true)
	if res2.Status != "started" || res2.ReusedDirs != 1 {
		t.Fatalf("增量补传 ep2 应复用已有同步目录，实际: %+v", res2)
	}
	if !slices.Contains(delExcludes, "20261231_100004_ep2") {
		t.Fatalf("复用目录时应从 ExcludePaths 放行 ep2，实际 del=%v", delExcludes)
	}
	if slices.Contains(addedExcludes, "20261231_100001_ep1") {
		t.Fatalf("正在上传中的 ep1 不应被增量补传误加入 ExcludePaths，实际 add=%v", addedExcludes)
	}
	if updatedSetting == nil || updatedSetting.FolderID != 42 || !matchFilter(updatedSetting.Setting.FilterByNames, "ep2.SYNC.mcap") || !matchFilter(updatedSetting.Setting.FilterByNames, ".qc_pass") {
		t.Fatalf("复用目录时应同步更新 /api/folder/setting 的安全 FilterByNames，实际: %+v", updatedSetting)
	}

	// 第三轮：验证兜底路径（UseAllowList=false）同样排除 yujian、散落文件、无 FIN.mcap 废目录与单条内部 SYNC.mcap
	fallbackAligned := buildAlignedTaskExcludePaths(taskDir, taskExcludeBuildRequest{
		UseAllowList: false,
		BaseExcludes: []string{"20261231_100003_ep_unuploaded"},
	})
	for _, want := range []string{
		"20261231_100003_ep_unuploaded",
		"20261231_100002_ep_fail",
		"yujian",
		"empty_junk",
		".hidden_dir",
		"stray_note.txt",
		"stray.FIN.mcap",
	} {
		if !slices.Contains(fallbackAligned.ExcludePaths, want) {
			t.Fatalf("兜底路径 ExcludePaths 缺少应排除项 %q，实际: %v", want, fallbackAligned.ExcludePaths)
		}
	}
	if !matchFilter(fallbackAligned.FilterByNames, "rec_001.SYNC.mcap") || !matchFilter(fallbackAligned.FilterByNames, "extra_raw.mcap") {
		t.Fatalf("兜底路径 FilterByNames 应拦截 SYNC.mcap 与非 FIN.mcap，实际: %v", fallbackAligned.FilterByNames)
	}
}

func TestNetdiskLoginPrefersHostsWithFallback(t *testing.T) {
	// 1. 验证 UploadRouteProxy 在 public 模式下，登录期间对 Endpoint 域名优先走 Hosts，同时不影响数据面域名
	intranetSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("intranet-ok"))
	}))
	defer intranetSrv.Close()
	intranetURL, err := url.Parse(intranetSrv.URL)
	if err != nil {
		t.Fatal(err)
	}
	intranetPort := intranetURL.Port()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	mappings := []statsdb.NetdiskHostMapping{
		{IP: "127.0.0.1", Host: "disk.login.invalid"},
		{IP: "127.0.0.1", Host: "oss.upload.invalid"},
	}
	proxy, err := NewUploadRouteProxy(ctx, "public", mappings)
	if err != nil {
		t.Fatalf("创建路由代理失败: %v", err)
	}
	defer proxy.Close()
	proxy.dnsAddrs = nil
	proxy.hostsDialTimeout = 150 * time.Millisecond

	proxyURL, err := url.Parse(proxy.ProxyURL())
	if err != nil {
		t.Fatal(err)
	}
	viaProxy := &http.Client{
		Transport: &http.Transport{
			Proxy: http.ProxyURL(proxyURL),
		},
		Timeout: 3 * time.Second,
	}

	release := proxy.BeginPreferHostsForEndpoint("http://disk.login.invalid/v8", mappings)

	// 登录 Endpoint 域名在 public 模式下依然优先命中内网 Hosts
	resp, err := viaProxy.Get("http://disk.login.invalid:" + intranetPort + "/v8/account/login")
	if err != nil {
		t.Fatalf("登录期间 Endpoint 应优先走 Hosts 命中本地服务，实际失败: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("期望 200，实际 %d", resp.StatusCode)
	}

	// 非登录数据面域名（oss.upload.invalid）仍受 public 模式约束，不应走内网 Hosts
	respData, err := viaProxy.Get("http://oss.upload.invalid:" + intranetPort + "/upload")
	if err == nil {
		_ = respData.Body.Close()
		if respData.StatusCode == http.StatusOK {
			t.Fatalf("public 模式下非登录数据面域名不应被登录优先 Hosts 影响")
		}
	}

	// 释放登录作用域后恢复普通 public 路由
	release()
	respAfter, err := viaProxy.Get("http://disk.login.invalid:" + intranetPort + "/v8/account/login")
	if err == nil {
		_ = respAfter.Body.Close()
		if respAfter.StatusCode == http.StatusOK {
			t.Fatalf("释放登录优先 Hosts 后，public 模式不应继续命中无效域名的 Hosts")
		}
	}

	// 2. 验证内网 Hosts 不可达时自动回退（UploadRouteProxy + CloudClient）
	fallbackMappings := []statsdb.NetdiskHostMapping{
		{IP: "127.0.0.2", Host: "localhost"},
	}
	relFallback := proxy.BeginPreferHostsForEndpoint("http://localhost/v8", fallbackMappings)
	defer relFallback()
	respFB, err := viaProxy.Get("http://localhost:" + intranetPort + "/v8/account/login")
	if err != nil {
		t.Fatalf("UploadRouteProxy 内网 Hosts 不可达时应自动回退公网/DNS，实际失败: %v", err)
	}
	_ = respFB.Body.Close()
	if respFB.StatusCode != http.StatusOK {
		t.Fatalf("回退请求期望 200，实际 %d", respFB.StatusCode)
	}
	// 验证 30s 负缓存生效（failedHosts 已记录不可达内网地址，后续连接不再重复等待）
	proxy.mu.RLock()
	_, hasNegCache := proxy.failedHosts["127.0.0.2:"+intranetPort]
	proxy.mu.RUnlock()
	if !hasNegCache {
		t.Fatalf("内网 Hosts 不可达回退后应记录 30s 负缓存")
	}

	cloudHC := buildCloudHTTPClientWithTimeout("", "", "", true, fallbackMappings, 150*time.Millisecond)
	respCloud, err := cloudHC.Get("http://localhost:" + intranetPort + "/v8/open-info/server-key")
	if err != nil {
		t.Fatalf("CloudClient 内网 Hosts 不可达时应自动回退系统 DNS，实际失败: %v", err)
	}
	_ = respCloud.Body.Close()
	if respCloud.StatusCode != http.StatusOK {
		t.Fatalf("CloudClient 回退请求期望 200，实际 %d", respCloud.StatusCode)
	}

	// 3. 验证 Manager.InitAuth 在公网模式下调用 /api/init 期间自动开启对应 Endpoint 的登录优先 Hosts，结束后自动释放且不篡改公网模式
	st := openTestStore(t)
	var mgr *Manager
	var observedPreferDuringInit bool
	mockDaemon := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/ping":
			_, _ = w.Write([]byte(`{"Code":0,"Message":"OK","Data":"running"}`))
		case "/api/init":
			if mgr != nil && mgr.uploadProxy != nil {
				mgr.uploadProxy.mu.RLock()
				observedPreferDuringInit = mgr.uploadProxy.loginHosts["disk.simiyun.cn"] > 0
				mgr.uploadProxy.mu.RUnlock()
			}
			_, _ = w.Write([]byte(`{"Code":0,"Message":"OK"}`))
		default:
			_, _ = w.Write([]byte(`{"Code":0,"Message":"OK"}`))
		}
	}))
	defer mockDaemon.Close()
	du, _ := url.Parse(mockDaemon.URL)
	dPort, _ := strconv.Atoi(du.Port())
	_, err = st.UpdateNetdiskConfig(func(c *statsdb.NetdiskConfig) {
		c.DaemonHost = du.Hostname()
		c.DaemonPort = dPort
		c.UploadRouteMode = "public"
		c.AutoManage = false
		c.AutoLogin = false
	})
	if err != nil {
		t.Fatal(err)
	}

	mgr, err = NewManager(ManagerOptions{
		Store:        st,
		StateDir:     t.TempDir(),
		AutoStart:    false,
		DisableProxy: false,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		mgr.Cancel()
		if mgr.uploadProxy != nil {
			_ = mgr.uploadProxy.Close()
		}
	}()

	initResp, _, err := mgr.InitAuth(context.Background(), AuthInitRequest{
		Endpoint: "https://disk.simiyun.cn/v8",
		AuthMode: "pwd",
		Username: "tester",
		Password: "secret",
	})
	if err != nil || initResp == nil || initResp.Code != 0 {
		t.Fatalf("InitAuth 失败: resp=%+v err=%v", initResp, err)
	}
	if !observedPreferDuringInit {
		t.Fatalf("InitAuth 执行 /api/init 期间，uploadProxy 应对 disk.simiyun.cn 开启登录优先 Hosts")
	}
	mgr.uploadProxy.mu.RLock()
	remaining := mgr.uploadProxy.loginHosts["disk.simiyun.cn"]
	mgr.uploadProxy.mu.RUnlock()
	if remaining != 0 {
		t.Fatalf("InitAuth 结束后应释放登录优先 Hosts 引用计数，实际剩余 %d", remaining)
	}
	if mgr.uploadProxy.Mode() != "public" {
		t.Fatalf("登录优先 Hosts 不应改动整体上传路由模式，实际 mode=%q", mgr.uploadProxy.Mode())
	}
}

func TestCloudBrowsePrefersHostsAndNoSystemProxy(t *testing.T) {
	// 1. 验证托管子进程环境变量剥离系统代理（HTTP_PROXY/HTTPS_PROXY/ALL_PROXY/NO_PROXY）
	cleaned := stripSystemProxyEnv([]string{
		"PATH=C:\\Windows",
		"HTTP_PROXY=http://127.0.0.1:7890",
		"https_proxy=http://127.0.0.1:7890",
		"All_Proxy=socks5://127.0.0.1:7890",
		"NO_PROXY=localhost",
		"CUSTOM_KEY=keep",
	})
	for _, kv := range cleaned {
		low := strings.ToLower(kv)
		if strings.HasPrefix(low, "http_proxy=") || strings.HasPrefix(low, "https_proxy=") || strings.HasPrefix(low, "all_proxy=") || strings.HasPrefix(low, "no_proxy=") {
			t.Fatalf("不应保留系统代理环境变量: %q", kv)
		}
	}
	if !slices.Contains(cleaned, "PATH=C:\\Windows") || !slices.Contains(cleaned, "CUSTOM_KEY=keep") {
		t.Fatalf("普通环境变量不应被误删: %v", cleaned)
	}

	// 2. 验证 CloudClient 查询云端目录默认优先走内网 Hosts，且完全忽略系统环境变量代理
	t.Setenv("HTTP_PROXY", "http://127.0.0.1:1")
	t.Setenv("HTTPS_PROXY", "http://127.0.0.1:1")

	cloudSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/v8/file/folder-list" {
			_, _ = w.Write([]byte(`{"Code":0,"Message":"OK","Content":{"List":[{"FileId":101,"FileName":"archive"}]}}`))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer cloudSrv.Close()
	cu, err := url.Parse(cloudSrv.URL)
	if err != nil {
		t.Fatal(err)
	}

	cli := NewCloudClient()
	res, err := cli.ListSpaceDir(context.Background(), AccountCredentials{
		Endpoint:            "http://disk.browse.invalid:" + cu.Port() + "/v8",
		ClientUUID:          "test-client-uuid",
		AuthMode:            "aksk",
		AccessKey:           "ak",
		SecretKey:           "sk",
		HostsMappingEnabled: false, // 即使旧配置为 false，控制面目录查询仍应优先走内网 Hosts
		HostsMappings: []statsdb.NetdiskHostMapping{
			{IP: "127.0.0.1", Host: "disk.browse.invalid"},
		},
	}, "all", 0, "/", false, "")
	if err != nil {
		t.Fatalf("云端目录查询应优先走 Hosts 且忽略系统代理，实际失败: %v", err)
	}
	if res == nil || len(res.Entries) != 1 || res.Entries[0].Name != "archive" {
		t.Fatalf("云端目录查询返回异常: %+v", res)
	}

	// 3. 验证 CloudClient 内网 Hosts 不可达时记录 30s 负缓存并自动回退直连 DNS
	var failedMu sync.RWMutex
	failedMap := make(map[string]time.Time)
	hc := buildCloudHTTPClientWithCache("", "", "", true, []statsdb.NetdiskHostMapping{
		{IP: "127.0.0.2", Host: "localhost"},
	}, 150*time.Millisecond, &failedMu, failedMap)
	resp, err := hc.Get("http://localhost:" + cu.Port() + "/v8/file/folder-list")
	if err != nil {
		t.Fatalf("CloudClient 内网 Hosts 不可达时应回退直连 DNS，实际失败: %v", err)
	}
	_ = resp.Body.Close()
	failedMu.RLock()
	_, cached := failedMap["127.0.0.2:"+cu.Port()]
	failedMu.RUnlock()
	if !cached {
		t.Fatalf("CloudClient 内网 Hosts 不可达回退后应写入 30s 负缓存")
	}
}

func TestHubWSStallDetectionAndLogPush(t *testing.T) {
	// 1. 模拟守护进程提供 /api/exception/list，供卡住时异步抓取文件级异常明细
	var (
		folderStatusMu sync.Mutex
		folderProgress = 35
		folderFinished = int64(350 * 1024 * 1024)
		folderRunning  = true
	)
	mockDaemon := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/ping":
			_, _ = w.Write([]byte(`{"Code":0,"Message":"OK","Data":"running"}`))
		case "/api/folder/list":
			folderStatusMu.Lock()
			p := folderProgress
			fin := folderFinished
			tr := folderRunning
			folderStatusMu.Unlock()
			b, _ := json.Marshal([]FolderInfo{{
				SyncMode:       1,
				FolderID:       7,
				LocalRootPath:  `D:\data\PRT-701_site_001_op01`,
				RemoteRootPath: "/archive/PRT-701_site_001_op01",
				FolderStatus:   "transferring",
				IsTransferring: tr,
				Progress:       p,
				RunningInfo: RunningInfo{
					TotalFileCount:    2,
					TotalSize:         1000 * 1024 * 1024,
					FinishedFileCount: 0,
					FinishedFileSize:  fin,
					FailFileCount:     1,
				},
			}})
			_, _ = w.Write([]byte(`{"Code":0,"Message":"OK","Data":` + string(b) + `}`))
		case "/api/exception/list":
			_, _ = w.Write([]byte(`{"Code":0,"Message":"OK","Data":[{"Filename":"rec_001.FIN.mcap","Message":"云端分片超时重试中"}]}`))
		default:
			_, _ = w.Write([]byte(`{"Code":0,"Message":"OK","Data":{"TransferDetail":{},"TaskList":[]}}`))
		}
	}))
	defer mockDaemon.Close()

	u, err := url.Parse(mockDaemon.URL)
	if err != nil {
		t.Fatal(err)
	}
	port, _ := strconv.Atoi(u.Port())
	cli := NewDaemonClient(u.Hostname(), port, "")
	hub := NewHub(cli, nil, nil)
	hub.stallThreshold = 60 * time.Millisecond
	hub.stallRepeatInterval = 80 * time.Millisecond
	hub.mu.Lock()
	hub.wsConnected = true
	hub.mu.Unlock()

	subID, subCh := hub.Subscribe()
	defer hub.Unsubscribe(subID)

	// 2. 通过 WS 注入 file-message（记录当前卡住的文件、阶段、进度与速度=0）
	hub.handleWSEvent(WSEvent{
		ReceivedAt: time.Now().UnixMilli(),
		Payload: `{"EventType":"file-message","Detail":{` +
			`"LocalRootPath":"D:\\data\\PRT-701_site_001_op01",` +
			`"MessageV2":"等待云端分片确认",` +
			`"Progress":35,` +
			`"TotalFileNumber":2,"FinishedFileNumber":0,` +
			`"TotalFileSize":1048576000,"FinishedFileSize":367001600,` +
			`"FolderUploadSpeed":0,` +
			`"FileDetail":{"Filename":"20261231_ep1/rec_001.FIN.mcap","Speed":0,"SpeedType":"upload","Progress":35,"TaskStatus":"uploading"}` +
			`}}`,
	})

	// 3. 首次刷新建立基线，超过 stallThreshold 后再次刷新触发卡住日志 + SSE event: log 推送 + 异步异常明细抓取
	hub.refresh(context.Background(), true)
	time.Sleep(80 * time.Millisecond)
	hub.refresh(context.Background(), true)
	time.Sleep(80 * time.Millisecond) // 等待异步 probeFolderExceptionsAsync 完成

	snap := hub.GetSnapshot()
	if snap.StallWarning == "" || !strings.Contains(snap.StallWarning, "rec_001.FIN.mcap") {
		t.Fatalf("卡住检测应写入含 WS 文件现场的 StallWarning，实际: %q", snap.StallWarning)
	}

	_, logs := hub.LogsSnapshot()
	joined := strings.Join(logs, "\n")
	for _, want := range []string{"网盘上传卡住", "rec_001.FIN.mcap", "等待云端分片确认", "WS=已连接", "云端分片超时重试中"} {
		if !strings.Contains(joined, want) {
			t.Fatalf("卡住诊断日志缺少关键信息 %q，实际日志:\n%s", want, joined)
		}
	}

	// 验证 SSE 订阅通道确实收到了 event: log 推送
	gotLogSSE := false
	for {
		select {
		case msg := <-subCh:
			if msg.Event == "log" && strings.Contains(string(msg.Data), "网盘上传卡住") {
				gotLogSSE = true
			}
		default:
			goto doneDrain1
		}
	}
doneDrain1:
	if !gotLogSSE {
		t.Fatalf("SSE 订阅通道未收到 event: log 的卡住日志推送")
	}

	// 4. 验证 WS invalid_token 立即记录告警日志
	hub.handleWSEvent(WSEvent{
		ReceivedAt: time.Now().UnixMilli(),
		Payload:    `{"EventType":"invalid_token","Detail":{"Message":"token expired"}}`,
	})
	_, logsAfterToken := hub.LogsSnapshot()
	if !strings.Contains(strings.Join(logsAfterToken, "\n"), "WS:invalid_token") {
		t.Fatalf("invalid_token 事件应写入告警日志，实际: %v", logsAfterToken)
	}

	// 5. 模拟进度恢复推进：应输出恢复日志并清除 StallWarning
	folderStatusMu.Lock()
	folderProgress = 68
	folderFinished = 680 * 1024 * 1024
	folderStatusMu.Unlock()
	hub.handleWSEvent(WSEvent{
		ReceivedAt: time.Now().UnixMilli(),
		Payload: `{"EventType":"file-message","Detail":{` +
			`"LocalRootPath":"D:\\data\\PRT-701_site_001_op01",` +
			`"Progress":68,"TotalFileNumber":2,"FinishedFileNumber":1,` +
			`"TotalFileSize":1048576000,"FinishedFileSize":713031680,` +
			`"FolderUploadSpeed":52428800,` +
			`"FileDetail":{"Filename":"20261231_ep1/rec_001.FIN.mcap","Speed":52428800,"SpeedType":"upload","Progress":68,"TaskStatus":"uploading"}` +
			`}}`,
	})
	hub.refresh(context.Background(), true)

	snapRecovered := hub.GetSnapshot()
	if snapRecovered.StallWarning != "" {
		t.Fatalf("上传恢复推进后应清除 StallWarning，实际: %q", snapRecovered.StallWarning)
	}
	_, logsRecovered := hub.LogsSnapshot()
	recJoined := strings.Join(logsRecovered, "\n")
	if !strings.Contains(recJoined, "网盘上传已恢复推进") {
		t.Fatalf("上传恢复推进后应记录恢复日志，实际: %v", logsRecovered)
	}
	if !strings.Contains(recJoined, "↑ [WS] PRT-701_site_001_op01 上传中") {
		t.Fatalf("正常高速上传应记录 WS 进度日志，实际: %v", logsRecovered)
	}

	// 5.1 模拟单文件完成事件：应记录完成日志
	hub.handleWSEvent(WSEvent{
		ReceivedAt: time.Now().UnixMilli(),
		Payload: `{"EventType":"file-message","Detail":{` +
			`"LocalRootPath":"D:\\data\\PRT-701_site_001_op01",` +
			`"Progress":100,"TotalFileNumber":2,"FinishedFileNumber":2,` +
			`"TotalFileSize":1048576000,"FinishedFileSize":1048576000,` +
			`"FolderUploadSpeed":52428800,` +
			`"FileDetail":{"Filename":"20261231_ep1/rec_001.FIN.mcap","Speed":0,"SpeedType":"upload","Progress":100,"TaskStatus":"success"}` +
			`}}`,
	})
	_, logsDone := hub.LogsSnapshot()
	if !strings.Contains(strings.Join(logsDone, "\n"), "✓ [WS] PRT-701_site_001_op01 完成文件：rec_001.FIN.mcap") {
		t.Fatalf("WS 单文件完成事件应写入完成日志，实际: %v", logsDone)
	}

	// 6. 验证 ClearLogs 清空并推送 reset
	hub.ClearLogs()
	_, logsCleared := hub.LogsSnapshot()
	if len(logsCleared) != 0 {
		t.Fatalf("ClearLogs 后日志应为空，实际 %d 条", len(logsCleared))
	}
}

func TestNetdiskPauseAndResumeLifecycle(t *testing.T) {
	st := openTestStore(t)
	root := t.TempDir()
	taskDir := filepath.Join(root, "PRT-801_site_001_op01")
	epDir := filepath.Join(taskDir, "20261231_120001_ep1")
	if err := os.MkdirAll(epDir, 0o755); err != nil {
		t.Fatal(err)
	}
	epFile := filepath.Join(epDir, "rec.FIN.mcap")
	if err := os.WriteFile(epFile, []byte("fin-data"), 0o644); err != nil {
		t.Fatal(err)
	}

	var (
		mu          sync.Mutex
		folderState = "transferring"
		stoppedBy   = ""
		stopCalls   = 0
		startCalls  = 0
	)
	mockDaemon := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/ping":
			_, _ = w.Write([]byte(`{"Code":0,"Message":"OK","Data":"running"}`))
		case "/api/folder/list":
			mu.Lock()
			stVal := folderState
			sbVal := stoppedBy
			mu.Unlock()
			b, _ := json.Marshal([]FolderInfo{{
				FolderID:       9,
				SyncMode:       1,
				LocalRootPath:  taskDir,
				RemoteRootPath: "/archive/PRT-801_site_001_op01",
				FolderStatus:   stVal,
				StoppedBy:      sbVal,
				IsTransferring: stVal != "stopped",
				Progress:       25,
			}})
			_, _ = w.Write([]byte(`{"Code":0,"Message":"OK","Data":` + string(b) + `}`))
		case "/api/folder/stop":
			mu.Lock()
			stopCalls++
			folderState = "stopped"
			stoppedBy = "user"
			mu.Unlock()
			_, _ = w.Write([]byte(`{"Code":0,"Message":"OK"}`))
		case "/api/folder/start":
			mu.Lock()
			startCalls++
			folderState = "scanning"
			stoppedBy = ""
			mu.Unlock()
			_, _ = w.Write([]byte(`{"Code":0,"Message":"OK","Data":{"FolderStatus":"scanning"}}`))
		default:
			_, _ = w.Write([]byte(`{"Code":0,"Message":"OK","Data":{"TransferDetail":{},"TaskList":[]}}`))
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
	mgr.hub.stallThreshold = 40 * time.Millisecond

	mgr.SyncAssignedEpisodes(AssignedSyncRequest{
		Uploaded: []AssignedEpisodeInput{{
			ID:          "PRT-801_site_001_op01/20261231_120001_ep1",
			EpisodeID:   "20261231_120001_ep1",
			TaskDir:     "PRT-801_site_001_op01",
			TaskDirPath: taskDir,
			Directory:   epDir,
			FileName:    "rec.FIN.mcap",
			FilePath:    epFile,
			FileSize:    8,
			Source:      "scan",
		}},
		ReplaceAllExisting: true,
	})
	mgr.markAssignedStatus([]string{"PRT-801_site_001_op01/20261231_120001_ep1"}, "uploading", "上传中")

	// 1. 暂停前注入 WS 速率；暂停后速率应立即归零、条目为 paused、且不会误报卡住告警
	mgr.hub.handleWSEvent(WSEvent{
		ReceivedAt: time.Now().UnixMilli(),
		Payload: `{"EventType":"file-message","Detail":{` +
			`"LocalRootPath":` + strconv.Quote(filepath.ToSlash(taskDir)) + `,` +
			`"Progress":25,"TotalFileNumber":1,"FinishedFileNumber":0,` +
			`"TotalFileSize":1000,"FinishedFileSize":250,"FolderUploadSpeed":10485760,` +
			`"FileDetail":{"Filename":"20261231_120001_ep1/rec.FIN.mcap","Speed":10485760,"SpeedType":"upload","Progress":25,"TaskStatus":"running"}` +
			`}}`,
	})
	pausedCnt, err := mgr.PauseAllSyncFolders(context.Background())
	if err != nil || pausedCnt != 1 || stopCalls != 1 {
		t.Fatalf("暂停失败: paused=%d stopCalls=%d err=%v", pausedCnt, stopCalls, err)
	}
	mgr.hub.refresh(context.Background(), true)
	time.Sleep(60 * time.Millisecond)
	mgr.hub.refresh(context.Background(), true)

	snapPaused := mgr.hub.GetSnapshot()
	if snapPaused.Summary.TotalUploadSpeed != 0 || snapPaused.Summary.TransferringCount != 0 {
		t.Fatalf("暂停后总速率与活跃数应立即归零，实际 speed=%d transferring=%d", snapPaused.Summary.TotalUploadSpeed, snapPaused.Summary.TransferringCount)
	}
	if snapPaused.StallWarning != "" {
		t.Fatalf("暂停状态下不应误报卡住告警，实际: %q", snapPaused.StallWarning)
	}
	if len(snapPaused.AssignedItems) != 1 || snapPaused.AssignedItems[0].TransferStage != "paused" {
		t.Fatalf("暂停后条目应标记为 paused，实际: %+v", snapPaused.AssignedItems)
	}

	// 2. 手动点「立即上传网盘」在无 pending 但有已暂停目录时应自动恢复
	manualRes := mgr.StartAutoUploadAssigned(context.Background(), 0, true)
	if manualRes.Status != "started" || manualRes.StartedDirs != 1 || startCalls != 1 {
		t.Fatalf("暂停后手动触发立即上传应自动恢复暂停目录，实际 res=%+v startCalls=%d", manualRes, startCalls)
	}

	// 3. 再次暂停后调用 ResumeAllSyncFolders 也能完整恢复
	_, _ = mgr.PauseAllSyncFolders(context.Background())
	resumedCnt, err := mgr.ResumeAllSyncFolders(context.Background())
	if err != nil || resumedCnt != 1 || startCalls != 2 {
		t.Fatalf("ResumeAllSyncFolders 应恢复已暂停目录，实际 resumed=%d startCalls=%d err=%v", resumedCnt, startCalls, err)
	}
	mgr.hub.refresh(context.Background(), true)
	snapResumed := mgr.hub.GetSnapshot()
	if len(snapResumed.AssignedItems) != 1 || snapResumed.AssignedItems[0].TransferStage == "paused" {
		t.Fatalf("恢复后条目不应停留在 paused，实际: %+v", snapResumed.AssignedItems)
	}
}

func TestManualRouteOverrideBypassesIntranetLease(t *testing.T) {
	hub := &mockIntranetLeaseHub{
		pgOnline:   true,
		holderID:   "other_node",
		holderHost: "PC-OTHER",
		holderIP:   "10.20.1.99",
	}

	st := openTestStore(t)
	mockDaemon := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"Code":0,"Message":"OK","Data":"running"}`))
	}))
	defer mockDaemon.Close()
	du, _ := url.Parse(mockDaemon.URL)
	dPort, _ := strconv.Atoi(du.Port())
	_, _ = st.UpdateNetdiskConfig(func(c *statsdb.NetdiskConfig) {
		c.DaemonHost = du.Hostname()
		c.DaemonPort = dPort
		c.AutoManage = false
		c.AutoLogin = false
	})

	mgr, err := NewManager(ManagerOptions{Store: st, StateDir: t.TempDir(), AutoStart: false})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		mgr.Cancel()
		if mgr.uploadProxy != nil {
			_ = mgr.uploadProxy.Close()
		}
	}()
	mgr.SetIntranetLeaseCoordinator(&mockLeaseClient{hub: hub, clientID: "self_node", hostname: "PC-SELF", localIP: "10.20.1.10"})

	// 1. 空闲态 + 他机占满 1G 槽位时，手动切换「内网 1G (hosts)」必须立即生效，不得被 PG 租约拦回 public
	cfg, applied, _, err := mgr.SwitchUploadRoute(context.Background(), "hosts", nil)
	if err != nil || !applied || cfg.UploadRouteMode != "hosts" {
		t.Fatalf("手动切内网 1G 失败: mode=%q applied=%v err=%v", cfg.UploadRouteMode, applied, err)
	}
	eff, leaseSt := mgr.IntranetLeaseSnapshot()
	if eff != "hosts" || leaseSt.FallbackPublic || mgr.uploadProxy.Mode() != "hosts" {
		t.Fatalf("手动切内网 1G 应立即生效 hosts，实际 eff=%s proxy=%s st=%+v", eff, mgr.uploadProxy.Mode(), leaseSt)
	}

	// 2. PG 离线/禁用时，开传或后台同步仍必须保持手动 hosts 不回落公网
	hub.pgOnline = false
	mgr.assignedMu.Lock()
	mgr.assigned["t1/ep1"] = &AssignedEpisodeItem{ID: "t1/ep1", Status: "uploading"}
	mgr.assignedMu.Unlock()
	_, _ = mgr.ApplyUploadRouteForUpload(context.Background())
	eff, leaseSt = mgr.IntranetLeaseSnapshot()
	if eff != "hosts" || leaseSt.FallbackPublic || mgr.uploadProxy.Mode() != "hosts" {
		t.Fatalf("PG 离线时手动内网 1G 不应回落公网，实际 eff=%s proxy=%s st=%+v", eff, mgr.uploadProxy.Mode(), leaseSt)
	}

	// 3. 切回 auto 后在 PG 在线且槽位空闲时自动抢占 1G，再手动切公网 2G 应立即释放 PG 槽位并切回 public
	hub.pgOnline = true
	hub.holderID = ""
	_, _, _, err = mgr.SwitchUploadRoute(context.Background(), "auto", nil)
	if err != nil {
		t.Fatalf("切回 auto 失败: %v", err)
	}
	if effAuto, stAuto := mgr.IntranetLeaseSnapshot(); effAuto != "hosts" || !stAuto.HeldBySelf || hub.holderID != "self_node" {
		t.Fatalf("切回 auto 上传中应抢占 PG 槽位，实际 eff=%s holder=%q st=%+v", effAuto, hub.holderID, stAuto)
	}

	cfgPub, appliedPub, _, err := mgr.SwitchUploadRoute(context.Background(), "public", nil)
	if err != nil || !appliedPub || cfgPub.UploadRouteMode != "public" {
		t.Fatalf("手动切公网 2G 失败: mode=%q applied=%v err=%v", cfgPub.UploadRouteMode, appliedPub, err)
	}
	if effPub, stPub := mgr.IntranetLeaseSnapshot(); effPub != "public" || stPub.HeldBySelf || mgr.uploadProxy.Mode() != "public" || hub.holderID != "" {
		t.Fatalf("手动切公网 2G 应立即生效并释放 PG 槽位，实际 eff=%s proxy=%s holder=%q st=%+v", effPub, mgr.uploadProxy.Mode(), hub.holderID, stPub)
	}
}

func TestUploadRouteProxyDropsActiveConnectTunnelsOnSwitch(t *testing.T) {
	// 启动本地回显 TCP 服务模拟内网目标端口
	echoLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer echoLn.Close()
	_, echoPort, _ := net.SplitHostPort(echoLn.Addr().String())

	go func() {
		for {
			c, aErr := echoLn.Accept()
			if aErr != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				_, _ = io.Copy(conn, conn)
			}(c)
		}
	}()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	mappings := []statsdb.NetdiskHostMapping{
		{IP: "127.0.0.1", Host: "oss.simiyun.cn"},
		{IP: "127.0.0.1", Host: "disk.simiyun.cn"},
	}
	proxy, err := NewUploadRouteProxy(ctx, "hosts", mappings)
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()
	proxy.dnsAddrs = nil
	proxy.dohURLs = nil

	// 验证子域名后缀匹配（bucket1.oss.simiyun.cn -> 127.0.0.1）与公网绕过 hosts 判断（含同主域兄弟子域）
	proxy.mu.RLock()
	subIP, subOK := proxy.lookupHostMappingLocked("bucket1.oss.simiyun.cn")
	bypassSub := proxy.shouldBypassLocalHostsLocked("bucket1.oss.simiyun.cn")
	bypassSibling := proxy.shouldBypassLocalHostsLocked("cdn.simiyun.cn")
	bypassOther := proxy.shouldBypassLocalHostsLocked("example.org")
	proxy.mu.RUnlock()
	if !subOK || subIP != "127.0.0.1" {
		t.Fatalf("子域名应匹配父域内网 Hosts 映射，实际 ok=%v ip=%q", subOK, subIP)
	}
	if !bypassSub || !bypassSibling || bypassOther {
		t.Fatalf("公网 DNS 绕过 hosts 匹配结果异常: sub=%v sibling=%v other=%v", bypassSub, bypassSibling, bypassOther)
	}

	// 经由代理建立一条 CONNECT 长连接隧道，验证收发正常
	rawConn, err := net.DialTimeout("tcp", proxy.addr, 2*time.Second)
	if err != nil {
		t.Fatalf("连接本地代理失败: %v", err)
	}
	defer rawConn.Close()

	target := net.JoinHostPort("bucket1.oss.simiyun.cn", echoPort)
	_, err = io.WriteString(rawConn, "CONNECT "+target+" HTTP/1.1\r\nHost: "+target+"\r\n\r\n")
	if err != nil {
		t.Fatal(err)
	}
	br := bufio.NewReader(rawConn)
	statusLine, err := br.ReadString('\n')
	if err != nil || !strings.Contains(statusLine, "200") {
		t.Fatalf("CONNECT 建连应返回 200，实际 line=%q err=%v", statusLine, err)
	}
	for {
		line, rErr := br.ReadString('\n')
		if rErr != nil {
			t.Fatal(rErr)
		}
		if line == "\r\n" {
			break
		}
	}

	if _, err := io.WriteString(rawConn, "ping\n"); err != nil {
		t.Fatal(err)
	}
	reply, err := br.ReadString('\n')
	if err != nil || reply != "ping\n" {
		t.Fatalf("CONNECT 隧道应正常转发数据，实际 reply=%q err=%v", reply, err)
	}

	// 热切换至 public 模式：必须主动断开旧 CONNECT 长连接隧道，避免上传继续复用旧出口
	closedCnt := proxy.UpdateRouting("public", mappings)
	if closedCnt != 1 {
		t.Fatalf("路由热切换应主动断开 1 条活跃 CONNECT 隧道，实际 closed=%d", closedCnt)
	}

	_ = rawConn.SetReadDeadline(time.Now().Add(1 * time.Second))
	buf := make([]byte, 16)
	if n, rErr := br.Read(buf); rErr == nil {
		t.Fatalf("旧 CONNECT 隧道应已被立即断开，却仍读取到 %d 字节", n)
	}
}

func TestHubSmoothUploadETAAndFinishClock(t *testing.T) {
	cli := NewDaemonClient("127.0.0.1", 63998, "")
	hub := NewHub(cli, nil, nil)

	const mb = int64(1024 * 1024)
	t0 := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)

	activeDir := FolderInfo{
		SyncMode:      1,
		LocalRootPath: `D:\data\taskA`,
		FolderStatus:  "transferring",
		IsTransferring: true,
		RunningInfo: RunningInfo{
			TotalSize:        1000 * mb,
			FinishedFileSize: 200 * mb,
		},
	}
	pausedDir := FolderInfo{
		SyncMode:      1,
		StoppedBy:     "user",
		LocalRootPath: `D:\data\taskPaused`,
		FolderStatus:  "stopped",
		RunningInfo: RunningInfo{
			TotalSize:        500 * mb,
			FinishedFileSize: 100 * mb,
		},
	}

	// 1. 刚起步收到 100 MB/s：剩余活跃字节 800 MB（忽略已暂停目录的 400 MB），ETA 应为 8 秒且预计完成时刻晚于 t0
	hub.mu.Lock()
	hub.liveFolders[normalizePathKey(activeDir.LocalRootPath)] = &liveFolderState{
		uploadSpeed:   100 * mb,
		totalBytes:    1000 * mb,
		finishedBytes: 200 * mb,
		updatedAt:     t0,
	}
	snap0 := hub.buildSnapshotLocked(t0, true, true, "running", []FolderInfo{activeDir, pausedDir}, FileListData{}, FileListData{}, FileListData{}, FileListData{})
	hub.mu.Unlock()

	if snap0.Summary.ETASeconds < 7.9 || snap0.Summary.ETASeconds > 8.1 {
		t.Fatalf("初始 ETA 应约为 8.0s（排除已暂停目录剩余字节），实际 %.2fs", snap0.Summary.ETASeconds)
	}
	if wantFinish := t0.Add(8 * time.Second).UnixMilli(); snap0.Summary.ETAFinishUnixMs != wantFinish {
		t.Fatalf("预计完成时间戳不匹配: got=%d want=%d", snap0.Summary.ETAFinishUnixMs, wantFinish)
	}

	// 2. 持续 10s 保持 100 MB/s 后，在第 12s 遇到文件切换短暂降速到 0 B/s：30s 平滑窗应维持有效平滑 ETA，不会瞬间归零
	t10 := t0.Add(10 * time.Second)
	t12 := t0.Add(12 * time.Second)
	hub.mu.Lock()
	hub.liveFolders[normalizePathKey(activeDir.LocalRootPath)].updatedAt = t10
	hub.liveFolders[normalizePathKey(activeDir.LocalRootPath)].finishedBytes = 400 * mb
	_ = hub.buildSnapshotLocked(t10, true, true, "running", []FolderInfo{activeDir}, FileListData{}, FileListData{}, FileListData{}, FileListData{})

	hub.liveFolders[normalizePathKey(activeDir.LocalRootPath)].uploadSpeed = 0
	hub.liveFolders[normalizePathKey(activeDir.LocalRootPath)].updatedAt = t12
	snapDip := hub.buildSnapshotLocked(t12, true, true, "running", []FolderInfo{activeDir}, FileListData{}, FileListData{}, FileListData{}, FileListData{})
	hub.mu.Unlock()

	if snapDip.Summary.ETASeconds <= 0 || snapDip.Summary.ETAFinishUnixMs <= t12.UnixMilli() {
		t.Fatalf("文件切换短暂 0 速率时平滑 ETA 不应归零: eta=%.2fs finish=%d", snapDip.Summary.ETASeconds, snapDip.Summary.ETAFinishUnixMs)
	}

	// 3. 全部暂停后 ETA 与历史平滑采样窗应立即归零
	t15 := t0.Add(15 * time.Second)
	hub.mu.Lock()
	snapPaused := hub.buildSnapshotLocked(t15, true, true, "running", []FolderInfo{pausedDir}, FileListData{}, FileListData{}, FileListData{}, FileListData{})
	sampleCountAfterPause := len(hub.etaSamples)
	hub.mu.Unlock()

	if snapPaused.Summary.ETASeconds != 0 || snapPaused.Summary.ETAFinishUnixMs != 0 || sampleCountAfterPause != 0 {
		t.Fatalf("暂停后应清零 ETA 并重置平滑采样窗: eta=%.2f finish=%d samples=%d", snapPaused.Summary.ETASeconds, snapPaused.Summary.ETAFinishUnixMs, sampleCountAfterPause)
	}
}



