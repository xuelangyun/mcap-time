package cloudpg

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"mcap-time/internal/mcap"
	"mcap-time/internal/qcmeta"
	"mcap-time/internal/statsdb"
)

func TestCloudPGOfflineGracefulDegradation(t *testing.T) {
	store, err := statsdb.Open(filepath.Join(t.TempDir(), "offline.db"))
	if err != nil {
		t.Fatalf("statsdb.Open 失败: %v", err)
	}
	defer store.Close()

	if _, err := store.SaveScanBatch(statsdb.SaveBatchRequest{
		ScanRelativePath: "rosbagdata",
		Episodes: []statsdb.EpisodeIngestRecord{
			{
				EpisodeID:         "20261224_160000_000_ep_offline",
				RelativePath:      "rosbagdata/data_original/PRT-100/20261224_160000_000_ep_offline",
				SourceBucket:      "data_original",
				TaskDir:           "PRT-100",
				OperateDate:       "2026-12-24",
				OperatorCode:      "op01",
				ScanStatus:        "ok",
				PrimaryTopic:      "/cam/left",
				PrimaryDurationNS: 25_000_000_000,
				QC:                qcmeta.EpisodeQCInfo{QCStatus: qcmeta.QCStatusPass},
			},
		},
	}); err != nil {
		t.Fatalf("SaveScanBatch 失败: %v", err)
	}

	mgr := NewManager(ManagerOptions{
		Store:      store,
		DSN:        "postgres://bad:bad@127.0.0.1:1/nope?sslmode=disable",
		AppVersion: "test-offline",
	})
	defer mgr.Close()

	status := mgr.StatusSnapshot()
	if status.Online {
		t.Fatalf("不可达 DSN 不应显示在线: %+v", status)
	}
	if status.PendingSyncCount < 1 {
		t.Fatalf("离线时应准确统计待同步积压条数 >= 1，实际 %d", status.PendingSyncCount)
	}
	if _, err := mgr.QuerySummary(context.Background(), statsdb.StatsFilter{}); !errors.Is(err, ErrCloudUnavailable) {
		t.Fatalf("离线查询应返回 ErrCloudUnavailable，实际: %v", err)
	}
}

func TestLiveSyncAntiDegradationAndQueries(t *testing.T) {
	if os.Getenv("MCAP_PG_VERIFY_LIVE") != "1" {
		t.Skip("设置 MCAP_PG_VERIFY_LIVE=1 时执行线上 PG 端到端防退化与查询验证")
	}

	const testEpID = "__test_mcap_time_anti_degrade_20261224__"
	ctx := context.Background()
	dsn := ResolveDSN("")

	// 清理测试残留，确保线上库始终保持干净
	cleanupPool, err := NewPool(ctx, dsn)
	if err != nil {
		t.Fatalf("连接线上 PG 失败: %v", err)
	}
	defer func() {
		_, _ = cleanupPool.Exec(ctx, `DELETE FROM mcap_episodes WHERE episode_id = $1`, testEpID)
		_, _ = cleanupPool.Exec(ctx, `DELETE FROM mcap_episode_status_logs WHERE episode_id = $1`, testEpID)
		_, _ = cleanupPool.Exec(ctx, `DELETE FROM mcap_upload_records WHERE episode_id = $1`, testEpID)
		cleanupPool.Close()
	}()
	_, _ = cleanupPool.Exec(ctx, `DELETE FROM mcap_episodes WHERE episode_id = $1`, testEpID)

	// 客户端 A：写入精确主视频扫描 + 已上传完成
	storeA, err := statsdb.Open(filepath.Join(t.TempDir(), "clientA.db"))
	if err != nil {
		t.Fatalf("Open storeA 失败: %v", err)
	}
	defer storeA.Close()

	if _, err := storeA.SaveScanBatch(statsdb.SaveBatchRequest{
		ScanRelativePath: "rosbagdata",
		Episodes: []statsdb.EpisodeIngestRecord{
			{
				EpisodeID:         testEpID,
				RelativePath:      "rosbagdata/data_original/PRT-999_site_001_op09/" + testEpID,
				SourceBucket:      "data_original",
				TaskDir:           "PRT-999_site_001_op09",
				TaskCode:          "PRT-999",
				OperateDate:       "2026-12-24",
				OperateTime:       "2026-12-24 16:30:00.000",
				OperatorCode:      "op09",
				OperatorSource:    "disk_schedule",
				ScanStatus:        "ok",
				PrimaryFinFile:    testEpID + ".FIN.mcap",
				PrimaryTopic:      "/camera/left/compressed",
				PrimaryDurationNS: 48_000_000_000,
				PrimaryFrameCount: 1440,
				VideoTopics: []mcap.TopicDuration{
					{Topic: "/camera/left/compressed", DurationNS: 48_000_000_000, FrameCount: 1440},
				},
				QC: qcmeta.EpisodeQCInfo{
					QCStatus:          qcmeta.QCStatusPass,
					Uploaded:          true,
					UploadID:          "up-exact-1",
					UploadPrefix:      "sup/PRT-999/" + testEpID,
					UploadCompletedAt: "2026-12-24T16:35:00Z",
				},
			},
		},
	}); err != nil {
		t.Fatalf("storeA SaveScanBatch 失败: %v", err)
	}

	mgrA := NewManager(ManagerOptions{
		Store:      storeA,
		DSN:        dsn,
		AppVersion: "test-verify",
		LiveTransferProvider: func() LiveTransferReport {
			return LiveTransferReport{
				Account: CloudAccountBrief{UserID: "u-test", Username: "qc_tester"},
			}
		},
	})
	defer mgrA.Close()

	stA := mgrA.SyncNow(ctx)
	if !stA.Online || stA.PendingSyncCount != 0 {
		t.Fatalf("客户端 A 同步失败: %+v", stA)
	}
	localDetailA, err := storeA.GetEpisodeDetail(testEpID)
	if err != nil || !localDetailA.PGSynced || localDetailA.PGSyncedAt == "" {
		t.Fatalf("客户端 A 同步后本地 SQLite 行级 pg_synced 标记未回写: err=%v detail=%+v", err, localDetailA)
	}

	// 客户端 B：未扫描粗略时长 + 未上传旧副本上报，不应冲掉精确主视频时长、排班人员与 uploaded=1
	storeB, err := statsdb.Open(filepath.Join(t.TempDir(), "clientB.db"))
	if err != nil {
		t.Fatalf("Open storeB 失败: %v", err)
	}
	defer storeB.Close()

	if err := storeB.SyncUploadLibraryBatch([]statsdb.UploadLibrarySyncItem{
		{
			EpisodeID:        testEpID,
			RelativePath:     "rosbagdata/data_original/PRT-999/" + testEpID,
			SourceBucket:     "data_original",
			TaskDir:          "PRT-999",
			GlobalDurationNS: 12_000_000_000,
			QCStatus:         "pass",
			Uploaded:         false,
			ValidationError:  "stale local error",
		},
	}); err != nil {
		t.Fatalf("storeB SyncUploadLibraryBatch 失败: %v", err)
	}

	mgrB := NewManager(ManagerOptions{
		Store:      storeB,
		DSN:        dsn,
		AppVersion: "test-verify",
	})
	defer mgrB.Close()

	stB := mgrB.SyncNow(ctx)
	if !stB.Online || stB.PendingSyncCount != 0 {
		t.Fatalf("客户端 B 同步失败: %+v", stB)
	}

	detail, err := mgrA.GetEpisodeDetail(ctx, testEpID)
	if err != nil {
		t.Fatalf("GetEpisodeDetail 失败: %v", err)
	}
	if detail.PrimaryTopic != "/camera/left/compressed" || detail.PrimaryDurationNS != 48_000_000_000 {
		t.Fatalf("防退化失败：精确主视频时长被粗略数据覆盖: topic=%s dur=%d", detail.PrimaryTopic, detail.PrimaryDurationNS)
	}
	if detail.OperatorCode != "op09" || !detail.Uploaded || detail.LiveStatus != "completed" || detail.FailureReason != "" {
		t.Fatalf("防退化失败：排班人员/已上传锁/错误清空异常: %+v", detail)
	}
	if len(detail.VideoTopics) != 1 {
		t.Fatalf("防退化失败：视频通道明细被清空: %+v", detail.VideoTopics)
	}

	// 验证云端 Excel 导出
	var xlsxBuf bytes.Buffer
	if err := mgrA.WriteStatsExcel(ctx, &xlsxBuf, statsdb.StatsFilter{Keyword: testEpID}); err != nil {
		t.Fatalf("云端 WriteStatsExcel 失败: %v", err)
	}
	if xlsxBuf.Len() == 0 {
		t.Fatalf("云端导出 Excel 为空")
	}
}

func TestGlobalSpeedResolutionAndFilterScope(t *testing.T) {
	if hasEpisodeLevelFilter(statsdb.StatsFilter{}) {
		t.Fatalf("空筛选不应判定为明细级筛选")
	}
	if hasEpisodeLevelFilter(statsdb.StatsFilter{ClientFilter: "node_abc", QCStatus: "all", Uploaded: "all"}) {
		t.Fatalf("仅按客户端筛选不应判定为明细级筛选")
	}
	for _, f := range []statsdb.StatsFilter{
		{DateFrom: "2026-12-24"},
		{OperatorCode: "op01"},
		{TaskCode: "PRT-100"},
		{QCStatus: "pass"},
		{ScanStatus: "ok"},
		{Uploaded: "uploading"},
		{Keyword: "ep"},
	} {
		if !hasEpisodeLevelFilter(f) {
			t.Fatalf("筛选 %+v 应判定为明细级筛选", f)
		}
	}

	// 1. 当前筛选范围内无正在上传任务时，无论全网节点速率多高都必须归零
	if got := resolveGlobalSpeedBPS(0, false, 80_000_000, 10_000_000); got != 0 {
		t.Fatalf("UploadingCount=0 时 GlobalSpeedBPS 必须为 0，实际 %v", got)
	}
	// 2. 无明细筛选（或仅按客户端筛选）优先采用节点实测总速率，为 0 时回退明细速率之和
	if got := resolveGlobalSpeedBPS(2, false, 80_000_000, 60_000_000); got != 80_000_000 {
		t.Fatalf("无明细筛选应优先取节点速率 80MB/s，实际 %v", got)
	}
	if got := resolveGlobalSpeedBPS(2, false, 0, 60_000_000); got != 60_000_000 {
		t.Fatalf("节点速率为 0 时应回退明细速率之和 60MB/s，实际 %v", got)
	}
	// 3. 存在明细级筛选时，严格采用命中筛选条件的明细速率之和，不被全网节点速率覆盖
	if got := resolveGlobalSpeedBPS(1, true, 80_000_000, 18_000_000); got != 18_000_000 {
		t.Fatalf("明细级筛选应取命中明细速率 18MB/s，实际 %v", got)
	}
}

func TestLiveGlobalSpeedWindowAndFiltering(t *testing.T) {
	if os.Getenv("MCAP_PG_VERIFY_LIVE") != "1" {
		t.Skip("设置 MCAP_PG_VERIFY_LIVE=1 时执行线上 PG 实时总速度窗口与筛选校验")
	}

	const (
		testClientID = "__test_client_speed_20261225__"
		testEpID     = "__test_ep_speed_20261225__"
		testTaskCode = "__PRT_SPEED_TEST__"
	)
	ctx := context.Background()
	dsn := ResolveDSN("")

	pool, err := NewPool(ctx, dsn)
	if err != nil {
		t.Fatalf("连接线上 PG 失败: %v", err)
	}
	defer func() {
		_, _ = pool.Exec(ctx, `DELETE FROM mcap_episodes WHERE episode_id = $1`, testEpID)
		_, _ = pool.Exec(ctx, `DELETE FROM mcap_client_nodes WHERE client_id = $1`, testClientID)
		pool.Close()
	}()
	if err := EnsureSchema(ctx, pool); err != nil {
		t.Fatalf("EnsureSchema 失败: %v", err)
	}
	_, _ = pool.Exec(ctx, `DELETE FROM mcap_episodes WHERE episode_id = $1`, testEpID)
	_, _ = pool.Exec(ctx, `DELETE FROM mcap_client_nodes WHERE client_id = $1`, testClientID)

	_, err = pool.Exec(ctx, `
		INSERT INTO mcap_client_nodes (
			client_id, hostname, local_ip, os_name, app_version,
			upload_user_id, upload_username, supplier, supplier_abbr,
			active_uploads, queued_uploads, total_speed_bps,
			last_heartbeat_at, first_seen_at, updated_at
		) VALUES (
			$1, 'test-speed-host', '127.0.0.1', 'windows', 'test',
			'u-spd', 'speed_tester', '', '',
			1, 0, 50000000,
			NOW(), NOW(), NOW()
		)
	`, testClientID)
	if err != nil {
		t.Fatalf("写入测试节点失败: %v", err)
	}
	_, err = pool.Exec(ctx, `
		INSERT INTO mcap_episodes (
			episode_id, task_dir, task_code, operate_date, operator_code,
			qc_status, uploaded, live_status, upload_progress, upload_speed_bps,
			source_client_id, source_hostname, source_local_ip, source_upload_username,
			live_updated_at, first_seen_at, last_seen_at
		) VALUES (
			$1, $2, $2, '2026-12-25', 'op_spd',
			'pass', 0, 'uploading', 0.5, 22000000,
			$3, 'test-speed-host', '127.0.0.1', 'speed_tester',
			NOW(), NOW(), NOW()
		)
	`, testEpID, testTaskCode, testClientID)
	if err != nil {
		t.Fatalf("写入测试在途记录失败: %v", err)
	}

	mgr := &Manager{pool: pool, online: true, schemaReady: true}

	// 1. 仅按测试客户端筛选（无明细级筛选）：应返回该节点 30 秒内实测总速率 50MB/s
	sumClient, err := mgr.QuerySummary(ctx, statsdb.StatsFilter{ClientFilter: testClientID})
	if err != nil {
		t.Fatalf("QuerySummary(client) 失败: %v", err)
	}
	if sumClient.KPI.UploadingCount != 1 || sumClient.KPI.GlobalSpeedBPS != 50000000 {
		t.Fatalf("按客户端筛选应取节点总速率 50000000，实际: uploading=%d speed=%v", sumClient.KPI.UploadingCount, sumClient.KPI.GlobalSpeedBPS)
	}

	// 2. 按命中任务号筛选（明细级筛选）：应返回明细速率 22MB/s，而非节点总速率 50MB/s
	sumTask, err := mgr.QuerySummary(ctx, statsdb.StatsFilter{TaskCode: testTaskCode})
	if err != nil {
		t.Fatalf("QuerySummary(task) 失败: %v", err)
	}
	if sumTask.KPI.UploadingCount != 1 || sumTask.KPI.GlobalSpeedBPS != 22000000 {
		t.Fatalf("按任务筛选应取命中明细速率 22000000，实际: uploading=%d speed=%v", sumTask.KPI.UploadingCount, sumTask.KPI.GlobalSpeedBPS)
	}

	// 3. 按不匹配任务号筛选（UploadingCount=0）：总速率必须为 0
	sumNone, err := mgr.QuerySummary(ctx, statsdb.StatsFilter{TaskCode: "__NON_EXISTENT_TASK_SPEED__"})
	if err != nil {
		t.Fatalf("QuerySummary(none) 失败: %v", err)
	}
	if sumNone.KPI.UploadingCount != 0 || sumNone.KPI.GlobalSpeedBPS != 0 {
		t.Fatalf("无命中在途任务时 GlobalSpeedBPS 必须为 0，实际: uploading=%d speed=%v", sumNone.KPI.UploadingCount, sumNone.KPI.GlobalSpeedBPS)
	}

	// 4. 节点心跳回拨至 35 秒前（超过 30 秒速率窗口但仍在 45 秒在线窗口内）：节点速率不再计入，回退明细速率或归零
	if _, err := pool.Exec(ctx, `
		UPDATE mcap_client_nodes
		SET last_heartbeat_at = NOW() - INTERVAL '35 seconds'
		WHERE client_id = $1
	`, testClientID); err != nil {
		t.Fatalf("更新节点心跳失败: %v", err)
	}
	if _, err := pool.Exec(ctx, `
		UPDATE mcap_episodes
		SET live_updated_at = NOW() - INTERVAL '35 seconds'
		WHERE episode_id = $1
	`, testEpID); err != nil {
		t.Fatalf("更新明细心跳失败: %v", err)
	}
	sumStale, err := mgr.QuerySummary(ctx, statsdb.StatsFilter{ClientFilter: testClientID})
	if err != nil {
		t.Fatalf("QuerySummary(stale) 失败: %v", err)
	}
	if sumStale.KPI.UploadingCount != 0 || sumStale.KPI.OfflineCount != 1 || sumStale.KPI.GlobalSpeedBPS != 0 {
		t.Fatalf("超时 35 秒后应转为 offline 且 GlobalSpeedBPS=0，实际: uploading=%d offline=%d speed=%v",
			sumStale.KPI.UploadingCount, sumStale.KPI.OfflineCount, sumStale.KPI.GlobalSpeedBPS)
	}
}

func TestLiveHeartbeatLargeByteCounts(t *testing.T) {
	if os.Getenv("MCAP_PG_VERIFY_LIVE") != "1" {
		t.Skip("设置 MCAP_PG_VERIFY_LIVE=1 时执行线上 PG 大于 2GiB 在途进度上报校验")
	}

	const (
		testClientID         = "__test_client_large_bytes_20261230__"
		testEpID             = "__test_ep_large_bytes_20261230__"
		wantTransferredBytes = int64(3_109_944_080)
		wantTotalBytes       = int64(5_109_944_080)
	)
	ctx := context.Background()
	dsn := ResolveDSN("")

	pool, err := NewPool(ctx, dsn)
	if err != nil {
		t.Fatalf("连接线上 PG 失败: %v", err)
	}
	defer func() {
		_, _ = pool.Exec(ctx, `DELETE FROM mcap_episodes WHERE episode_id = $1`, testEpID)
		_, _ = pool.Exec(ctx, `DELETE FROM mcap_client_nodes WHERE client_id = $1`, testClientID)
		pool.Close()
	}()
	if err := EnsureSchema(ctx, pool); err != nil {
		t.Fatalf("EnsureSchema 失败: %v", err)
	}
	_, _ = pool.Exec(ctx, `DELETE FROM mcap_episodes WHERE episode_id = $1`, testEpID)
	_, _ = pool.Exec(ctx, `DELETE FROM mcap_client_nodes WHERE client_id = $1`, testClientID)

	_, err = pool.Exec(ctx, `
		INSERT INTO mcap_episodes (
			episode_id, task_dir, task_code, operate_date, operator_code,
			qc_status, uploaded, live_status,
			live_updated_at, first_seen_at, last_seen_at
		) VALUES (
			$1, 'PRT-LARGE', 'PRT-LARGE', '2026-12-30', 'op_large',
			'pass', 0, 'queued',
			NOW(), NOW(), NOW()
		)
	`, testEpID)
	if err != nil {
		t.Fatalf("写入测试 episode 失败: %v", err)
	}

	mgr := &Manager{
		identity: ClientNodeIdentity{
			ClientID:   testClientID,
			Hostname:   "test-large-host",
			LocalIP:    "127.0.0.1",
			OSName:     "windows",
			AppVersion: "test-large",
		},
	}
	report := LiveTransferReport{
		Account:       CloudAccountBrief{UserID: "u-large", Username: "large_tester"},
		ActiveUploads: 1,
		TotalSpeedBPS: 45_678_901.5,
		Items: []LiveTransferItem{
			{
				EpisodeID:           testEpID,
				Status:              "uploading",
				Progress:            0.6086,
				TransferredBytes:    wantTransferredBytes,
				TotalBytes:          wantTotalBytes,
				SpeedBytesPerSecond: 45_678_901.5,
				CurrentFile:         "large.FIN.mcap",
			},
		},
	}
	if err := mgr.pushHeartbeatAndLiveProgress(ctx, pool, report); err != nil {
		t.Fatalf("pushHeartbeatAndLiveProgress(>2GiB) 失败: %v", err)
	}

	var gotTransferred, gotTotal int64
	var gotProgress, gotSpeed float64
	if err := pool.QueryRow(ctx, `
		SELECT transferred_bytes, upload_total_bytes, upload_progress, upload_speed_bps
		FROM mcap_episodes
		WHERE episode_id = $1
	`, testEpID).Scan(&gotTransferred, &gotTotal, &gotProgress, &gotSpeed); err != nil {
		t.Fatalf("回查测试 episode 失败: %v", err)
	}
	if gotTransferred != wantTransferredBytes || gotTotal != wantTotalBytes {
		t.Fatalf("字节数回查不匹配: got=(%d, %d) want=(%d, %d)",
			gotTransferred, gotTotal, wantTransferredBytes, wantTotalBytes)
	}
	if gotProgress <= 0.6 || gotSpeed <= 45_000_000 {
		t.Fatalf("进度/速度回查异常: progress=%v speed=%v", gotProgress, gotSpeed)
	}
}
