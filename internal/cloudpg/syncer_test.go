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
