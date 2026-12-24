package statsdb

import (
	"bytes"
	"database/sql"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/xuri/excelize/v2"

	"mcap-time/internal/mcap"
	"mcap-time/internal/qcmeta"
)

func TestCloudSyncLosslessMigrationAndWatermarks(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "legacy_v3.db")

	// 1. 构造不含云同步新增列的旧版 v3 数据库（保留 schema_meta='3'）
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("sql.Open 失败: %v", err)
	}
	_, err = rawDB.Exec(`
		CREATE TABLE schema_meta (
			key TEXT PRIMARY KEY,
			value TEXT NOT NULL DEFAULT '',
			updated_at TEXT NOT NULL
		);
		INSERT INTO schema_meta (key, value, updated_at) VALUES ('schema_version', '3', '2026-12-20T00:00:00Z');
		CREATE TABLE episodes (
			episode_id TEXT PRIMARY KEY,
			relative_path TEXT NOT NULL DEFAULT '',
			source_bucket TEXT NOT NULL DEFAULT '',
			task_dir TEXT NOT NULL DEFAULT '',
			task_code TEXT NOT NULL DEFAULT '',
			site_code TEXT NOT NULL DEFAULT '',
			dir_operator_suffix TEXT NOT NULL DEFAULT '',
			operate_time TEXT NOT NULL DEFAULT '',
			operate_unix_ns INTEGER NOT NULL DEFAULT 0,
			operate_date TEXT NOT NULL DEFAULT '',
			operate_time_source TEXT NOT NULL DEFAULT '',
			operator_code TEXT NOT NULL DEFAULT '',
			operator_source TEXT NOT NULL DEFAULT '',
			matched_schedule_rule TEXT NOT NULL DEFAULT '',
			schedule_warning TEXT NOT NULL DEFAULT '',
			scan_status TEXT NOT NULL DEFAULT '',
			scan_error TEXT NOT NULL DEFAULT '',
			primary_fin_file TEXT NOT NULL DEFAULT '',
			fin_file_size INTEGER NOT NULL DEFAULT 0,
			fin_mtime_ns INTEGER NOT NULL DEFAULT 0,
			primary_topic TEXT NOT NULL DEFAULT '',
			primary_duration_ns INTEGER NOT NULL DEFAULT 0,
			primary_frame_count INTEGER NOT NULL DEFAULT 0,
			global_start_ns INTEGER NOT NULL DEFAULT 0,
			global_end_ns INTEGER NOT NULL DEFAULT 0,
			global_duration_ns INTEGER NOT NULL DEFAULT 0,
			total_messages INTEGER NOT NULL DEFAULT 0,
			video_topic_count INTEGER NOT NULL DEFAULT 0,
			qc_status TEXT NOT NULL DEFAULT 'pending',
			qc_status_source TEXT NOT NULL DEFAULT '',
			has_pass_marker INTEGER NOT NULL DEFAULT 0,
			has_fail_marker INTEGER NOT NULL DEFAULT 0,
			marker_warning TEXT NOT NULL DEFAULT '',
			has_qc_record INTEGER NOT NULL DEFAULT 0,
			has_meta_json INTEGER NOT NULL DEFAULT 0,
			has_meta_before_qc INTEGER NOT NULL DEFAULT 0,
			has_metadata_yaml INTEGER NOT NULL DEFAULT 0,
			has_upload_receipt INTEGER NOT NULL DEFAULT 0,
			uploaded INTEGER NOT NULL DEFAULT 0,
			inspector_id TEXT NOT NULL DEFAULT '',
			inspector_username TEXT NOT NULL DEFAULT '',
			inspector_supplier TEXT NOT NULL DEFAULT '',
			collector_id TEXT NOT NULL DEFAULT '',
			collector_username TEXT NOT NULL DEFAULT '',
			collector_supplier TEXT NOT NULL DEFAULT '',
			inspection_started_at TEXT NOT NULL DEFAULT '',
			inspection_updated_at TEXT NOT NULL DEFAULT '',
			inspection_ended_at TEXT NOT NULL DEFAULT '',
			qc_start_time_unix TEXT NOT NULL DEFAULT '',
			qc_end_time_unix TEXT NOT NULL DEFAULT '',
			qc_start_time_ns TEXT NOT NULL DEFAULT '',
			qc_end_time_ns TEXT NOT NULL DEFAULT '',
			qc_duration_seconds REAL NOT NULL DEFAULT 0,
			qc_timing_source TEXT NOT NULL DEFAULT '',
			meta_task_id TEXT NOT NULL DEFAULT '',
			task_name TEXT NOT NULL DEFAULT '',
			environment_id TEXT NOT NULL DEFAULT '',
			scene_name TEXT NOT NULL DEFAULT '',
			meta_operator_id TEXT NOT NULL DEFAULT '',
			source_recording_id TEXT NOT NULL DEFAULT '',
			device_sn TEXT NOT NULL DEFAULT '',
			robot_id TEXT NOT NULL DEFAULT '',
			robot_model TEXT NOT NULL DEFAULT '',
			device_kit_id TEXT NOT NULL DEFAULT '',
			software_baseline TEXT NOT NULL DEFAULT '',
			sop_version TEXT NOT NULL DEFAULT '',
			task_list_version TEXT NOT NULL DEFAULT '',
			city TEXT NOT NULL DEFAULT '',
			state_province TEXT NOT NULL DEFAULT '',
			country TEXT NOT NULL DEFAULT '',
			upload_status TEXT NOT NULL DEFAULT '',
			upload_id TEXT NOT NULL DEFAULT '',
			upload_prefix TEXT NOT NULL DEFAULT '',
			upload_completed_at TEXT NOT NULL DEFAULT '',
			last_scan_run_id INTEGER NOT NULL DEFAULT 0,
			first_seen_at TEXT NOT NULL,
			last_seen_at TEXT NOT NULL
		);
		INSERT INTO episodes (episode_id, operator_code, scan_status, scan_error, uploaded, first_seen_at, last_seen_at)
		VALUES
			('ep-old-1', 'op01', 'ok', '', 1, '2026-12-20T00:00:00Z', '2026-12-20T00:00:00Z'),
			('ep-old-2', 'op02', 'invalid_mcap', 'corrupt footer', 0, '2026-12-20T00:00:00Z', '2026-12-20T00:00:00Z');
		CREATE TABLE upload_records (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			source_id TEXT NOT NULL DEFAULT '',
			episode_id TEXT NOT NULL,
			task_dir TEXT NOT NULL DEFAULT '',
			user_id TEXT NOT NULL DEFAULT '',
			upload_id TEXT NOT NULL DEFAULT '',
			review_id TEXT NOT NULL DEFAULT '',
			bucket TEXT NOT NULL DEFAULT '',
			region TEXT NOT NULL DEFAULT '',
			endpoint TEXT NOT NULL DEFAULT '',
			prefix TEXT NOT NULL DEFAULT '',
			status TEXT NOT NULL DEFAULT '',
			resumed INTEGER NOT NULL DEFAULT 0,
			file_count INTEGER NOT NULL DEFAULT 0,
			total_bytes INTEGER NOT NULL DEFAULT 0,
			duration_seconds REAL NOT NULL DEFAULT 0,
			elapsed_ms INTEGER NOT NULL DEFAULT 0,
			meta_json TEXT NOT NULL DEFAULT '',
			qc_record_json TEXT NOT NULL DEFAULT '',
			manifest_json TEXT NOT NULL DEFAULT '',
			receipt_json TEXT NOT NULL DEFAULT '',
			error_message TEXT NOT NULL DEFAULT '',
			started_at TEXT NOT NULL DEFAULT '',
			completed_at TEXT NOT NULL DEFAULT '',
			updated_at TEXT NOT NULL
		);
		INSERT INTO upload_records (source_id, episode_id, upload_id, status, updated_at)
		VALUES ('PRT-1/ep-old-1', 'ep-old-1', 'up-old-1', 'completed', '2026-12-20T00:00:00Z');
	`)
	if err != nil {
		t.Fatalf("构造旧版 v3 库失败: %v", err)
	}
	_ = rawDB.Close()

	// 2. 通过 Open 无损升级，不应触发旧库备份重建，且应补齐列并生成唯一递增 sync_seq
	store, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open 升级旧版 v3 库失败: %v", err)
	}
	defer store.Close()

	bundles, err := store.LoadUnsyncedEpisodes(0, 10)
	if err != nil || len(bundles) != 2 {
		t.Fatalf("期望加载 2 条存量数据，实际 err=%v len=%d", err, len(bundles))
	}
	if bundles[0].SyncSeq <= 0 || bundles[1].SyncSeq <= bundles[0].SyncSeq {
		t.Fatalf("存量 sync_seq 应唯一递增，实际: %d, %d", bundles[0].SyncSeq, bundles[1].SyncSeq)
	}
	if bundles[0].LiveStatus != "completed" || bundles[0].FailureReason != "" {
		t.Fatalf("已上传存量条目应初始化为 completed: %+v", bundles[0])
	}
	if bundles[1].LiveStatus != "error" || bundles[1].FailureStage != "scan" || bundles[1].FailureReason != "corrupt footer" {
		t.Fatalf("扫描异常存量条目应初始化为 scan 阶段失败: %+v", bundles[1])
	}

	recs, err := store.LoadUnsyncedUploadRecords(0, 10)
	if err != nil || len(recs) != 1 || recs[0].SyncSeq <= bundles[1].SyncSeq {
		t.Fatalf("存量 upload_records 同步序号异常: err=%v recs=%+v", err, recs)
	}

	pending, err := store.CountPendingSync()
	if err != nil || pending != 3 {
		t.Fatalf("期望待同步总条数为 3，实际 pending=%d err=%v", pending, err)
	}

	// 3. 推进水位后待同步计数归零
	_ = store.SetMetaValue(MetaKeySyncedEpisodeSeq, "2")
	_ = store.SetMetaValue(MetaKeySyncedUploadRecordSeq, "3")
	pending, err = store.CountPendingSync()
	if err != nil || pending != 0 {
		t.Fatalf("推进水位后期望待同步为 0，实际 pending=%d err=%v", pending, err)
	}
}

func TestCloudSyncLifecycleFailuresAndAutoClear(t *testing.T) {
	store, err := Open(filepath.Join(t.TempDir(), "lifecycle.db"))
	if err != nil {
		t.Fatalf("Open 失败: %v", err)
	}
	defer store.Close()

	var dirtyHits atomic.Int32
	store.SetOnSyncDirty(func() {
		dirtyHits.Add(1)
	})

	const epID = "20261224_140000_000_ep_life"
	// 1. 扫描异常入库 -> 记录 scan 阶段失败
	if _, err := store.SaveScanBatch(SaveBatchRequest{
		ScanRelativePath: "rosbagdata",
		Episodes: []EpisodeIngestRecord{
			{
				EpisodeID:    epID,
				RelativePath: "rosbagdata/data_original/PRT-600_site_001_op08/" + epID,
				SourceBucket: "data_original",
				TaskDir:      "PRT-600_site_001_op08",
				TaskCode:     "PRT-600",
				OperateDate:  "2026-12-24",
				OperatorCode: "op08",
				ScanStatus:   "invalid_mcap",
				ScanError:    "EOF reading footer",
				QC:           qcmeta.EpisodeQCInfo{QCStatus: qcmeta.QCStatusPending},
			},
		},
	}); err != nil {
		t.Fatalf("SaveScanBatch(error) 失败: %v", err)
	}
	d, err := store.GetEpisodeDetail(epID)
	if err != nil || d.FailureStage != "scan" || d.FailureReason != "EOF reading footer" || d.LiveStatus != "error" {
		t.Fatalf("扫描异常未正确记录失败原因: err=%v detail=%+v", err, d)
	}

	// 2. 原地修复文件后重扫通过 -> 自动清空 scan 阶段失败原因并写入精确主视频时长
	if _, err := store.SaveScanBatch(SaveBatchRequest{
		ScanRelativePath: "rosbagdata",
		Episodes: []EpisodeIngestRecord{
			{
				EpisodeID:         epID,
				RelativePath:      "rosbagdata/data_original/PRT-600_site_001_op08/" + epID,
				SourceBucket:      "data_original",
				TaskDir:           "PRT-600_site_001_op08",
				TaskCode:          "PRT-600",
				OperateDate:       "2026-12-24",
				OperatorCode:      "op08",
				ScanStatus:        "ok",
				PrimaryFinFile:    epID + ".FIN.mcap",
				PrimaryTopic:      "/cam/left/compressed",
				PrimaryDurationNS: 50_000_000_000,
				VideoTopics: []mcap.TopicDuration{
					{Topic: "/cam/left/compressed", DurationNS: 50_000_000_000, FrameCount: 1500},
				},
				QC: qcmeta.EpisodeQCInfo{QCStatus: qcmeta.QCStatusPending},
			},
		},
	}); err != nil {
		t.Fatalf("SaveScanBatch(ok) 失败: %v", err)
	}
	d, err = store.GetEpisodeDetail(epID)
	if err != nil || d.FailureStage != "" || d.FailureReason != "" || d.LiveStatus != "idle" {
		t.Fatalf("修复重扫通过后应自动清空失败原因: err=%v detail=%+v", err, d)
	}

	// 3. 上传目录校验异常 -> 记录 validate 失败，保留精确主视频时长；修复后自动清空
	if err := store.SyncUploadLibraryBatch([]UploadLibrarySyncItem{
		{
			EpisodeID:        epID,
			TaskDir:          "PRT-600_site_001_op08",
			GlobalDurationNS: 49_000_000_000,
			QCStatus:         "pending",
			ValidationError:  "缺少唯一 FIN.mcap",
		},
	}); err != nil {
		t.Fatalf("SyncUploadLibraryBatch(err) 失败: %v", err)
	}
	d, err = store.GetEpisodeDetail(epID)
	if err != nil || d.FailureStage != "validate" || d.FailureReason != "缺少唯一 FIN.mcap" || d.PrimaryDurationNS != 50_000_000_000 {
		t.Fatalf("目录校验异常状态或精确时长异常: err=%v detail=%+v", err, d)
	}
	if err := store.SyncUploadLibraryBatch([]UploadLibrarySyncItem{
		{
			EpisodeID: epID,
			TaskDir:   "PRT-600_site_001_op08",
			QCStatus:  "pending",
		},
	}); err != nil {
		t.Fatalf("SyncUploadLibraryBatch(clear) 失败: %v", err)
	}
	d, _ = store.GetEpisodeDetail(epID)
	if d.FailureStage != "" || d.FailureReason != "" || d.LiveStatus != "idle" {
		t.Fatalf("修复目录校验后应自动清空失败原因: %+v", d)
	}

	// 4. 手动质检同步报错 -> 记录 review_sync 失败；同步成功后清空
	if err := store.SyncManualReviewState(ManualReviewSyncRequest{
		EpisodeID:       epID,
		QCStatus:        "pass",
		ReviewSyncError: "REVIEW_UPLOAD_LOCKED",
	}); err != nil {
		t.Fatalf("SyncManualReviewState(err) 失败: %v", err)
	}
	d, _ = store.GetEpisodeDetail(epID)
	if d.FailureStage != "review_sync" || d.FailureReason != "REVIEW_UPLOAD_LOCKED" {
		t.Fatalf("质检同步报错未落库: %+v", d)
	}
	if err := store.SyncManualReviewState(ManualReviewSyncRequest{
		EpisodeID:           epID,
		QCStatus:            "pass",
		ClearReviewSyncFail: true,
	}); err != nil {
		t.Fatalf("SyncManualReviewState(clear) 失败: %v", err)
	}
	d, _ = store.GetEpisodeDetail(epID)
	if d.FailureStage != "" || d.FailureReason != "" {
		t.Fatalf("质检同步成功后应清空 review_sync 错误: %+v", d)
	}

	// 5. 上传报错 -> 记录 upload 失败；重新进入 uploading 自动清空；completed 锁定 uploaded=1
	if err := store.UpdateEpisodeLiveUploadState(LiveUploadStateUpdate{
		EpisodeID:    epID,
		LiveStatus:   "error",
		ErrorMessage: "OSS 503 timeout",
	}); err != nil {
		t.Fatalf("UpdateEpisodeLiveUploadState(error) 失败: %v", err)
	}
	summary, err := store.QuerySummary(StatsFilter{})
	if err != nil || summary.KPI.FailedCount != 1 {
		t.Fatalf("失败计数应为 1，实际: err=%v kpi=%+v", err, summary.KPI)
	}
	if err := store.UpdateEpisodeLiveUploadState(LiveUploadStateUpdate{
		EpisodeID:        epID,
		LiveStatus:       "uploading",
		UploadProgress:   0.45,
		TransferredBytes: 450,
		UploadTotalBytes: 1000,
		UploadSpeedBPS:   1024 * 1024,
	}); err != nil {
		t.Fatalf("UpdateEpisodeLiveUploadState(uploading) 失败: %v", err)
	}
	d, _ = store.GetEpisodeDetail(epID)
	if d.LiveStatus != "uploading" || d.FailureStage != "" || d.FailureReason != "" {
		t.Fatalf("重新开传应清空 upload 失败原因: %+v", d)
	}
	if err := store.UpdateEpisodeLiveUploadState(LiveUploadStateUpdate{
		EpisodeID:  epID,
		LiveStatus: "completed",
		UploadID:   "up-done-1",
	}); err != nil {
		t.Fatalf("UpdateEpisodeLiveUploadState(completed) 失败: %v", err)
	}
	// 滞后的 error 事件不得回退已上传记录
	if err := store.UpdateEpisodeLiveUploadState(LiveUploadStateUpdate{
		EpisodeID:    epID,
		LiveStatus:   "error",
		ErrorMessage: "stale error",
	}); err != nil {
		t.Fatalf("UpdateEpisodeLiveUploadState(stale) 失败: %v", err)
	}
	d, _ = store.GetEpisodeDetail(epID)
	if !d.Uploaded || d.LiveStatus != "completed" || d.FailureReason != "" {
		t.Fatalf("已完成上传的记录不应被滞后事件覆盖: %+v", d)
	}
	if dirtyHits.Load() == 0 {
		t.Fatalf("本地写入应触发 onSyncDirty 回调")
	}
}

func TestWriteCloudExcelReportColumnsAndForbiddenHeaders(t *testing.T) {
	var buf bytes.Buffer
	err := WriteExcelReport(&buf, ExcelReportData{
		Operators: []OperatorSummaryRow{
			{OperatorCode: "op01", TotalCount: 1, TotalDurationNS: 60_000_000_000, PassCount: 1, PassDurationNS: 60_000_000_000},
		},
		DailyRows: []DailyOperatorRow{
			{OperatorCode: "op01", OperateDate: "2026-12-24", TotalCount: 1, TotalDurationNS: 60_000_000_000, PassCount: 1, PassDurationNS: 60_000_000_000},
		},
		Episodes: []ExcelEpisodeRow{
			{
				EpisodeID:           "20261224_150000_000_ep_xl",
				TaskDir:             "PRT-700_site_001_op01",
				OperateTime:         "2026-12-24 15:00:00.000",
				OperateDate:         "2026-12-24",
				OperatorCode:        "op01",
				QCStatus:            "pass",
				PrimaryTopic:        "/cam/left",
				PrimaryDurationNS:   60_000_000_000,
				LiveStatus:          "uploading",
				UploadProgress:      0.65,
				UploadSpeedBPS:      42 * 1024 * 1024,
				FailureReason:       "",
				SourceClientDisplay: "DESKTOP-01 (10.20.1.15 · qc1)",
			},
		},
		IncludeCloudColumns: true,
	})
	if err != nil {
		t.Fatalf("WriteExcelReport(cloud) 失败: %v", err)
	}

	f, err := excelize.OpenReader(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatalf("OpenReader 失败: %v", err)
	}
	defer f.Close()

	rows, err := f.GetRows(sheetEpisodes)
	if err != nil || len(rows) < 2 {
		t.Fatalf("读取数据明细失败: err=%v rows=%d", err, len(rows))
	}
	if len(rows[0]) != 41 {
		t.Fatalf("云端导出明细应包含 41 列，实际 %d: %v", len(rows[0]), rows[0])
	}
	forbidden := []string{"相对路径", "来源桶", "时间来源", "归属来源"}
	for _, h := range rows[0] {
		for _, bad := range forbidden {
			if strings.Contains(h, bad) {
				t.Fatalf("云端导出表头命中禁用词 %q: %q", bad, h)
			}
		}
	}
	if rows[0][36] != "实时上传状态" || rows[0][40] != "来源客户端" {
		t.Fatalf("云端扩展列表头异常: %v", rows[0][36:])
	}
}
