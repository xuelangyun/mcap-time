package statsdb

import (
	"archive/zip"
	"bytes"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/xuri/excelize/v2"

	"mcap-time/internal/mcap"
	"mcap-time/internal/qcmeta"
	"mcap-time/internal/schedule"
)

func TestStoreIngestCacheQueryAndExport(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test.db")
	store, err := Open(dbPath)
	if err != nil {
		t.Fatalf("打开数据库失败: %v", err)
	}
	defer store.Close()

	// 1. 排班读写测试
	if err := store.ReplaceSchedules([]schedule.Rule{
		{OperatorCode: "op01", StartMinute: 480, EndMinute: 720, StartText: "08:00", EndText: "12:00", Source: "import"},
	}); err != nil {
		t.Fatalf("保存排班失败: %v", err)
	}
	rules, err := store.ListSchedules()
	if err != nil || len(rules) != 1 || rules[0].OperatorCode != "op01" {
		t.Fatalf("读取排班失败: len=%d, err=%v", len(rules), err)
	}

	// 2. 批量入库测试
	ep1 := EpisodeIngestRecord{
		EpisodeID:         "20261209_095538_942_aaa",
		RelativePath:      "rosbagdata/data_original/PRT-544_site_001_op02/20261209_095538_942_aaa",
		SourceBucket:      "data_original",
		TaskDir:           "PRT-544_site_001_op02",
		TaskCode:          "PRT-544",
		SiteCode:          "site_001",
		DirOperatorSuffix: "op02",
		OperateTime:       "2026-12-09 09:55:38.942",
		OperateUnixNS:     1796781338942000000,
		OperateDate:       "2026-12-09",
		OperateTimeSource: "folder_name",
		OperatorCode:      "op01",
		OperatorSource:    "dir_suffix",
		ScheduleWarning:   "操作时间 2026-12-09 09:57:41 未落入排班范围",
		ScanStatus:        "ok",
		FinFiles:          []string{"a.FIN.mcap"},
		PrimaryFinFile:    "a.FIN.mcap",
		FinFileSize:       1024,
		FinMtimeNS:        1796781427000000000,
		PrimaryTopic:      "/cam/video",
		PrimaryDurationNS: 60_000_000_000,
		PrimaryFrameCount: 1800,
		GlobalStartNS:     1796781338000000000,
		GlobalEndNS:       1796781427000000000,
		GlobalDurationNS:  89_000_000_000,
		TotalMessages:     5000,
		VideoTopics: []mcap.TopicDuration{
			{ChannelID: 1, Topic: "/cam/video", SchemaName: "foxglove.CompressedVideo", FirstFrameNS: 100, EndFrameNS: 60_000_000_100, DurationNS: 60_000_000_000, FrameCount: 1800},
		},
		QC: qcmeta.EpisodeQCInfo{
			QCStatus:          qcmeta.QCStatusPass,
			QCStatusSource:    ".qc_pass",
			HasPassMarker:     true,
			Uploaded:          true,
			InspectorUsername: "tq001",
		},
	}

	ep2 := EpisodeIngestRecord{
		EpisodeID:         "20261209_095741_770_bbb",
		RelativePath:      "rosbagdata/fail_data/PRT-544_site_001_op02/20261209_095741_770_bbb",
		SourceBucket:      "fail_data",
		TaskDir:           "PRT-544_site_001_op02",
		TaskCode:          "PRT-544",
		SiteCode:          "site_001",
		DirOperatorSuffix: "op02",
		OperateTime:       "2026-12-09 09:57:41.770",
		OperateUnixNS:     1796781461770000000,
		OperateDate:       "2026-12-09",
		OperateTimeSource: "folder_name",
		OperatorCode:      "op01",
		OperatorSource:    "dir_suffix",
		ScheduleWarning:   "操作时间 2026-12-09 09:57:41 未落入排班范围",
		ScanStatus:        "ok",
		FinFiles:          []string{"b.FIN.mcap"},
		PrimaryFinFile:    "b.FIN.mcap",
		FinFileSize:       512,
		FinMtimeNS:        1796781495000000000,
		PrimaryTopic:      "/cam/video",
		PrimaryDurationNS: 30_000_000_000,
		PrimaryFrameCount: 900,
		VideoTopics: []mcap.TopicDuration{
			{ChannelID: 1, Topic: "/cam/video", SchemaName: "foxglove.CompressedVideo", FirstFrameNS: 100, EndFrameNS: 30_000_000_100, DurationNS: 30_000_000_000, FrameCount: 900},
		},
		QC: qcmeta.EpisodeQCInfo{
			QCStatus:          qcmeta.QCStatusFail,
			QCStatusSource:    "fail_dir+.qc_fail",
			HasFailMarker:     true,
			InspectorUsername: "tqgf",
		},
	}

	sum, err := store.SaveScanBatch(SaveBatchRequest{
		ScanRelativePath: "rosbagdata",
		ScheduleSource:   "disk:rosbagdata/人员.txt",
		ElapsedMS:        15,
		Episodes:         []EpisodeIngestRecord{ep1, ep2},
	})
	if err != nil {
		t.Fatalf("入库失败: %v", err)
	}
	if sum.InsertedCount != 2 || sum.UpdatedCount != 0 {
		t.Fatalf("期望新增 2 更新 0，实际: %+v", sum)
	}

	// 3. 缓存查询验证
	cached, ok := store.LookupMcapCache(CacheLookupRequest{
		EpisodeID:      ep1.EpisodeID,
		PrimaryFinFile: ep1.PrimaryFinFile,
		FinFileSize:    ep1.FinFileSize,
		FinMtimeNS:     ep1.FinMtimeNS,
	})
	if !ok || len(cached.VideoTopics) != 1 || cached.VideoTopics[0].DurationNS != 60_000_000_000 {
		t.Fatalf("缓存命中验证失败: ok=%v, cached=%+v", ok, cached)
	}

	// 4. 二次入库不应产生重复记录，且命中缓存
	ep1.CacheHit = true
	sum2, err := store.SaveScanBatch(SaveBatchRequest{
		ScanRelativePath: "rosbagdata",
		Episodes:         []EpisodeIngestRecord{ep1, ep2},
	})
	if err != nil || sum2.InsertedCount != 0 || sum2.UpdatedCount != 2 || sum2.CacheHitCount != 1 {
		t.Fatalf("二次增量入库校验失败: %+v, err=%v", sum2, err)
	}

	// 5. 汇总查询必须严格按主视频时长（60s + 30s = 90s，而非 GlobalDuration 89s）
	stats, err := store.QuerySummary(StatsFilter{})
	if err != nil {
		t.Fatalf("统计查询失败: %v", err)
	}
	if stats.KPI.TotalCount != 2 || stats.KPI.TotalDurationNS != 90_000_000_000 || stats.KPI.PassDurationNS != 60_000_000_000 || stats.KPI.FailDurationNS != 30_000_000_000 {
		t.Fatalf("KPI 汇总口径错误: %+v", stats.KPI)
	}
	if len(stats.Operators) != 1 || stats.Operators[0].OperatorCode != "op01" {
		t.Fatalf("人员汇总行异常: %+v", stats.Operators)
	}

	// 6. 明细与详情查询
	list, err := store.QueryEpisodes(EpisodeListFilter{Page: 1, PageSize: 10})
	if err != nil || list.Total != 2 {
		t.Fatalf("明细分页查询失败: total=%d, err=%v", list.Total, err)
	}
	detail, err := store.GetEpisodeDetail(ep1.EpisodeID)
	if err != nil || detail.InspectorUsername != "tq001" || len(detail.VideoTopics) != 1 {
		t.Fatalf("详情查询失败: %+v, err=%v", detail, err)
	}

	// 7. Excel 导出校验 4 个 Sheet、原生时间/时长类型、字段裁剪与柱状图
	var xlsxBuf bytes.Buffer
	if err := store.WriteStatsExcel(&xlsxBuf, StatsFilter{}); err != nil {
		t.Fatalf("导出 Excel 失败: %v", err)
	}
	rawXlsx := xlsxBuf.Bytes()
	xf, err := excelize.OpenReader(bytes.NewReader(rawXlsx))
	if err != nil {
		t.Fatalf("解析导出的 Excel 失败: %v", err)
	}
	defer func() { _ = xf.Close() }()

	sheets := xf.GetSheetList()
	if len(sheets) != 4 || sheets[0] != sheetOperators || sheets[1] != sheetDaily || sheets[2] != sheetCharts || sheets[3] != sheetEpisodes {
		t.Fatalf("Excel Sheet 列表异常: %v", sheets)
	}

	detailRows, err := xf.GetRows(sheetEpisodes)
	if err != nil || len(detailRows) < 3 {
		t.Fatalf("读取数据明细 Sheet 失败: len=%d, err=%v", len(detailRows), err)
	}
	headerLine := strings.Join(detailRows[0], "|")
	for _, forbidden := range []string{"相对路径", "来源桶", "时间来源", "归属来源"} {
		if strings.Contains(headerLine, forbidden) {
			t.Fatalf("导出表头不应包含 %q: %s", forbidden, headerLine)
		}
	}
	if !strings.Contains(headerLine, "排班提醒") {
		t.Fatalf("导出表头应包含排班提醒: %s", headerLine)
	}

	// 验证原生日期与时间显示无时区偏移
	opTimeVal, err := xf.GetCellValue(sheetEpisodes, "F2")
	if err != nil || opTimeVal != "2026-12-09 09:57:41" {
		t.Fatalf("操作时间 Excel 原生显示异常: got=%q, err=%v", opTimeVal, err)
	}
	opDateVal, err := xf.GetCellValue(sheetEpisodes, "G2")
	if err != nil || opDateVal != "2026-12-09" {
		t.Fatalf("操作日期 Excel 原生显示异常: got=%q, err=%v", opDateVal, err)
	}
	durVal, err := xf.GetCellValue(sheetEpisodes, "P2")
	if err != nil || durVal != "0:00:30" {
		t.Fatalf("主视频时长 Excel 原生格式异常: got=%q, err=%v", durVal, err)
	}
	zr, err := zip.NewReader(bytes.NewReader(rawXlsx), int64(len(rawXlsx)))
	if err != nil {
		t.Fatalf("打开 xlsx zip 失败: %v", err)
	}
	chartFiles := 0
	for _, zf := range zr.File {
		if strings.HasPrefix(zf.Name, "xl/charts/chart") && strings.HasSuffix(zf.Name, ".xml") {
			chartFiles++
		}
	}
	if chartFiles < 2 {
		t.Fatalf("柱状图 Sheet 应包含总览及人员柱状图 XML，实际数量=%d", chartFiles)
	}
}

func TestSchemaCommentsAndMultiBatchAppend(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "batches.db")
	store, err := Open(dbPath)
	if err != nil {
		t.Fatalf("打开数据库失败: %v", err)
	}
	defer store.Close()

	// 校验 sqlite_master 中每张表 DDL 均包含中文注释且无 disks 表
	rows, err := store.db.Query(`SELECT name, sql FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'`)
	if err != nil {
		t.Fatalf("查询 sqlite_master 失败: %v", err)
	}
	defer rows.Close()

	tableCount := 0
	for rows.Next() {
		var name, ddl string
		if err := rows.Scan(&name, &ddl); err != nil {
			t.Fatal(err)
		}
		tableCount++
		if name == "disks" {
			t.Fatalf("不应再存在 disks 表")
		}
		if !strings.Contains(ddl, "-- ") {
			t.Fatalf("表 %s 缺少 SQL 中文注释", name)
		}
	}
	if tableCount != 20 {
		t.Fatalf("期望 20 张业务表（15 张核心/上传表 + 5 张网盘上传表），实际 %d", tableCount)
	}

	// 第一批入库
	batch1 := EpisodeIngestRecord{
		EpisodeID:         "20261209_095538_942_batch1",
		RelativePath:      "rosbagdata/data_original/PRT-544/20261209_095538_942_batch1",
		OperateDate:       "2026-12-09",
		OperatorCode:      "op01",
		ScanStatus:        "ok",
		PrimaryDurationNS: 40_000_000_000,
		QC:                qcmeta.EpisodeQCInfo{QCStatus: qcmeta.QCStatusPass},
	}
	if _, err := store.SaveScanBatch(SaveBatchRequest{
		ScanRelativePath: "rosbagdata",
		Episodes:         []EpisodeIngestRecord{batch1},
	}); err != nil {
		t.Fatalf("第一批入库失败: %v", err)
	}

	// 磁盘格式化后新增第二批不同文件夹名的数据继续累加
	batch2 := EpisodeIngestRecord{
		EpisodeID:         "20261215_100000_000_batch2",
		RelativePath:      "rosbagdata/data_original/PRT-545/20261215_100000_000_batch2",
		OperateDate:       "2026-12-15",
		OperatorCode:      "op01",
		ScanStatus:        "ok",
		PrimaryDurationNS: 50_000_000_000,
		QC:                qcmeta.EpisodeQCInfo{QCStatus: qcmeta.QCStatusPass},
	}
	sum2, err := store.SaveScanBatch(SaveBatchRequest{
		ScanRelativePath: "rosbagdata",
		Episodes:         []EpisodeIngestRecord{batch2},
	})
	if err != nil {
		t.Fatalf("第二批入库失败: %v", err)
	}
	if sum2.InsertedCount != 1 {
		t.Fatalf("第二批应新增 1 条，实际: %+v", sum2)
	}

	stats, err := store.QuerySummary(StatsFilter{})
	if err != nil {
		t.Fatalf("汇总查询失败: %v", err)
	}
	if stats.KPI.TotalCount != 2 || stats.KPI.TotalDurationNS != 90_000_000_000 {
		t.Fatalf("格式化前后两批数据应持续累加至 2 条 / 90s，实际: %+v", stats.KPI)
	}
}

func TestLegacyDatabaseAutoBackupAndRebuild(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "legacy.db")

	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("创建遗留数据库失败: %v", err)
	}
	if _, err := rawDB.Exec(`
		CREATE TABLE episodes (episode_id TEXT PRIMARY KEY);
		INSERT INTO episodes (episode_id) VALUES ('old_ep_001');
	`); err != nil {
		_ = rawDB.Close()
		t.Fatalf("写入遗留数据失败: %v", err)
	}
	_ = rawDB.Close()

	store, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open 重建遗留库失败: %v", err)
	}
	defer store.Close()

	var ver string
	if err := store.db.QueryRow(`SELECT value FROM schema_meta WHERE key = 'schema_version'`).Scan(&ver); err != nil {
		t.Fatalf("读取 schema_version 失败: %v", err)
	}
	if ver != CurrentSchemaVersion {
		t.Fatalf("期望 schema_version=%s, 实际=%s", CurrentSchemaVersion, ver)
	}

	var tableCount int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'`).Scan(&tableCount); err != nil {
		t.Fatalf("统计表数量失败: %v", err)
	}
	if tableCount != 20 {
		t.Fatalf("重建后期望 20 张表，实际 %d", tableCount)
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	foundBak := false
	for _, ent := range entries {
		if strings.HasPrefix(ent.Name(), "legacy.db.bak.") {
			foundBak = true
			break
		}
	}
	if !foundBak {
		t.Fatalf("未生成 legacy.db.bak.<timestamp> 备份文件")
	}
}

func TestUploadTablesCRUD(t *testing.T) {
	store, err := Open(filepath.Join(t.TempDir(), "upload_crud.db"))
	if err != nil {
		t.Fatalf("打开数据库失败: %v", err)
	}
	defer store.Close()

	// 1. upload_settings
	if err := store.SaveUploadSettings(UploadSettingsRecord{
		APIURL:              "http://8.141.26.175",
		ClientVersion:       "1.2.19",
		UseInternalEndpoint: true,
		Concurrency:         5,
		NetWaitMinutes:      15,
	}); err != nil {
		t.Fatalf("SaveUploadSettings 失败: %v", err)
	}
	setRec, found, err := store.LoadUploadSettings()
	if err != nil || !found || setRec.ClientVersion != "1.2.19" || !setRec.UseInternalEndpoint || setRec.Concurrency != 5 {
		t.Fatalf("LoadUploadSettings 异常: found=%v err=%v rec=%+v", found, err, setRec)
	}

	// 2. upload_accounts
	if err := store.SaveUploadAccount(UploadAccountRecord{
		UserID:                  "u-1",
		Username:                "op_user_1",
		Supplier:                "测试供应商",
		SupplierAbbr:            "sup",
		IsActive:                true,
		DeviceCredentialEncoded: "enc-cred",
		ReviewCount:             2,
		StatisticsJSON:          "{}",
	}); err != nil {
		t.Fatalf("SaveUploadAccount 失败: %v", err)
	}
	act, found, err := store.LoadActiveUploadAccount()
	if err != nil || !found || act.UserID != "u-1" || act.ReviewCount != 2 {
		t.Fatalf("LoadActiveUploadAccount 异常: found=%v err=%v act=%+v", found, err, act)
	}

	// 2.1 upload_tasks（行级更新与删除）
	if err := store.UpsertUploadTask(UploadTaskRow{
		UserID:          "u-1",
		SourceID:        "PRT-001/ep-1",
		EpisodeID:       "ep-1",
		Status:          "error",
		ErrorMessage:    "任务号不匹配",
		RetryCount:      0,
		ManualRetryOnly: true,
	}); err != nil {
		t.Fatalf("UpsertUploadTask 失败: %v", err)
	}
	tasks, err := store.LoadUploadTasksByUser("u-1")
	if err != nil || len(tasks) != 1 || !tasks[0].ManualRetryOnly || tasks[0].Status != "error" {
		t.Fatalf("LoadUploadTasksByUser 异常: err=%v tasks=%+v", err, tasks)
	}
	if err := store.UpsertUploadTask(UploadTaskRow{
		UserID:          "u-1",
		SourceID:        "PRT-001/ep-1",
		EpisodeID:       "ep-1",
		Status:          "completed",
		UploadID:        "up-1",
		Progress:        1,
		ManualRetryOnly: false,
	}); err != nil {
		t.Fatalf("UpsertUploadTask 更新失败: %v", err)
	}
	tasks, err = store.LoadUploadTasksByUser("u-1")
	if err != nil || len(tasks) != 1 || tasks[0].Status != "completed" || tasks[0].ManualRetryOnly {
		t.Fatalf("LoadUploadTasksByUser 更新后异常: err=%v tasks=%+v", err, tasks)
	}
	if err := store.DeleteUploadTask("u-1", "PRT-001/ep-1"); err != nil {
		t.Fatalf("DeleteUploadTask 失败: %v", err)
	}
	if tasks, err = store.LoadUploadTasksByUser("u-1"); err != nil || len(tasks) != 0 {
		t.Fatalf("DeleteUploadTask 后期望为空: err=%v tasks=%+v", err, tasks)
	}

	// 2.2 upload_reviews（pending FIFO -> failed -> synced 行级流转）
	if err := store.UpsertUploadReview(UploadReviewRow{
		UserID:         "u-1",
		SourceID:       "PRT-001/ep-2",
		EpisodeID:      "ep-2",
		SyncStatus:     "pending",
		ReviewStatus:   "pass",
		SubmissionJSON: `{"sourceId":"PRT-001/ep-2"}`,
		Seq:            20,
	}); err != nil {
		t.Fatalf("UpsertUploadReview pending 20 失败: %v", err)
	}
	if err := store.UpsertUploadReview(UploadReviewRow{
		UserID:         "u-1",
		SourceID:       "PRT-001/ep-1",
		EpisodeID:      "ep-1",
		SyncStatus:     "pending",
		ReviewStatus:   "pass",
		SubmissionJSON: `{"sourceId":"PRT-001/ep-1"}`,
		Seq:            10,
	}); err != nil {
		t.Fatalf("UpsertUploadReview pending 10 失败: %v", err)
	}
	revs, err := store.LoadUploadReviewsByUser("u-1")
	if err != nil || len(revs) != 2 || revs[0].SourceID != "PRT-001/ep-1" || revs[1].SourceID != "PRT-001/ep-2" {
		t.Fatalf("LoadUploadReviewsByUser FIFO 顺序异常: err=%v revs=%+v", err, revs)
	}
	if err := store.UpsertUploadReview(UploadReviewRow{
		UserID:       "u-1",
		SourceID:     "PRT-001/ep-1",
		EpisodeID:    "ep-1",
		SyncStatus:   "synced",
		ReviewID:     "rev-1",
		ReviewStatus: "pass",
		Resumable:    true,
		ReviewJSON:   `{"id":"rev-1","status":"pass"}`,
	}); err != nil {
		t.Fatalf("UpsertUploadReview synced 失败: %v", err)
	}
	if err := store.DeleteUploadReview("u-1", "PRT-001/ep-2"); err != nil {
		t.Fatalf("DeleteUploadReview 失败: %v", err)
	}
	revs, err = store.LoadUploadReviewsByUser("u-1")
	if err != nil || len(revs) != 1 || revs[0].SyncStatus != "synced" || !revs[0].Resumable {
		t.Fatalf("LoadUploadReviewsByUser 流转后异常: err=%v revs=%+v", err, revs)
	}

	if err := store.DeactivateUploadAccount("u-1"); err != nil {
		t.Fatalf("DeactivateUploadAccount 失败: %v", err)
	}
	if _, found, err := store.LoadActiveUploadAccount(); err != nil || found {
		t.Fatalf("注销后不应存在活跃账号: found=%v err=%v", found, err)
	}
	byID, found, err := store.LoadUploadAccountByID("u-1")
	if err != nil || !found || byID.IsActive || byID.DeviceCredentialEncoded != "" || byID.ReviewCount != 2 {
		t.Fatalf("LoadUploadAccountByID 异常: found=%v err=%v byID=%+v", found, err, byID)
	}

	// 3. upload_sts_credentials
	if err := store.SaveUploadSTSCredential(UploadSTSCredentialRecord{
		UserID:          "u-1",
		EpisodeID:       "PRT-001/ep-1",
		AuthorizedAt:    "2026-12-17 12:00:00",
		UploadID:        "up-1",
		Prefix:          "sup/PRT-001/ep-1/",
		Bucket:          "bkt",
		Region:          "cn-beijing",
		Endpoint:        "oss-cn-beijing.aliyuncs.com",
		AccessKeyID:     "ak",
		AccessKeySecret: "sk",
	}); err != nil {
		t.Fatalf("SaveUploadSTSCredential 失败: %v", err)
	}
	stsRec, found, err := store.LoadUploadSTSCredential("u-1")
	if err != nil || !found || stsRec.AccessKeyID != "ak" {
		t.Fatalf("LoadUploadSTSCredential 异常: found=%v err=%v rec=%+v", found, err, stsRec)
	}
	if err := store.DeleteUploadSTSCredential("u-1"); err != nil {
		t.Fatalf("DeleteUploadSTSCredential 失败: %v", err)
	}

	// 4. upload_records
	if err := store.UpsertUploadRecord(UploadRecordEntry{
		SourceID:     "PRT-001/ep-1",
		EpisodeID:    "ep-1",
		TaskDir:      "PRT-001",
		UserID:       "u-1",
		UploadID:     "up-1",
		Status:       "completed",
		FileCount:    3,
		TotalBytes:   1024,
		MetaJSON:     `{"episode-uuid":"ep-1"}`,
		QCRecordJSON: `{"status":"pass"}`,
		ManifestJSON: `[{"path":"a.mcap","size":1024}]`,
		ReceiptJSON:  `{"status":"complete"}`,
	}); err != nil {
		t.Fatalf("UpsertUploadRecord 失败: %v", err)
	}
	recs, err := store.ListUploadRecords(10)
	if err != nil || len(recs) != 1 || recs[0].ReceiptJSON != `{"status":"complete"}` {
		t.Fatalf("ListUploadRecords 异常: err=%v recs=%+v", err, recs)
	}

	// 5. upload_metadata_backups
	id, err := store.SaveUploadMetadataBackup(UploadMetadataBackupRecord{
		EpisodeID:      "ep-1",
		DirectoryHash:  "hash-1",
		BackupKind:     "pending_save",
		Status:         "pending",
		BeforeMetaJSON: `{"old":true}`,
		AfterMetaJSON:  `{"new":true}`,
	})
	if err != nil || id <= 0 {
		t.Fatalf("SaveUploadMetadataBackup 失败: id=%d err=%v", id, err)
	}
	pending, found, err := store.FindPendingMetadataJournal("hash-1")
	if err != nil || !found || pending.ID != id {
		t.Fatalf("FindPendingMetadataJournal 异常: found=%v err=%v", found, err)
	}
	if err := store.UpdateMetadataBackupStatus(id, "completed"); err != nil {
		t.Fatalf("UpdateMetadataBackupStatus 失败: %v", err)
	}
	if _, found, err := store.FindPendingMetadataJournal("hash-1"); err != nil || found {
		t.Fatalf("完成后不应再被视作 pending: found=%v err=%v", found, err)
	}
	if _, err := store.SaveUploadMetadataBackup(UploadMetadataBackupRecord{
		EpisodeID:      "ep-1",
		DirectoryHash:  "hash-1",
		BackupKind:     "before_qc",
		Status:         "saved",
		BeforeMetaJSON: `{"orig":true}`,
	}); err != nil {
		t.Fatal(err)
	}
	if hasOrig, err := store.HasOriginalMetaBackup("hash-1"); err != nil || !hasOrig {
		t.Fatalf("HasOriginalMetaBackup 异常: hasOrig=%v err=%v", hasOrig, err)
	}
}

func TestUpsertUploadedEpisode(t *testing.T) {
	store, err := Open(filepath.Join(t.TempDir(), "upload_stats.db"))
	if err != nil {
		t.Fatalf("打开数据库失败: %v", err)
	}
	defer store.Close()

	// 情况 1：未扫描过的条目通过本次实际上传直接入库并计入统计
	if err := store.UpsertUploadedEpisode(UploadedEpisodeIngestRequest{
		EpisodeID:        "20261216_090552_324_upload_new",
		RelativePath:     "rosbagdata/data_original/PRT-584_site_006_op11/20261216_090552_324_upload_new",
		SourceBucket:     "data_original",
		TaskDir:          "PRT-584_site_006_op11",
		PrimaryFinFile:   "20261216_090552_324_upload_new.FIN.mcap",
		FinFileSize:      2_000_000_000,
		GlobalDurationNS: 65_000_000_000,
		UploadStatus:     "complete",
		UploadID:         "up-new",
		UploadPrefix:     "sup/PRT-584_site_006_op11/20261216_090552_324_upload_new/",
		UploadReceiptRaw: `{"status":"complete"}`,
		MetaJSONRaw:      `{"episode-uuid":"20261216_090552_324_upload_new","task-id":"PRT-584","operator-id":"op99"}`,
		QCRecordRaw:      `{"episode_uuid":"20261216_090552_324_upload_new","status":"pass"}`,
		FinFilesJSON:     `["20261216_090552_324_upload_new.FIN.mcap"]`,
	}); err != nil {
		t.Fatalf("UpsertUploadedEpisode 新条目失败: %v", err)
	}

	dash, err := store.QuerySummary(StatsFilter{})
	if err != nil {
		t.Fatalf("QuerySummary 失败: %v", err)
	}
	if dash.KPI.PassCount != 1 || dash.KPI.UploadedCount != 1 || dash.KPI.PassDurationNS != 65_000_000_000 {
		t.Fatalf("上传新条目未计入 KPI 统计: %+v", dash.KPI)
	}
	if len(dash.Operators) != 1 || dash.Operators[0].OperatorCode != "op11" {
		t.Fatalf("上传新条目采集员解析异常: %+v", dash.Operators)
	}

	// 情况 2：已扫描过的条目再次实际上传完成 -> 保留精确主视频时长与排班人员，只刷新上传与合格状态
	if _, err := store.SaveScanBatch(SaveBatchRequest{
		ScanRelativePath: "rosbagdata",
		Episodes: []EpisodeIngestRecord{
			{
				EpisodeID:         "20261216_100000_000_scanned",
				RelativePath:      "rosbagdata/data_original/PRT-584_site_006_op11/20261216_100000_000_scanned",
				SourceBucket:      "data_original",
				TaskDir:           "PRT-584_site_006_op11",
				OperateDate:       "2026-12-16",
				OperatorCode:      "sched_op02",
				OperatorSource:    "schedule_default",
				ScanStatus:        "ok",
				PrimaryFinFile:    "scanned.FIN.mcap",
				PrimaryTopic:      "/cam_head_f/stereo_color_l/video",
				PrimaryDurationNS: 42_000_000_000,
				GlobalDurationNS:  45_000_000_000,
				VideoTopics: []mcap.TopicDuration{
					{Topic: "/cam_head_f/stereo_color_l/video", ChannelID: 1, DurationNS: 42_000_000_000, FrameCount: 1260},
				},
				QC: qcmeta.EpisodeQCInfo{QCStatus: qcmeta.QCStatusPending},
			},
		},
	}); err != nil {
		t.Fatalf("预写扫描条目失败: %v", err)
	}
	if err := store.UpsertUploadedEpisode(UploadedEpisodeIngestRequest{
		EpisodeID:        "20261216_100000_000_scanned",
		RelativePath:     "rosbagdata/data_original/PRT-584_site_006_op11/20261216_100000_000_scanned",
		TaskDir:          "PRT-584_site_006_op11",
		GlobalDurationNS: 45_000_000_000,
		UploadStatus:     "complete",
		UploadID:         "up-scanned",
		UploadPrefix:     "sup/PRT-584/20261216_100000_000_scanned/",
		UploadReceiptRaw: `{"status":"complete"}`,
	}); err != nil {
		t.Fatalf("UpsertUploadedEpisode 已扫描条目失败: %v", err)
	}

	detail, err := store.GetEpisodeDetail("20261216_100000_000_scanned")
	if err != nil {
		t.Fatalf("GetEpisodeDetail 失败: %v", err)
	}
	if detail.PrimaryDurationNS != 42_000_000_000 || detail.PrimaryTopic != "/cam_head_f/stereo_color_l/video" || detail.OperatorCode != "sched_op02" {
		t.Fatalf("已有扫描记录应保留原主视频时长与排班人员，实际: dur=%d topic=%s op=%s", detail.PrimaryDurationNS, detail.PrimaryTopic, detail.OperatorCode)
	}
	if detail.QCStatus != "pass" || !detail.Uploaded || detail.UploadID != "up-scanned" {
		t.Fatalf("已有扫描记录未正确更新上传与合格状态: qc=%s uploaded=%v up=%s", detail.QCStatus, detail.Uploaded, detail.UploadID)
	}
	if len(detail.VideoTopics) != 1 {
		t.Fatalf("不应覆盖或清空原有 video_topics, len=%d", len(detail.VideoTopics))
	}
}

func TestUploadDirectoriesPersistence(t *testing.T) {
	store, err := Open(filepath.Join(t.TempDir(), "upload_dirs.sqlite"))
	if err != nil {
		t.Fatalf("Open 失败: %v", err)
	}
	defer store.Close()

	want := []string{`D:\disk1\data_original`, `E:\disk2\data_original`}
	if err := store.SaveUploadDirectories(want); err != nil {
		t.Fatalf("SaveUploadDirectories 失败: %v", err)
	}
	got, err := store.LoadUploadDirectories()
	if err != nil {
		t.Fatalf("LoadUploadDirectories 失败: %v", err)
	}
	if len(got) != 2 || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("读取多目录顺序不符: got=%v want=%v", got, want)
	}

	if err := store.SaveUploadDirectories([]string{want[1]}); err != nil {
		t.Fatalf("覆盖保存失败: %v", err)
	}
	got2, err := store.LoadUploadDirectories()
	if err != nil || len(got2) != 1 || got2[0] != want[1] {
		t.Fatalf("覆盖保存后结果异常: got=%v err=%v", got2, err)
	}
}

func TestUploadTimingCacheFromEpisodesTable(t *testing.T) {
	store, err := Open(filepath.Join(t.TempDir(), "timing_cache.sqlite"))
	if err != nil {
		t.Fatalf("Open 失败: %v", err)
	}
	defer store.Close()

	// 只读复用现有 episodes 表中目录扫描已入库的全局起止时间（三元组匹配命中，变更则失效）
	if _, err := store.SaveScanBatch(SaveBatchRequest{
		ScanRelativePath: "rosbagdata",
		Episodes: []EpisodeIngestRecord{
			{
				EpisodeID:        "20261218_100100_000_ep2",
				RelativePath:     "rosbagdata/data_original/PRT-100/20261218_100100_000_ep2",
				OperateDate:      "2026-12-18",
				OperatorCode:     "op01",
				ScanStatus:       "ok",
				PrimaryFinFile:   "ep2_FIN.mcap",
				FinFileSize:      8192,
				FinMtimeNS:       1797000100000000000,
				GlobalStartNS:    1797000100000000000,
				GlobalEndNS:      1797000145000000000,
				GlobalDurationNS: 45_000_000_000,
				QC:               qcmeta.EpisodeQCInfo{QCStatus: qcmeta.QCStatusPass},
			},
		},
	}); err != nil {
		t.Fatalf("SaveScanBatch 失败: %v", err)
	}

	got, ok := store.LoadUploadTimingCache(UploadTimingLookupRequest{
		EpisodeID:   "20261218_100100_000_ep2",
		FileName:    "ep2_FIN.mcap",
		FileSize:    8192,
		FileMtimeNS: 1797000100000000000,
	})
	if !ok || got.DurationSeconds != 45 || got.TimingSource != "episodes_cache" {
		t.Fatalf("复用 episodes 表时长缓存失败: ok=%v got=%+v", ok, got)
	}
	if _, ok := store.LoadUploadTimingCache(UploadTimingLookupRequest{
		EpisodeID:   "20261218_100100_000_ep2",
		FileName:    "ep2_FIN.mcap",
		FileSize:    8192,
		FileMtimeNS: 1797000100999999999,
	}); ok {
		t.Fatalf("修改时间变更后不应命中旧缓存")
	}
}

func TestUpsertManualReviewEpisode(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "manual_review.db")
	store, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open 失败: %v", err)
	}
	defer store.Close()

	// 1. 尚未入库的条目被撤销为 pending 时不应新增空记录
	if err := store.UpsertManualReviewEpisode(ManualReviewEpisodeIngestRequest{
		EpisodeID: "20261224_090000_000_unseen",
		TaskDir:   "PRT-500_site_001_op01",
		QCStatus:  qcmeta.QCStatusPending,
	}); err != nil {
		t.Fatalf("UpsertManualReviewEpisode(pending unseen) 失败: %v", err)
	}
	if _, err := store.GetEpisodeDetail("20261224_090000_000_unseen"); !IsNotFound(err) {
		t.Fatalf("未入库条目撤销为 pending 不应新增记录，实际 err=%v", err)
	}

	// 2. 未扫描条目直接标为不合格，应实时入库并归属到 fail_data
	const epID = "20261224_100000_000_ep_fail"
	if err := store.UpsertManualReviewEpisode(ManualReviewEpisodeIngestRequest{
		EpisodeID:        epID,
		RelativePath:     "rosbagdata/fail_data/PRT-500_site_001_op01/" + epID,
		SourceBucket:     "fail_data",
		TaskDir:          "PRT-500_site_001_op01",
		PrimaryFinFile:   epID + ".FIN.mcap",
		FinFileSize:      4096,
		FinMtimeNS:       1798000000000000000,
		GlobalStartNS:    1798000000000000000,
		GlobalEndNS:      1798000030000000000,
		GlobalDurationNS: 30_000_000_000,
		QCStatus:         qcmeta.QCStatusFail,
		QCRecordRaw:      `{"status":"fail","inspection_ended_at":"2026-12-24T10:05:00Z","inspector":{"id":"ins-1","username":"qc01"}}`,
	}); err != nil {
		t.Fatalf("UpsertManualReviewEpisode(fail) 失败: %v", err)
	}
	detail, err := store.GetEpisodeDetail(epID)
	if err != nil {
		t.Fatalf("查询不合格条目失败: %v", err)
	}
	if detail.QCStatus != qcmeta.QCStatusFail || detail.SourceBucket != "fail_data" || !detail.HasFailMarker || detail.HasPassMarker {
		t.Fatalf("不合格条目字段异常: %+v", detail)
	}
	if detail.PrimaryDurationNS != 30_000_000_000 || detail.OperatorCode != "op01" || detail.InspectorUsername != "qc01" {
		t.Fatalf("不合格条目时长/人员/质检员异常: %+v", detail)
	}

	// 3. 同一条目改判合格，应同步更新状态、路径、桶，并写入 episode_status_logs
	if err := store.UpsertManualReviewEpisode(ManualReviewEpisodeIngestRequest{
		EpisodeID:    epID,
		RelativePath: "rosbagdata/data_original/PRT-500_site_001_op01/" + epID,
		SourceBucket: "data_original",
		TaskDir:      "PRT-500_site_001_op01",
		QCStatus:     qcmeta.QCStatusPass,
		QCRecordRaw:  `{"status":"pass","inspection_ended_at":"2026-12-24T10:06:00Z","inspector":{"id":"ins-1","username":"qc01"}}`,
	}); err != nil {
		t.Fatalf("UpsertManualReviewEpisode(pass) 失败: %v", err)
	}
	detail, err = store.GetEpisodeDetail(epID)
	if err != nil {
		t.Fatalf("查询改判合格条目失败: %v", err)
	}
	if detail.QCStatus != qcmeta.QCStatusPass || detail.SourceBucket != "data_original" || !detail.HasPassMarker || detail.HasFailMarker {
		t.Fatalf("改判合格字段异常: %+v", detail)
	}
	if detail.RelativePath != "rosbagdata/data_original/PRT-500_site_001_op01/"+epID {
		t.Fatalf("改判合格路径未更新: %s", detail.RelativePath)
	}
	var oldSt, newSt string
	if err := store.db.QueryRow(`SELECT old_qc_status, new_qc_status FROM episode_status_logs WHERE episode_id = ? ORDER BY id DESC LIMIT 1`, epID).Scan(&oldSt, &newSt); err != nil {
		t.Fatalf("查询状态审计日志失败: %v", err)
	}
	if oldSt != qcmeta.QCStatusFail || newSt != qcmeta.QCStatusPass {
		t.Fatalf("状态审计日志异常: old=%s new=%s", oldSt, newSt)
	}

	// 4. 撤销质检恢复待检，应更新为 pending 并清空 inspection_ended_at
	if err := store.UpsertManualReviewEpisode(ManualReviewEpisodeIngestRequest{
		EpisodeID:    epID,
		RelativePath: "rosbagdata/data_original/PRT-500_site_001_op01/" + epID,
		SourceBucket: "data_original",
		TaskDir:      "PRT-500_site_001_op01",
		QCStatus:     qcmeta.QCStatusPending,
	}); err != nil {
		t.Fatalf("UpsertManualReviewEpisode(pending) 失败: %v", err)
	}
	detail, err = store.GetEpisodeDetail(epID)
	if err != nil {
		t.Fatalf("查询撤销后条目失败: %v", err)
	}
	if detail.QCStatus != qcmeta.QCStatusPending || detail.HasPassMarker || detail.HasFailMarker || detail.InspectionEndedAt != "" {
		t.Fatalf("撤销后字段异常: %+v", detail)
	}
	var logCount int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM episode_status_logs WHERE episode_id = ?`, epID).Scan(&logCount); err != nil {
		t.Fatalf("统计状态审计日志失败: %v", err)
	}
	if logCount != 2 {
		t.Fatalf("期望 2 条状态审计日志，实际 %d", logCount)
	}

	// 5. 已通过目录扫描入库的条目（带精确主视频时长与排班人员），改判不合格时应保留原主视频时长与人员
	const scannedID = "20261224_110000_000_ep_scanned"
	if _, err := store.SaveScanBatch(SaveBatchRequest{
		ScanRelativePath: "rosbagdata",
		Episodes: []EpisodeIngestRecord{
			{
				EpisodeID:         scannedID,
				RelativePath:      "rosbagdata/data_original/PRT-500_site_001_op01/" + scannedID,
				SourceBucket:      "data_original",
				TaskDir:           "PRT-500_site_001_op01",
				OperatorCode:      "sched_op99",
				OperatorSource:    "schedule_file",
				ScanStatus:        "ok",
				PrimaryFinFile:    scannedID + ".FIN.mcap",
				PrimaryTopic:      "/camera/color/image_raw/compressed",
				PrimaryDurationNS: 42_500_000_000,
				QC:                qcmeta.EpisodeQCInfo{QCStatus: qcmeta.QCStatusPending},
			},
		},
	}); err != nil {
		t.Fatalf("SaveScanBatch 失败: %v", err)
	}
	if err := store.UpsertManualReviewEpisode(ManualReviewEpisodeIngestRequest{
		EpisodeID:        scannedID,
		RelativePath:     "rosbagdata/fail_data/PRT-500_site_001_op01/" + scannedID,
		SourceBucket:     "fail_data",
		TaskDir:          "PRT-500_site_001_op01",
		GlobalDurationNS: 43_000_000_000,
		QCStatus:         qcmeta.QCStatusFail,
	}); err != nil {
		t.Fatalf("更新已扫描条目为不合格失败: %v", err)
	}
	scannedDetail, err := store.GetEpisodeDetail(scannedID)
	if err != nil {
		t.Fatalf("查询已扫描条目失败: %v", err)
	}
	if scannedDetail.QCStatus != qcmeta.QCStatusFail || scannedDetail.SourceBucket != "fail_data" {
		t.Fatalf("已扫描条目状态未更新: %+v", scannedDetail)
	}
	if scannedDetail.PrimaryDurationNS != 42_500_000_000 || scannedDetail.OperatorCode != "sched_op99" || scannedDetail.PrimaryTopic != "/camera/color/image_raw/compressed" {
		t.Fatalf("已扫描条目的主视频时长或排班人员被覆盖: %+v", scannedDetail)
	}
}
