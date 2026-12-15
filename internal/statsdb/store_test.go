package statsdb

import (
	"archive/zip"
	"bytes"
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
	if tableCount != 5 {
		t.Fatalf("期望 5 张业务表，实际 %d", tableCount)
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
