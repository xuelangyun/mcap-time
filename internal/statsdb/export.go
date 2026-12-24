package statsdb

import (
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/xuri/excelize/v2"
)

const (
	sheetOperators = "人员汇总"
	sheetDaily     = "每日人员统计"
	sheetCharts    = "每日时长柱状图"
	sheetEpisodes  = "数据明细"
)

// excelStyles 集中管理导出报表使用的单元格样式 ID
type excelStyles struct {
	header   int // 表头样式
	text     int // 普通文本样式
	integer  int // 整数样式
	duration int // 时长样式（[h]:mm:ss）
	hours    int // 小时小数样式（0.0）
	seconds  int // 秒数小数样式（0.000）
	percent  int // 百分比样式（0.00%）
	date     int // 日期样式（yyyy-mm-dd）
	datetime int // 日期时间样式（yyyy-mm-dd hh:mm:ss）
	warn     int // 排班提醒高亮样式
}

type operatorChartSpan struct {
	operator string
	startRow int
	endRow   int
}

// ExcelEpisodeRow 描述写入「数据明细」Sheet 的单条数据行（供本地与云端统一复用）
type ExcelEpisodeRow struct {
	EpisodeID            string  // 数据唯一 ID
	TaskDir              string  // 任务目录
	TaskCode             string  // 标准任务号
	TaskName             string  // 任务名称
	SiteCode             string  // 站点号
	OperateTime          string  // 操作时间
	OperateDate          string  // 操作日期
	OperatorCode         string  // 采集人员
	MatchedScheduleRule  string  // 命中排班规则
	ScheduleWarning      string  // 排班提醒
	DirOperatorSuffix    string  // 目录后缀人员
	QCStatus             string  // 质检状态
	QCStatusSource       string  // 质检状态来源
	Uploaded             bool    // 是否已上传
	PrimaryTopic         string  // 主视频 Topic
	PrimaryDurationNS    int64   // 主视频时长（纳秒）
	PrimaryFrameCount    int64   // 主视频帧数
	GlobalDurationNS     int64   // MCAP 全局时长（纳秒）
	QCDurationSeconds    float64 // qc_record 采集时长（秒）
	ScanStatus           string  // 扫描状态
	ScanError            string  // 扫描异常
	PrimaryFinFile       string  // 主 FIN 文件
	FinFileSize          int64   // FIN 大小（字节）
	InspectorUsername    string  // 质检员
	InspectorSupplier    string  // 质检供应商
	InspectionStartedAt  string  // 质检开始时间
	InspectionEndedAt    string  // 质检结束时间
	UploadID             string  // UploadID
	UploadPrefix         string  // OSS 前缀
	UploadCompletedAt    string  // 上传完成时间
	DeviceSN             string  // 设备 SN
	RobotID              string  // 机器人 ID
	SceneName            string  // 场景名称
	FirstSeenAt          string  // 首次入库时间
	LastSeenAt           string  // 最近更新时间
	LiveStatus           string  // 实时上传状态（云端导出扩展列）
	UploadProgress       float64 // 上传进度（0..1，云端导出扩展列）
	UploadSpeedBPS       float64 // 实时上传速度 B/s（云端导出扩展列）
	FailureReason        string  // 失败原因（云端导出扩展列）
	SourceClientDisplay  string  // 来源客户端展示文本（云端导出扩展列）
}

// ExcelReportData 描述生成 4-Sheet Excel 报表所需的完整聚合与明细数据
type ExcelReportData struct {
	Operators           []OperatorSummaryRow // 按人员汇总行
	DailyRows           []DailyOperatorRow   // 按人员与日期二维汇总行
	Episodes            []ExcelEpisodeRow    // 单条数据明细行
	IncludeCloudColumns bool                 // 是否在明细表第 37 列及之后追加云端实时状态与来源客户端列
}

// WriteExcelReport 将聚合汇总与明细数据写入包含 4 个 Sheet 的 Excel (.xlsx) 文件
func WriteExcelReport(w io.Writer, data ExcelReportData) error {
	f := excelize.NewFile()
	defer func() { _ = f.Close() }()

	if err := f.SetSheetName("Sheet1", sheetOperators); err != nil {
		return err
	}
	for _, name := range []string{sheetDaily, sheetCharts, sheetEpisodes} {
		if _, err := f.NewSheet(name); err != nil {
			return err
		}
	}

	styles, err := createExcelStyles(f)
	if err != nil {
		return err
	}

	if err := writeOperatorsSheet(f, styles, data.Operators); err != nil {
		return err
	}
	spans, err := writeDailySheet(f, styles, data.DailyRows)
	if err != nil {
		return err
	}
	if err := writeChartsSheet(f, len(data.DailyRows), spans); err != nil {
		return err
	}
	if err := writeEpisodesSheetRows(f, styles, data.Episodes, data.IncludeCloudColumns); err != nil {
		return err
	}

	f.SetActiveSheet(0)
	return f.Write(w)
}

// WriteStatsExcel 按筛选条件生成包含人员汇总、每日统计、单独柱状图 Sheet 与数据明细的 Excel (.xlsx) 文件
func (s *Store) WriteStatsExcel(w io.Writer, filter StatsFilter) error {
	summary, err := s.QuerySummary(filter)
	if err != nil {
		return err
	}
	dailyRows, err := s.QueryDailyOperatorSummary(filter)
	if err != nil {
		return err
	}
	episodes, err := s.queryExcelEpisodeRows(filter)
	if err != nil {
		return err
	}
	return WriteExcelReport(w, ExcelReportData{
		Operators:           summary.Operators,
		DailyRows:           dailyRows,
		Episodes:            episodes,
		IncludeCloudColumns: false,
	})
}

func createExcelStyles(f *excelize.File) (excelStyles, error) {
	var st excelStyles
	var err error

	st.header, err = f.NewStyle(&excelize.Style{
		Font:      &excelize.Font{Bold: true, Color: "151B26", Size: 11},
		Fill:      excelize.Fill{Type: "pattern", Color: []string{"EAF1FF"}, Pattern: 1},
		Alignment: &excelize.Alignment{Horizontal: "center", Vertical: "center"},
		Border: []excelize.Border{
			{Type: "bottom", Color: "B8C7E0", Style: 1},
		},
	})
	if err != nil {
		return st, err
	}

	st.text, err = f.NewStyle(&excelize.Style{
		Alignment: &excelize.Alignment{Vertical: "center"},
	})
	if err != nil {
		return st, err
	}

	intFmt := "#,##0"
	st.integer, err = f.NewStyle(&excelize.Style{
		CustomNumFmt: &intFmt,
		Alignment:    &excelize.Alignment{Horizontal: "right", Vertical: "center"},
	})
	if err != nil {
		return st, err
	}

	durFmt := "[h]:mm:ss"
	st.duration, err = f.NewStyle(&excelize.Style{
		CustomNumFmt: &durFmt,
		Alignment:    &excelize.Alignment{Horizontal: "right", Vertical: "center"},
	})
	if err != nil {
		return st, err
	}

	hourFmt := "0.0"
	st.hours, err = f.NewStyle(&excelize.Style{
		CustomNumFmt: &hourFmt,
		Alignment:    &excelize.Alignment{Horizontal: "right", Vertical: "center"},
	})
	if err != nil {
		return st, err
	}

	secFmt := "0.000"
	st.seconds, err = f.NewStyle(&excelize.Style{
		CustomNumFmt: &secFmt,
		Alignment:    &excelize.Alignment{Horizontal: "right", Vertical: "center"},
	})
	if err != nil {
		return st, err
	}

	pctFmt := "0.00%"
	st.percent, err = f.NewStyle(&excelize.Style{
		CustomNumFmt: &pctFmt,
		Alignment:    &excelize.Alignment{Horizontal: "right", Vertical: "center"},
	})
	if err != nil {
		return st, err
	}

	dateFmt := "yyyy-mm-dd"
	st.date, err = f.NewStyle(&excelize.Style{
		CustomNumFmt: &dateFmt,
		Alignment:    &excelize.Alignment{Horizontal: "center", Vertical: "center"},
	})
	if err != nil {
		return st, err
	}

	dtFmt := "yyyy-mm-dd hh:mm:ss"
	st.datetime, err = f.NewStyle(&excelize.Style{
		CustomNumFmt: &dtFmt,
		Alignment:    &excelize.Alignment{Horizontal: "center", Vertical: "center"},
	})
	if err != nil {
		return st, err
	}

	st.warn, err = f.NewStyle(&excelize.Style{
		Font:      &excelize.Font{Color: "995400"},
		Fill:      excelize.Fill{Type: "pattern", Color: []string{"FFF4E5"}, Pattern: 1},
		Alignment: &excelize.Alignment{Vertical: "center"},
	})
	return st, err
}

func writeOperatorsSheet(f *excelize.File, st excelStyles, rows []OperatorSummaryRow) error {
	headers := []string{
		"采集人员", "总条数", "总时长", "总时长(秒)",
		"合格条数", "合格时长", "合格时长(秒)",
		"不合格条数", "不合格时长", "不合格时长(秒)",
		"待质检条数", "待质检时长", "待质检时长(秒)",
		"已质检合格率", "全部条目合格占比",
		"已上传条数", "已上传时长", "工作天数", "参与任务数",
	}
	if err := writeHeaderRow(f, sheetOperators, st.header, headers); err != nil {
		return err
	}

	for idx, row := range rows {
		r := idx + 2
		_ = f.SetCellValue(sheetOperators, cellRef(1, r), row.OperatorCode)
		_ = f.SetCellValue(sheetOperators, cellRef(2, r), row.TotalCount)
		_ = f.SetCellValue(sheetOperators, cellRef(3, r), nsToExcelDuration(row.TotalDurationNS))
		_ = f.SetCellValue(sheetOperators, cellRef(4, r), float64(row.TotalDurationNS)/1e9)
		_ = f.SetCellValue(sheetOperators, cellRef(5, r), row.PassCount)
		_ = f.SetCellValue(sheetOperators, cellRef(6, r), nsToExcelDuration(row.PassDurationNS))
		_ = f.SetCellValue(sheetOperators, cellRef(7, r), float64(row.PassDurationNS)/1e9)
		_ = f.SetCellValue(sheetOperators, cellRef(8, r), row.FailCount)
		_ = f.SetCellValue(sheetOperators, cellRef(9, r), nsToExcelDuration(row.FailDurationNS))
		_ = f.SetCellValue(sheetOperators, cellRef(10, r), float64(row.FailDurationNS)/1e9)
		_ = f.SetCellValue(sheetOperators, cellRef(11, r), row.PendingCount)
		_ = f.SetCellValue(sheetOperators, cellRef(12, r), nsToExcelDuration(row.PendingDurationNS))
		_ = f.SetCellValue(sheetOperators, cellRef(13, r), float64(row.PendingDurationNS)/1e9)
		_ = f.SetCellValue(sheetOperators, cellRef(14, r), row.InspectedPassRate/100)
		_ = f.SetCellValue(sheetOperators, cellRef(15, r), row.TotalPassRatio/100)
		_ = f.SetCellValue(sheetOperators, cellRef(16, r), row.UploadedCount)
		_ = f.SetCellValue(sheetOperators, cellRef(17, r), nsToExcelDuration(row.UploadedDurationNS))
		_ = f.SetCellValue(sheetOperators, cellRef(18, r), row.WorkDays)
		_ = f.SetCellValue(sheetOperators, cellRef(19, r), row.TaskCount)

		_ = f.SetCellStyle(sheetOperators, cellRef(1, r), cellRef(1, r), st.text)
		for _, col := range []int{2, 5, 8, 11, 16, 18, 19} {
			_ = f.SetCellStyle(sheetOperators, cellRef(col, r), cellRef(col, r), st.integer)
		}
		for _, col := range []int{3, 6, 9, 12, 17} {
			_ = f.SetCellStyle(sheetOperators, cellRef(col, r), cellRef(col, r), st.duration)
		}
		for _, col := range []int{4, 7, 10, 13} {
			_ = f.SetCellStyle(sheetOperators, cellRef(col, r), cellRef(col, r), st.seconds)
		}
		_ = f.SetCellStyle(sheetOperators, cellRef(14, r), cellRef(15, r), st.percent)
	}

	widths := []float64{16, 10, 14, 14, 10, 14, 14, 12, 14, 14, 12, 14, 14, 14, 18, 12, 14, 10, 12}
	applyColumnWidths(f, sheetOperators, widths)
	return freezeTopRow(f, sheetOperators)
}

func writeDailySheet(f *excelize.File, st excelStyles, rows []DailyOperatorRow) ([]operatorChartSpan, error) {
	headers := []string{
		"采集人员", "操作日期", "人员-日期",
		"合格时长", "不合格时长", "待质检时长", "总时长",
		"合格时长(小时)", "不合格时长(小时)",
		"合格条数", "不合格条数", "待质检条数", "总条数", "已质检合格率",
	}
	if err := writeHeaderRow(f, sheetDaily, st.header, headers); err != nil {
		return nil, err
	}

	var spans []operatorChartSpan
	for idx, row := range rows {
		r := idx + 2
		if len(spans) == 0 || spans[len(spans)-1].operator != row.OperatorCode {
			spans = append(spans, operatorChartSpan{operator: row.OperatorCode, startRow: r, endRow: r})
		} else {
			spans[len(spans)-1].endRow = r
		}

		_ = f.SetCellValue(sheetDaily, cellRef(1, r), row.OperatorCode)
		if dt, ok := parseDateCell(row.OperateDate); ok {
			_ = f.SetCellValue(sheetDaily, cellRef(2, r), dt)
			_ = f.SetCellStyle(sheetDaily, cellRef(2, r), cellRef(2, r), st.date)
		} else {
			_ = f.SetCellValue(sheetDaily, cellRef(2, r), row.OperateDate)
			_ = f.SetCellStyle(sheetDaily, cellRef(2, r), cellRef(2, r), st.text)
		}
		_ = f.SetCellValue(sheetDaily, cellRef(3, r), fmt.Sprintf("%s | %s", row.OperatorCode, row.OperateDate))
		_ = f.SetCellValue(sheetDaily, cellRef(4, r), nsToExcelDuration(row.PassDurationNS))
		_ = f.SetCellValue(sheetDaily, cellRef(5, r), nsToExcelDuration(row.FailDurationNS))
		_ = f.SetCellValue(sheetDaily, cellRef(6, r), nsToExcelDuration(row.PendingDurationNS))
		_ = f.SetCellValue(sheetDaily, cellRef(7, r), nsToExcelDuration(row.TotalDurationNS))
		_ = f.SetCellValue(sheetDaily, cellRef(8, r), float64(row.PassDurationNS)/float64(time.Hour))
		_ = f.SetCellValue(sheetDaily, cellRef(9, r), float64(row.FailDurationNS)/float64(time.Hour))
		_ = f.SetCellValue(sheetDaily, cellRef(10, r), row.PassCount)
		_ = f.SetCellValue(sheetDaily, cellRef(11, r), row.FailCount)
		_ = f.SetCellValue(sheetDaily, cellRef(12, r), row.PendingCount)
		_ = f.SetCellValue(sheetDaily, cellRef(13, r), row.TotalCount)
		_ = f.SetCellValue(sheetDaily, cellRef(14, r), row.InspectedPassRate/100)

		_ = f.SetCellStyle(sheetDaily, cellRef(1, r), cellRef(1, r), st.text)
		_ = f.SetCellStyle(sheetDaily, cellRef(3, r), cellRef(3, r), st.text)
		for _, col := range []int{4, 5, 6, 7} {
			_ = f.SetCellStyle(sheetDaily, cellRef(col, r), cellRef(col, r), st.duration)
		}
		for _, col := range []int{8, 9} {
			_ = f.SetCellStyle(sheetDaily, cellRef(col, r), cellRef(col, r), st.hours)
		}
		for _, col := range []int{10, 11, 12, 13} {
			_ = f.SetCellStyle(sheetDaily, cellRef(col, r), cellRef(col, r), st.integer)
		}
		_ = f.SetCellStyle(sheetDaily, cellRef(14, r), cellRef(14, r), st.percent)
	}

	widths := []float64{14, 14, 22, 14, 14, 14, 14, 16, 18, 10, 12, 12, 10, 14}
	applyColumnWidths(f, sheetDaily, widths)
	return spans, freezeTopRow(f, sheetDaily)
}

func writeChartsSheet(f *excelize.File, totalDailyRows int, spans []operatorChartSpan) error {
	if totalDailyRows == 0 {
		_ = f.SetCellValue(sheetCharts, "A1", "当前筛选条件下暂无每日采集数据，无法生成柱状图。")
		return nil
	}

	lastRow := totalDailyRows + 1
	// 1. 总览堆积柱状图：每人每天一根柱，直观看合格与不合格时长构成
	if err := addDurationBarChart(
		f,
		"B2",
		fmt.Sprintf("'%s'!$C$2:$C$%d", sheetDaily, lastRow),
		fmt.Sprintf("'%s'!$H$2:$H$%d", sheetDaily, lastRow),
		fmt.Sprintf("'%s'!$I$2:$I$%d", sheetDaily, lastRow),
		"各采集人员每日合格 / 不合格时长（小时，堆积）",
		false,
		960,
		380,
	); err != nil {
		return err
	}

	// 2. 分人员独立堆积柱状图：按日期展示合格与不合格时长构成
	anchorRow := 23
	for _, sp := range spans {
		anchor := fmt.Sprintf("B%d", anchorRow)
		if err := addDurationBarChart(
			f,
			anchor,
			fmt.Sprintf("'%s'!$B$%d:$B$%d", sheetDaily, sp.startRow, sp.endRow),
			fmt.Sprintf("'%s'!$H$%d:$H$%d", sheetDaily, sp.startRow, sp.endRow),
			fmt.Sprintf("'%s'!$I$%d:$I$%d", sheetDaily, sp.startRow, sp.endRow),
			fmt.Sprintf("%s 每日合格 / 不合格时长（小时，堆积）", sp.operator),
			true,
			860,
			320,
		); err != nil {
			return err
		}
		anchorRow += 18
	}
	return nil
}

func addDurationBarChart(f *excelize.File, anchorCell string, categoriesRef string, passRef string, failRef string, title string, dateCategories bool, width uint, height uint) error {
	chart := &excelize.Chart{
		Type: excelize.ColStacked,
		Series: []excelize.ChartSeries{
			{
				Name:       fmt.Sprintf("'%s'!$H$1", sheetDaily),
				Categories: categoriesRef,
				Values:     passRef,
				Fill:       excelize.Fill{Type: "pattern", Color: []string{"2E7D32"}, Pattern: 1},
			},
			{
				Name:       fmt.Sprintf("'%s'!$I$1", sheetDaily),
				Categories: categoriesRef,
				Values:     failRef,
				Fill:       excelize.Fill{Type: "pattern", Color: []string{"C62828"}, Pattern: 1},
			},
		},
		Title: excelize.ChartTitle{
			Paragraph: []excelize.RichTextRun{{Text: title}},
		},
		Dimension: excelize.ChartDimension{
			Width:  width,
			Height: height,
		},
		Legend: excelize.ChartLegend{
			Position: "top",
		},
		PlotArea: excelize.ChartPlotArea{
			ShowVal: true,
			NumFmt: excelize.ChartNumFmt{CustomNumFmt: "0.0", SourceLinked: false},
		},
		YAxis: excelize.ChartAxis{
			NumFmt: excelize.ChartNumFmt{CustomNumFmt: "0.0", SourceLinked: false},
			Title: excelize.ChartTitle{
				Paragraph: []excelize.RichTextRun{{Text: "时长（小时）"}},
			},
		},
	}
	// 每人独立图的横轴引用 Excel 原生日期数值，显式指定日期格式，避免显示为日期序列号。
	if dateCategories {
		chart.XAxis = excelize.ChartAxis{
			NumFmt: excelize.ChartNumFmt{CustomNumFmt: "yyyy-mm-dd", SourceLinked: false},
		}
	}
	return f.AddChart(sheetCharts, anchorCell, chart)
}

func (s *Store) queryExcelEpisodeRows(filter StatsFilter) ([]ExcelEpisodeRow, error) {
	whereClause, args := buildFilterWhere(filter)
	rows, err := s.db.Query(`
		SELECT
			episode_id, task_dir, task_code, task_name, site_code,
			operate_time, operate_date,
			operator_code, matched_schedule_rule, schedule_warning, dir_operator_suffix,
			qc_status, qc_status_source, uploaded,
			primary_topic, primary_duration_ns, primary_frame_count,
			global_duration_ns, qc_duration_seconds,
			scan_status, scan_error, primary_fin_file, fin_file_size,
			inspector_username, inspector_supplier,
			inspection_started_at, inspection_ended_at,
			upload_id, upload_prefix, upload_completed_at,
			device_sn, robot_id, scene_name,
			first_seen_at, last_seen_at
		FROM episodes
	`+whereClause+` ORDER BY operate_unix_ns DESC, episode_id DESC`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]ExcelEpisodeRow, 0, 64)
	for rows.Next() {
		var r ExcelEpisodeRow
		var uploadedInt int
		if err := rows.Scan(
			&r.EpisodeID, &r.TaskDir, &r.TaskCode, &r.TaskName, &r.SiteCode,
			&r.OperateTime, &r.OperateDate,
			&r.OperatorCode, &r.MatchedScheduleRule, &r.ScheduleWarning, &r.DirOperatorSuffix,
			&r.QCStatus, &r.QCStatusSource, &uploadedInt,
			&r.PrimaryTopic, &r.PrimaryDurationNS, &r.PrimaryFrameCount,
			&r.GlobalDurationNS, &r.QCDurationSeconds,
			&r.ScanStatus, &r.ScanError, &r.PrimaryFinFile, &r.FinFileSize,
			&r.InspectorUsername, &r.InspectorSupplier,
			&r.InspectionStartedAt, &r.InspectionEndedAt,
			&r.UploadID, &r.UploadPrefix, &r.UploadCompletedAt,
			&r.DeviceSN, &r.RobotID, &r.SceneName,
			&r.FirstSeenAt, &r.LastSeenAt,
		); err != nil {
			return nil, err
		}
		r.Uploaded = uploadedInt == 1
		out = append(out, r)
	}
	return out, rows.Err()
}

func formatLiveStatusExcelLabel(status string, uploaded bool) string {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "completed":
		return "已上传"
	case "uploading":
		return "正在上传"
	case "preparing":
		return "准备中"
	case "verifying":
		return "校验确认中"
	case "queued":
		return "排队中"
	case "paused":
		return "已暂停"
	case "error":
		return "失败异常"
	case "offline":
		return "连接中断"
	default:
		if uploaded {
			return "已上传"
		}
		return "未上传"
	}
}

func writeEpisodesSheetRows(f *excelize.File, st excelStyles, episodes []ExcelEpisodeRow, includeCloudColumns bool) error {
	// 数据明细前 36 列保持固定坐标，且严禁导出相对路径、来源桶、时间来源及归属来源列
	headers := []string{
		"数据唯一ID", "任务目录", "标准任务号", "任务名称", "站点号",
		"操作时间", "操作日期",
		"采集人员", "命中排班规则", "排班提醒", "目录后缀人员",
		"质检状态", "质检状态来源", "是否已上传",
		"主视频Topic", "主视频时长", "主视频时长(秒)", "主视频帧数",
		"MCAP全局时长(秒)", "qc_record采集时长(秒)",
		"扫描状态", "扫描异常", "主FIN文件", "FIN大小(字节)",
		"质检员", "质检供应商",
		"质检开始时间", "质检结束时间",
		"UploadID", "OSS前缀", "上传完成时间",
		"设备SN", "机器人ID", "场景名称",
		"首次入库时间", "最近更新时间",
	}
	widths := []float64{
		36, 22, 12, 18, 10,
		20, 13,
		12, 22, 32, 12,
		10, 16, 10,
		30, 14, 14, 12,
		16, 18,
		12, 20, 28, 14,
		12, 14,
		20, 20,
		24, 28, 20,
		18, 14, 16,
		20, 20,
	}
	if includeCloudColumns {
		headers = append(headers,
			"实时上传状态", "上传进度", "实时上传速度(MB/s)", "失败原因", "来源客户端",
		)
		widths = append(widths, 14, 12, 18, 36, 30)
	}
	if err := writeHeaderRow(f, sheetEpisodes, st.header, headers); err != nil {
		return err
	}

	rowIdx := 2
	for _, r := range episodes {
		uploadedLabel := "未上传"
		if r.Uploaded {
			uploadedLabel = "已上传"
		}

		_ = f.SetCellValue(sheetEpisodes, cellRef(1, rowIdx), r.EpisodeID)
		_ = f.SetCellValue(sheetEpisodes, cellRef(2, rowIdx), r.TaskDir)
		_ = f.SetCellValue(sheetEpisodes, cellRef(3, rowIdx), r.TaskCode)
		_ = f.SetCellValue(sheetEpisodes, cellRef(4, rowIdx), r.TaskName)
		_ = f.SetCellValue(sheetEpisodes, cellRef(5, rowIdx), r.SiteCode)
		setExcelDateTimeCell(f, sheetEpisodes, cellRef(6, rowIdx), r.OperateTime, st.datetime, st.text)
		setExcelDateCell(f, sheetEpisodes, cellRef(7, rowIdx), r.OperateDate, st.date, st.text)
		_ = f.SetCellValue(sheetEpisodes, cellRef(8, rowIdx), r.OperatorCode)
		_ = f.SetCellValue(sheetEpisodes, cellRef(9, rowIdx), r.MatchedScheduleRule)
		_ = f.SetCellValue(sheetEpisodes, cellRef(10, rowIdx), r.ScheduleWarning)
		_ = f.SetCellValue(sheetEpisodes, cellRef(11, rowIdx), r.DirOperatorSuffix)
		_ = f.SetCellValue(sheetEpisodes, cellRef(12, rowIdx), r.QCStatus)
		_ = f.SetCellValue(sheetEpisodes, cellRef(13, rowIdx), r.QCStatusSource)
		_ = f.SetCellValue(sheetEpisodes, cellRef(14, rowIdx), uploadedLabel)
		_ = f.SetCellValue(sheetEpisodes, cellRef(15, rowIdx), r.PrimaryTopic)
		_ = f.SetCellValue(sheetEpisodes, cellRef(16, rowIdx), nsToExcelDuration(r.PrimaryDurationNS))
		_ = f.SetCellValue(sheetEpisodes, cellRef(17, rowIdx), float64(r.PrimaryDurationNS)/1e9)
		_ = f.SetCellValue(sheetEpisodes, cellRef(18, rowIdx), r.PrimaryFrameCount)
		_ = f.SetCellValue(sheetEpisodes, cellRef(19, rowIdx), float64(r.GlobalDurationNS)/1e9)
		_ = f.SetCellValue(sheetEpisodes, cellRef(20, rowIdx), r.QCDurationSeconds)
		_ = f.SetCellValue(sheetEpisodes, cellRef(21, rowIdx), r.ScanStatus)
		_ = f.SetCellValue(sheetEpisodes, cellRef(22, rowIdx), r.ScanError)
		_ = f.SetCellValue(sheetEpisodes, cellRef(23, rowIdx), r.PrimaryFinFile)
		_ = f.SetCellValue(sheetEpisodes, cellRef(24, rowIdx), r.FinFileSize)
		_ = f.SetCellValue(sheetEpisodes, cellRef(25, rowIdx), r.InspectorUsername)
		_ = f.SetCellValue(sheetEpisodes, cellRef(26, rowIdx), r.InspectorSupplier)
		setExcelDateTimeCell(f, sheetEpisodes, cellRef(27, rowIdx), r.InspectionStartedAt, st.datetime, st.text)
		setExcelDateTimeCell(f, sheetEpisodes, cellRef(28, rowIdx), r.InspectionEndedAt, st.datetime, st.text)
		_ = f.SetCellValue(sheetEpisodes, cellRef(29, rowIdx), r.UploadID)
		_ = f.SetCellValue(sheetEpisodes, cellRef(30, rowIdx), r.UploadPrefix)
		setExcelDateTimeCell(f, sheetEpisodes, cellRef(31, rowIdx), r.UploadCompletedAt, st.datetime, st.text)
		_ = f.SetCellValue(sheetEpisodes, cellRef(32, rowIdx), r.DeviceSN)
		_ = f.SetCellValue(sheetEpisodes, cellRef(33, rowIdx), r.RobotID)
		_ = f.SetCellValue(sheetEpisodes, cellRef(34, rowIdx), r.SceneName)
		setExcelDateTimeCell(f, sheetEpisodes, cellRef(35, rowIdx), r.FirstSeenAt, st.datetime, st.text)
		setExcelDateTimeCell(f, sheetEpisodes, cellRef(36, rowIdx), r.LastSeenAt, st.datetime, st.text)

		if r.ScheduleWarning != "" {
			_ = f.SetCellStyle(sheetEpisodes, cellRef(10, rowIdx), cellRef(10, rowIdx), st.warn)
		}
		_ = f.SetCellStyle(sheetEpisodes, cellRef(16, rowIdx), cellRef(16, rowIdx), st.duration)
		_ = f.SetCellStyle(sheetEpisodes, cellRef(17, rowIdx), cellRef(17, rowIdx), st.seconds)
		_ = f.SetCellStyle(sheetEpisodes, cellRef(18, rowIdx), cellRef(18, rowIdx), st.integer)
		_ = f.SetCellStyle(sheetEpisodes, cellRef(19, rowIdx), cellRef(20, rowIdx), st.seconds)
		_ = f.SetCellStyle(sheetEpisodes, cellRef(24, rowIdx), cellRef(24, rowIdx), st.integer)

		if includeCloudColumns {
			_ = f.SetCellValue(sheetEpisodes, cellRef(37, rowIdx), formatLiveStatusExcelLabel(r.LiveStatus, r.Uploaded))
			_ = f.SetCellValue(sheetEpisodes, cellRef(38, rowIdx), r.UploadProgress)
			_ = f.SetCellValue(sheetEpisodes, cellRef(39, rowIdx), r.UploadSpeedBPS/(1024*1024))
			_ = f.SetCellValue(sheetEpisodes, cellRef(40, rowIdx), r.FailureReason)
			_ = f.SetCellValue(sheetEpisodes, cellRef(41, rowIdx), r.SourceClientDisplay)

			_ = f.SetCellStyle(sheetEpisodes, cellRef(37, rowIdx), cellRef(37, rowIdx), st.text)
			_ = f.SetCellStyle(sheetEpisodes, cellRef(38, rowIdx), cellRef(38, rowIdx), st.percent)
			_ = f.SetCellStyle(sheetEpisodes, cellRef(39, rowIdx), cellRef(39, rowIdx), st.seconds)
			if strings.TrimSpace(r.FailureReason) != "" {
				_ = f.SetCellStyle(sheetEpisodes, cellRef(40, rowIdx), cellRef(40, rowIdx), st.warn)
			} else {
				_ = f.SetCellStyle(sheetEpisodes, cellRef(40, rowIdx), cellRef(40, rowIdx), st.text)
			}
			_ = f.SetCellStyle(sheetEpisodes, cellRef(41, rowIdx), cellRef(41, rowIdx), st.text)
		}

		rowIdx++
	}

	applyColumnWidths(f, sheetEpisodes, widths)
	return freezeTopRow(f, sheetEpisodes)
}

func writeHeaderRow(f *excelize.File, sheet string, styleID int, headers []string) error {
	for i, h := range headers {
		ref := cellRef(i+1, 1)
		if err := f.SetCellValue(sheet, ref, h); err != nil {
			return err
		}
	}
	if len(headers) > 0 {
		if err := f.SetCellStyle(sheet, cellRef(1, 1), cellRef(len(headers), 1), styleID); err != nil {
			return err
		}
		_ = f.SetRowHeight(sheet, 1, 24)
	}
	return nil
}

func applyColumnWidths(f *excelize.File, sheet string, widths []float64) {
	for i, w := range widths {
		colName, err := excelize.ColumnNumberToName(i + 1)
		if err != nil {
			continue
		}
		_ = f.SetColWidth(sheet, colName, colName, w)
	}
}

func freezeTopRow(f *excelize.File, sheet string) error {
	return f.SetPanes(sheet, &excelize.Panes{
		Freeze:      true,
		YSplit:      1,
		TopLeftCell: "A2",
		ActivePane:  "bottomLeft",
	})
}

func cellRef(col int, row int) string {
	ref, _ := excelize.CoordinatesToCellName(col, row)
	return ref
}

func nsToExcelDuration(ns int64) float64 {
	if ns <= 0 {
		return 0
	}
	return float64(ns) / float64(24*time.Hour)
}

func setExcelDateCell(f *excelize.File, sheet string, cell string, raw string, dateStyle int, textStyle int) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return
	}
	if dt, ok := parseDateCell(trimmed); ok {
		_ = f.SetCellValue(sheet, cell, dt)
		_ = f.SetCellStyle(sheet, cell, cell, dateStyle)
		return
	}
	_ = f.SetCellValue(sheet, cell, trimmed)
	_ = f.SetCellStyle(sheet, cell, cell, textStyle)
}

func setExcelDateTimeCell(f *excelize.File, sheet string, cell string, raw string, dtStyle int, textStyle int) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return
	}
	if dt, ok := parseDateTimeCell(trimmed); ok {
		_ = f.SetCellValue(sheet, cell, dt)
		_ = f.SetCellStyle(sheet, cell, cell, dtStyle)
		return
	}
	_ = f.SetCellValue(sheet, cell, trimmed)
	_ = f.SetCellStyle(sheet, cell, cell, textStyle)
}

func parseDateCell(raw string) (time.Time, bool) {
	t, err := time.ParseInLocation("2006-01-02", strings.TrimSpace(raw), time.UTC)
	if err != nil {
		return time.Time{}, false
	}
	return t, true
}

// parseDateTimeCell 将本地时间或 ISO8601 时间转换为无时区偏差的本地钟面 time.UTC，供 Excel 原生时间格式显示
func parseDateTimeCell(raw string) (time.Time, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return time.Time{}, false
	}

	// RFC3339 / ISO8601（带 Z 或偏移量）转为本地时区后按钟面时间构造 UTC，避免 Excel 显示减 8 小时
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339} {
		if t, err := time.Parse(layout, trimmed); err == nil {
			loc := t.In(time.Local)
			return time.Date(loc.Year(), loc.Month(), loc.Day(), loc.Hour(), loc.Minute(), loc.Second(), 0, time.UTC), true
		}
	}

	// 本地时间字符串（如 2026-12-09 09:55:38.942）直接按钟面时间构造
	for _, layout := range []string{"2006-01-02 15:04:05.000", "2006-01-02 15:04:05"} {
		if t, err := time.ParseInLocation(layout, trimmed, time.UTC); err == nil {
			return time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), 0, time.UTC), true
		}
	}
	return time.Time{}, false
}