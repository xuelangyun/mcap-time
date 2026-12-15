package statsdb

import (
	"encoding/csv"
	"fmt"
	"io"
	"strings"
)

var utf8BOM = []byte{0xEF, 0xBB, 0xBF}

// WriteOperatorsCSV 按筛选条件导出人员时长汇总报表（含 UTF-8 BOM，严格按主视频 Topic 精确时长）
func (s *Store) WriteOperatorsCSV(w io.Writer, filter StatsFilter) error {
	summary, err := s.QuerySummary(filter)
	if err != nil {
		return err
	}

	if _, err := w.Write(utf8BOM); err != nil {
		return err
	}
	cw := csv.NewWriter(w)
	header := []string{
		"采集人员", "总条数", "总时长(HH:MM:SS)", "总时长(秒)",
		"合格条数", "合格时长(HH:MM:SS)", "合格时长(秒)",
		"不合格条数", "不合格时长(HH:MM:SS)", "不合格时长(秒)",
		"待质检条数", "待质检时长(HH:MM:SS)", "待质检时长(秒)",
		"已质检合格率(%)", "全部条目合格占比(%)",
		"已上传条数", "已上传时长(HH:MM:SS)", "已上传时长(秒)",
		"工作天数", "参与任务数",
	}
	if err := cw.Write(header); err != nil {
		return err
	}

	for _, row := range summary.Operators {
		rec := []string{
			safeCSVCell(row.OperatorCode),
			fmt.Sprintf("%d", row.TotalCount),
			formatDurationHMS(row.TotalDurationNS),
			formatDurationSeconds(row.TotalDurationNS),
			fmt.Sprintf("%d", row.PassCount),
			formatDurationHMS(row.PassDurationNS),
			formatDurationSeconds(row.PassDurationNS),
			fmt.Sprintf("%d", row.FailCount),
			formatDurationHMS(row.FailDurationNS),
			formatDurationSeconds(row.FailDurationNS),
			fmt.Sprintf("%d", row.PendingCount),
			formatDurationHMS(row.PendingDurationNS),
			formatDurationSeconds(row.PendingDurationNS),
			fmt.Sprintf("%.2f", row.InspectedPassRate),
			fmt.Sprintf("%.2f", row.TotalPassRatio),
			fmt.Sprintf("%d", row.UploadedCount),
			formatDurationHMS(row.UploadedDurationNS),
			formatDurationSeconds(row.UploadedDurationNS),
			fmt.Sprintf("%d", row.WorkDays),
			fmt.Sprintf("%d", row.TaskCount),
		}
		if err := cw.Write(rec); err != nil {
			return err
		}
	}

	cw.Flush()
	return cw.Error()
}

// WriteEpisodesCSV 按筛选条件流式导出全量单条详细记录 CSV（含 UTF-8 BOM）
func (s *Store) WriteEpisodesCSV(w io.Writer, filter StatsFilter) error {
	whereClause, args := buildFilterWhere(filter)
	rows, err := s.db.Query(`
		SELECT
			episode_id, task_dir, task_code, task_name, site_code,
			operate_time, operate_date, operate_time_source,
			operator_code, operator_source, matched_schedule_rule, dir_operator_suffix,
			qc_status, qc_status_source, uploaded,
			primary_topic, primary_duration_ns, primary_frame_count,
			global_duration_ns, qc_duration_seconds,
			scan_status, scan_error, primary_fin_file, fin_file_size,
			inspector_username, inspector_supplier,
			inspection_started_at, inspection_ended_at,
			upload_id, upload_prefix, upload_completed_at,
			device_sn, robot_id, scene_name,
			relative_path, source_bucket, first_seen_at, last_seen_at
		FROM episodes
	`+whereClause+` ORDER BY operate_unix_ns DESC, episode_id DESC`, args...)
	if err != nil {
		return err
	}
	defer rows.Close()

	if _, err := w.Write(utf8BOM); err != nil {
		return err
	}
	cw := csv.NewWriter(w)
	header := []string{
		"数据唯一ID", "任务目录", "标准任务号", "任务名称", "站点号",
		"操作时间", "操作日期", "时间来源",
		"采集人员", "归属来源", "命中排班规则", "目录后缀人员",
		"质检状态", "质检状态来源", "是否已上传",
		"主视频Topic", "主视频时长(HH:MM:SS)", "主视频时长(秒)", "主视频帧数",
		"MCAP全局时长(秒)", "qc_record采集时长(秒)",
		"扫描状态", "扫描异常", "主FIN文件", "FIN大小(字节)",
		"质检员", "质检供应商",
		"质检开始时间", "质检结束时间",
		"UploadID", "OSS前缀", "上传完成时间",
		"设备SN", "机器人ID", "场景名称",
		"相对路径", "来源桶", "首次入库时间", "最近更新时间",
	}
	if err := cw.Write(header); err != nil {
		return err
	}

	for rows.Next() {
		var (
			episodeID, taskDir, taskCode, taskName, siteCode                  string
			operateTime, operateDate, opTimeSource                            string
			operatorCode, operatorSource, matchedRule, dirSuffix              string
			qcStatus, qcStatusSource                                          string
			uploadedInt                                                       int
			primaryTopic, scanStatus, scanError, primaryFin                   string
			primaryDurNS, primaryFrames, globalDurNS, finSize                 int64
			qcDurSec                                                          float64
			inspectorUser, inspectorSupplier, insStart, insEnd                string
			uploadID, uploadPrefix, uploadCompletedAt                         string
			deviceSN, robotID, sceneName, relPath, bucket, first, last        string
		)
		if err := rows.Scan(
			&episodeID, &taskDir, &taskCode, &taskName, &siteCode,
			&operateTime, &operateDate, &opTimeSource,
			&operatorCode, &operatorSource, &matchedRule, &dirSuffix,
			&qcStatus, &qcStatusSource, &uploadedInt,
			&primaryTopic, &primaryDurNS, &primaryFrames,
			&globalDurNS, &qcDurSec,
			&scanStatus, &scanError, &primaryFin, &finSize,
			&inspectorUser, &inspectorSupplier,
			&insStart, &insEnd,
			&uploadID, &uploadPrefix, &uploadCompletedAt,
			&deviceSN, &robotID, &sceneName,
			&relPath, &bucket, &first, &last,
		); err != nil {
			return err
		}

		uploadedLabel := "未上传"
		if uploadedInt == 1 {
			uploadedLabel = "已上传"
		}
		rec := []string{
			safeCSVCell(episodeID), safeCSVCell(taskDir), safeCSVCell(taskCode), safeCSVCell(taskName), safeCSVCell(siteCode),
			safeCSVCell(operateTime), safeCSVCell(operateDate), safeCSVCell(opTimeSource),
			safeCSVCell(operatorCode), safeCSVCell(operatorSource), safeCSVCell(matchedRule), safeCSVCell(dirSuffix),
			safeCSVCell(qcStatus), safeCSVCell(qcStatusSource), uploadedLabel,
			safeCSVCell(primaryTopic), formatDurationHMS(primaryDurNS), formatDurationSeconds(primaryDurNS), fmt.Sprintf("%d", primaryFrames),
			formatDurationSeconds(globalDurNS), fmt.Sprintf("%.3f", qcDurSec),
			safeCSVCell(scanStatus), safeCSVCell(scanError), safeCSVCell(primaryFin), fmt.Sprintf("%d", finSize),
			safeCSVCell(inspectorUser), safeCSVCell(inspectorSupplier),
			safeCSVCell(insStart), safeCSVCell(insEnd),
			safeCSVCell(uploadID), safeCSVCell(uploadPrefix), safeCSVCell(uploadCompletedAt),
			safeCSVCell(deviceSN), safeCSVCell(robotID), safeCSVCell(sceneName),
			safeCSVCell(relPath), safeCSVCell(bucket), safeCSVCell(first), safeCSVCell(last),
		}
		if err := cw.Write(rec); err != nil {
			return err
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}

	cw.Flush()
	return cw.Error()
}

// safeCSVCell 防止电子表格公式注入
func safeCSVCell(value string) string {
	if value == "" {
		return ""
	}
	if strings.HasPrefix(value, "=") || strings.HasPrefix(value, "+") || strings.HasPrefix(value, "-") || strings.HasPrefix(value, "@") {
		return "'" + value
	}
	return value
}

func formatDurationHMS(ns int64) string {
	if ns <= 0 {
		return "00:00:00"
	}
	totalSec := ns / 1e9
	h := totalSec / 3600
	m := (totalSec % 3600) / 60
	s := totalSec % 60
	return fmt.Sprintf("%02d:%02d:%02d", h, m, s)
}

func formatDurationSeconds(ns int64) string {
	if ns <= 0 {
		return "0.000"
	}
	return fmt.Sprintf("%.3f", float64(ns)/1e9)
}
