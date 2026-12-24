package cloudpg

import (
	"context"
	"io"
	"time"

	"mcap-time/internal/statsdb"
)

// WriteStatsExcel 按当前筛选条件从云端 PostgreSQL 生成 4-Sheet Excel (.xlsx) 报表（明细追加云端实时状态与来源客户端列）
func (m *Manager) WriteStatsExcel(ctx context.Context, w io.Writer, filter statsdb.StatsFilter) error {
	summary, err := m.QuerySummary(ctx, filter)
	if err != nil {
		return err
	}
	dailyRows, err := m.QueryDailyOperatorSummary(ctx, filter)
	if err != nil {
		return err
	}
	episodes, err := m.queryCloudExcelEpisodeRows(ctx, filter)
	if err != nil {
		return err
	}
	return statsdb.WriteExcelReport(w, statsdb.ExcelReportData{
		Operators:           summary.Operators,
		DailyRows:           dailyRows,
		Episodes:            episodes,
		IncludeCloudColumns: true,
	})
}

func (m *Manager) queryCloudExcelEpisodeRows(ctx context.Context, filter statsdb.StatsFilter) ([]statsdb.ExcelEpisodeRow, error) {
	pool, err := m.currentPool()
	if err != nil {
		return nil, err
	}
	qCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()

	whereClause, args := buildPGFilterWhere(filter)
	rows, err := pool.Query(qCtx, `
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
			first_seen_at, last_seen_at,
			`+effectiveLiveStatusExpr+`, upload_progress, `+effectiveSpeedExpr+`,
			failure_reason, source_client_id, source_hostname, source_local_ip, source_upload_username
		FROM mcap_episodes
	`+whereClause+` ORDER BY operate_unix_ns DESC, episode_id DESC`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]statsdb.ExcelEpisodeRow, 0, 128)
	for rows.Next() {
		var r statsdb.ExcelEpisodeRow
		var uploadedInt int
		var firstSeenAt, lastSeenAt time.Time
		var clientID, host, localIP, username string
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
			&firstSeenAt, &lastSeenAt,
			&r.LiveStatus, &r.UploadProgress, &r.UploadSpeedBPS,
			&r.FailureReason, &clientID, &host, &localIP, &username,
		); err != nil {
			return nil, err
		}
		r.Uploaded = uploadedInt == 1
		r.FirstSeenAt = firstSeenAt.In(time.Local).Format(time.RFC3339)
		r.LastSeenAt = lastSeenAt.In(time.Local).Format(time.RFC3339)
		if clientID != "" || host != "" || username != "" {
			r.SourceClientDisplay = formatClientLabel(clientID, host, localIP, username)
		}
		out = append(out, r)
	}
	return out, rows.Err()
}
