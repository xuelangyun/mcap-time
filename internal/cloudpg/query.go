package cloudpg

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"mcap-time/internal/statsdb"
)

// effectiveLiveStatusExpr 统一在 SQL 层计算 30 秒无心跳的离线超时状态
const effectiveLiveStatusExpr = `CASE
	WHEN uploaded = 1 THEN 'completed'
	WHEN live_status IN ('preparing', 'uploading', 'verifying')
	     AND live_updated_at < NOW() - INTERVAL '30 seconds' THEN 'offline'
	ELSE live_status
END`

// effectiveSpeedExpr 统一在 SQL 层计算有效实时速度（仅未完成且处于 uploading 且 30 秒内有心跳时计入，否则归零）
const effectiveSpeedExpr = `CASE
	WHEN uploaded = 0 AND live_status = 'uploading'
	     AND live_updated_at >= NOW() - INTERVAL '30 seconds' THEN upload_speed_bps
	ELSE 0
END`

// IsNotFound 判断错误是否为云端 PG 未找到记录错误
func IsNotFound(err error) bool {
	return errors.Is(err, pgx.ErrNoRows)
}

// QuerySummary 查询云端集中统计看板 KPI（严格按 primary_duration_ns）、按人员汇总及在线节点筛选项
func (m *Manager) QuerySummary(ctx context.Context, filter statsdb.StatsFilter) (statsdb.StatsSummaryResponse, error) {
	var resp statsdb.StatsSummaryResponse
	pool, err := m.currentPool()
	if err != nil {
		return resp, err
	}
	qCtx, cancel := context.WithTimeout(ctx, DefaultQueryTimeout)
	defer cancel()

	whereClause, args := buildPGFilterWhere(filter)
	queryKPI := `
		SELECT
			COUNT(1),
			COALESCE(SUM(primary_duration_ns), 0),
			COALESCE(SUM(CASE WHEN qc_status = 'pass' THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN qc_status = 'pass' THEN primary_duration_ns ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN qc_status = 'fail' THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN qc_status = 'fail' THEN primary_duration_ns ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN qc_status = 'pending' THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN qc_status = 'pending' THEN primary_duration_ns ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN uploaded = 1 THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN uploaded = 1 THEN primary_duration_ns ELSE 0 END), 0),
			COUNT(DISTINCT CASE WHEN operator_code <> '' THEN operator_code END),
			COUNT(DISTINCT CASE WHEN COALESCE(NULLIF(task_code, ''), task_dir) <> '' THEN COALESCE(NULLIF(task_code, ''), task_dir) END),
			COALESCE(SUM(CASE WHEN (` + effectiveLiveStatusExpr + `) IN ('preparing', 'uploading', 'verifying') THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN (` + effectiveLiveStatusExpr + `) = 'queued' THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN failure_reason <> '' OR (` + effectiveLiveStatusExpr + `) = 'error' OR (scan_status <> 'ok' AND scan_status <> '') THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN (` + effectiveLiveStatusExpr + `) = 'offline' THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(` + effectiveSpeedExpr + `), 0)
		FROM mcap_episodes
	` + whereClause

	var episodesSpeedSum float64
	if err := pool.QueryRow(qCtx, queryKPI, args...).Scan(
		&resp.KPI.TotalCount,
		&resp.KPI.TotalDurationNS,
		&resp.KPI.PassCount,
		&resp.KPI.PassDurationNS,
		&resp.KPI.FailCount,
		&resp.KPI.FailDurationNS,
		&resp.KPI.PendingCount,
		&resp.KPI.PendingDurationNS,
		&resp.KPI.UploadedCount,
		&resp.KPI.UploadedDurationNS,
		&resp.KPI.OperatorCount,
		&resp.KPI.TaskCount,
		&resp.KPI.UploadingCount,
		&resp.KPI.QueuedCount,
		&resp.KPI.FailedCount,
		&resp.KPI.OfflineCount,
		&episodesSpeedSum,
	); err != nil {
		return resp, err
	}
	resp.KPI.InspectedPassRate, resp.KPI.TotalPassRatio = calcCloudRates(resp.KPI.PassCount, resp.KPI.FailCount, resp.KPI.TotalCount)
	resp.KPI.PGSyncedCount = resp.KPI.TotalCount
	resp.KPI.PGPendingCount = 0

	// 统计在线客户端数（45 秒心跳容错）与活跃节点实测总上传速率（与明细 30 秒离线超时窗口严格对齐，且要求 active_uploads > 0）
	var onlineNodes int
	var nodeSpeedSum float64
	nodeQuery := `
		SELECT
			COUNT(1) FILTER (WHERE last_heartbeat_at >= NOW() - INTERVAL '45 seconds'),
			COALESCE(SUM(total_speed_bps) FILTER (WHERE last_heartbeat_at >= NOW() - INTERVAL '30 seconds' AND active_uploads > 0), 0)
		FROM mcap_client_nodes
	`
	var nodeArgs []any
	if clientVal := strings.TrimSpace(filter.ClientFilter); clientVal != "" {
		nodeQuery += ` WHERE client_id = $1 OR upload_username = $1`
		nodeArgs = append(nodeArgs, clientVal)
	}
	if err := pool.QueryRow(qCtx, nodeQuery, nodeArgs...).Scan(&onlineNodes, &nodeSpeedSum); err == nil {
		resp.KPI.OnlineClientCount = onlineNodes
		resp.KPI.GlobalSpeedBPS = resolveGlobalSpeedBPS(resp.KPI.UploadingCount, hasEpisodeLevelFilter(filter), nodeSpeedSum, episodesSpeedSum)
	} else {
		resp.KPI.GlobalSpeedBPS = resolveGlobalSpeedBPS(resp.KPI.UploadingCount, true, 0, episodesSpeedSum)
	}

	queryOperators := `
		SELECT
			operator_code,
			COUNT(1),
			COALESCE(SUM(primary_duration_ns), 0),
			COALESCE(SUM(CASE WHEN qc_status = 'pass' THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN qc_status = 'pass' THEN primary_duration_ns ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN qc_status = 'fail' THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN qc_status = 'fail' THEN primary_duration_ns ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN qc_status = 'pending' THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN qc_status = 'pending' THEN primary_duration_ns ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN uploaded = 1 THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN uploaded = 1 THEN primary_duration_ns ELSE 0 END), 0),
			COUNT(DISTINCT CASE WHEN operate_date <> '' THEN operate_date END),
			COUNT(DISTINCT CASE WHEN COALESCE(NULLIF(task_code, ''), task_dir) <> '' THEN COALESCE(NULLIF(task_code, ''), task_dir) END)
		FROM mcap_episodes
	` + whereClause + `
		GROUP BY operator_code
		ORDER BY SUM(CASE WHEN qc_status = 'pass' THEN primary_duration_ns ELSE 0 END) DESC,
		         SUM(primary_duration_ns) DESC,
		         operator_code ASC
	`
	rows, err := pool.Query(qCtx, queryOperators, args...)
	if err != nil {
		return resp, err
	}
	defer rows.Close()

	resp.Operators = make([]statsdb.OperatorSummaryRow, 0, 16)
	for rows.Next() {
		var row statsdb.OperatorSummaryRow
		if err := rows.Scan(
			&row.OperatorCode,
			&row.TotalCount,
			&row.TotalDurationNS,
			&row.PassCount,
			&row.PassDurationNS,
			&row.FailCount,
			&row.FailDurationNS,
			&row.PendingCount,
			&row.PendingDurationNS,
			&row.UploadedCount,
			&row.UploadedDurationNS,
			&row.WorkDays,
			&row.TaskCount,
		); err != nil {
			return resp, err
		}
		row.InspectedPassRate, row.TotalPassRatio = calcCloudRates(row.PassCount, row.FailCount, row.TotalCount)
		resp.Operators = append(resp.Operators, row)
	}
	if err := rows.Err(); err != nil {
		return resp, err
	}

	opts, err := m.queryFilterOptions(qCtx, pool)
	if err != nil {
		return resp, err
	}
	resp.Options = opts
	return resp, nil
}

// QueryEpisodes 按筛选与分页条件查询云端集中数据明细列表
func (m *Manager) QueryEpisodes(ctx context.Context, filter statsdb.EpisodeListFilter) (statsdb.EpisodeListResponse, error) {
	page := filter.Page
	if page <= 0 {
		page = 1
	}
	pageSize := filter.PageSize
	if pageSize <= 0 {
		pageSize = 50
	}
	if pageSize > 500 {
		pageSize = 500
	}
	resp := statsdb.EpisodeListResponse{
		Page:     page,
		PageSize: pageSize,
		Items:    make([]statsdb.EpisodeListItem, 0),
	}

	pool, err := m.currentPool()
	if err != nil {
		return resp, err
	}
	qCtx, cancel := context.WithTimeout(ctx, DefaultQueryTimeout)
	defer cancel()

	whereClause, args := buildPGFilterWhere(filter.StatsFilter)
	if err := pool.QueryRow(qCtx, "SELECT COUNT(1) FROM mcap_episodes"+whereClause, args...).Scan(&resp.Total); err != nil {
		return resp, err
	}

	orderExpr := resolvePGOrderExpr(filter.SortBy, filter.SortOrder)
	offset := (page - 1) * pageSize
	limitIdx := len(args) + 1
	offsetIdx := len(args) + 2
	queryArgs := append(append([]any{}, args...), pageSize, offset)

	rows, err := pool.Query(qCtx, `
		SELECT
			episode_id, relative_path, source_bucket, task_dir, task_code, task_name,
			operate_time, operate_date, operator_code, operator_source, scan_status, qc_status, uploaded, upload_completed_at,
			primary_topic, primary_duration_ns, primary_frame_count, fin_file_size, inspector_username, schedule_warning, last_seen_at,
			`+effectiveLiveStatusExpr+`, upload_progress, transferred_bytes, upload_total_bytes, `+effectiveSpeedExpr+`,
			current_upload_file, failure_stage, failure_reason, live_updated_at,
			source_client_id, source_hostname, source_local_ip, source_upload_username
		FROM mcap_episodes
	`+whereClause+` ORDER BY `+orderExpr+fmt.Sprintf(" LIMIT $%d OFFSET $%d", limitIdx, offsetIdx), queryArgs...)
	if err != nil {
		return resp, err
	}
	defer rows.Close()

	for rows.Next() {
		var item statsdb.EpisodeListItem
		var uploadedInt int
		var lastSeenAt, liveUpdatedAt time.Time
		if err := rows.Scan(
			&item.EpisodeID, &item.RelativePath, &item.SourceBucket, &item.TaskDir, &item.TaskCode, &item.TaskName,
			&item.OperateTime, &item.OperateDate, &item.OperatorCode, &item.OperatorSource, &item.ScanStatus, &item.QCStatus, &uploadedInt, &item.UploadCompletedAt,
			&item.PrimaryTopic, &item.PrimaryDurationNS, &item.PrimaryFrameCount, &item.FinFileSize, &item.InspectorUsername, &item.ScheduleWarning, &lastSeenAt,
			&item.LiveStatus, &item.UploadProgress, &item.TransferredBytes, &item.UploadTotalBytes, &item.UploadSpeedBPS,
			&item.CurrentUploadFile, &item.FailureStage, &item.FailureReason, &liveUpdatedAt,
			&item.SourceClientID, &item.SourceHostname, &item.SourceLocalIP, &item.SourceUploadUsername,
		); err != nil {
			return resp, err
		}
		item.Uploaded = uploadedInt == 1
		item.LastSeenAt = lastSeenAt.In(time.Local).Format(time.RFC3339)
		item.LiveUpdatedAt = liveUpdatedAt.In(time.Local).Format(time.RFC3339)
		item.PGSynced = true
		item.PGSyncedAt = item.LastSeenAt
		resp.Items = append(resp.Items, item)
	}
	return resp, rows.Err()
}

// GetEpisodeDetail 按 episode_id 查询云端单条全量详情与视频通道明细
func (m *Manager) GetEpisodeDetail(ctx context.Context, episodeID string) (statsdb.EpisodeDetailResponse, error) {
	var d statsdb.EpisodeDetailResponse
	pool, err := m.currentPool()
	if err != nil {
		return d, err
	}
	qCtx, cancel := context.WithTimeout(ctx, DefaultQueryTimeout)
	defer cancel()

	var uploadedInt, passInt, failInt, hasQCInt, hasMetaInt, hasBeforeInt, hasYAMLInt, hasUploadInt int
	var firstSeenAt, lastSeenAt, liveUpdatedAt time.Time

	err = pool.QueryRow(qCtx, `
		SELECT
			e.episode_id, e.relative_path, e.source_bucket, e.task_dir, e.task_code, e.task_name,
			e.operate_time, e.operate_date, e.operator_code, e.operator_source, e.scan_status, e.qc_status, e.uploaded,
			e.primary_topic, e.primary_duration_ns, e.primary_frame_count, e.fin_file_size, e.inspector_username, e.schedule_warning, e.last_seen_at,
			e.site_code, e.dir_operator_suffix, e.operate_unix_ns, e.operate_time_source, e.matched_schedule_rule,
			e.scan_error, COALESCE(m.fin_files_json, '[]'), e.primary_fin_file, e.fin_mtime_ns,
			e.global_start_ns, e.global_end_ns, e.global_duration_ns, e.total_messages, e.video_topic_count,
			e.qc_status_source, e.has_pass_marker, e.has_fail_marker, e.marker_warning,
			e.has_qc_record, e.has_meta_json, e.has_meta_before_qc, e.has_metadata_yaml, e.has_upload_receipt,
			e.inspector_id, e.inspector_supplier, e.collector_id, e.collector_username, e.collector_supplier,
			e.inspection_started_at, e.inspection_updated_at, e.inspection_ended_at,
			e.qc_start_time_unix, e.qc_end_time_unix, e.qc_start_time_ns, e.qc_end_time_ns,
			e.qc_duration_seconds, e.qc_timing_source, COALESCE(m.qc_incomplete_fields_json, ''), COALESCE(m.qc_selected_items_json, ''),
			e.meta_task_id, COALESCE(m.task_instruction, ''), COALESCE(m.task_variation, ''), e.environment_id, e.scene_name,
			e.meta_operator_id, e.source_recording_id, e.device_sn, e.robot_id, e.robot_model, e.device_kit_id,
			e.software_baseline, e.sop_version, e.task_list_version, e.city, e.state_province, e.country,
			COALESCE(m.collection_items_json, ''), COALESCE(m.versions_json, ''),
			e.upload_status, e.upload_id, e.upload_prefix, e.upload_completed_at, COALESCE(m.upload_final_file, ''), COALESCE(m.upload_final_size, 0), COALESCE(m.upload_record_sha256, ''),
			COALESCE(m.metadata_parse_error, ''), e.first_seen_at, COALESCE(m.qc_record_raw, ''), COALESCE(m.meta_json_raw, ''), COALESCE(m.upload_receipt_raw, ''),
			CASE
				WHEN e.uploaded = 1 THEN 'completed'
				WHEN e.live_status IN ('preparing', 'uploading', 'verifying')
				     AND e.live_updated_at < NOW() - INTERVAL '30 seconds' THEN 'offline'
				ELSE e.live_status
			END,
			e.upload_progress, e.transferred_bytes, e.upload_total_bytes,
			CASE
				WHEN e.live_status IN ('preparing', 'uploading', 'verifying')
				     AND e.live_updated_at >= NOW() - INTERVAL '30 seconds' THEN e.upload_speed_bps
				ELSE 0
			END,
			e.current_upload_file, e.failure_stage, e.failure_reason, e.live_updated_at,
			e.source_client_id, e.source_hostname, e.source_local_ip, e.source_upload_username
		FROM mcap_episodes e
		LEFT JOIN mcap_episode_metadata m ON m.episode_id = e.episode_id
		WHERE e.episode_id = $1
	`, episodeID).Scan(
		&d.EpisodeID, &d.RelativePath, &d.SourceBucket, &d.TaskDir, &d.TaskCode, &d.TaskName,
		&d.OperateTime, &d.OperateDate, &d.OperatorCode, &d.OperatorSource, &d.ScanStatus, &d.QCStatus, &uploadedInt,
		&d.PrimaryTopic, &d.PrimaryDurationNS, &d.PrimaryFrameCount, &d.FinFileSize, &d.InspectorUsername, &d.ScheduleWarning, &lastSeenAt,
		&d.SiteCode, &d.DirOperatorSuffix, &d.OperateUnixNS, &d.OperateTimeSource, &d.MatchedScheduleRule,
		&d.ScanError, &d.FinFilesJSON, &d.PrimaryFinFile, &d.FinMtimeNS,
		&d.GlobalStartNS, &d.GlobalEndNS, &d.GlobalDurationNS, &d.TotalMessages, &d.VideoTopicCount,
		&d.QCStatusSource, &passInt, &failInt, &d.MarkerWarning,
		&hasQCInt, &hasMetaInt, &hasBeforeInt, &hasYAMLInt, &hasUploadInt,
		&d.InspectorID, &d.InspectorSupplier, &d.CollectorID, &d.CollectorUsername, &d.CollectorSupplier,
		&d.InspectionStartedAt, &d.InspectionUpdatedAt, &d.InspectionEndedAt,
		&d.QCStartTimeUnix, &d.QCEndTimeUnix, &d.QCStartTimeNS, &d.QCEndTimeNS,
		&d.QCDurationSeconds, &d.QCTimingSource, &d.QCIncompleteFieldsJSON, &d.QCSelectedItemsJSON,
		&d.MetaTaskID, &d.TaskInstruction, &d.TaskVariation, &d.EnvironmentID, &d.SceneName,
		&d.MetaOperatorID, &d.SourceRecordingID, &d.DeviceSN, &d.RobotID, &d.RobotModel, &d.DeviceKitID,
		&d.SoftwareBaseline, &d.SOPVersion, &d.TaskListVersion, &d.City, &d.StateProvince, &d.Country,
		&d.CollectionItemsJSON, &d.VersionsJSON,
		&d.UploadStatus, &d.UploadID, &d.UploadPrefix, &d.UploadCompletedAt, &d.UploadFinalFile, &d.UploadFinalSize, &d.UploadRecordSHA256,
		&d.MetadataParseError, &firstSeenAt, &d.QCRecordRaw, &d.MetaJSONRaw, &d.UploadReceiptRaw,
		&d.LiveStatus, &d.UploadProgress, &d.TransferredBytes, &d.UploadTotalBytes, &d.UploadSpeedBPS,
		&d.CurrentUploadFile, &d.FailureStage, &d.FailureReason, &liveUpdatedAt,
		&d.SourceClientID, &d.SourceHostname, &d.SourceLocalIP, &d.SourceUploadUsername,
	)
	if err != nil {
		return d, err
	}

	d.Uploaded = uploadedInt == 1
	d.HasPassMarker = passInt == 1
	d.HasFailMarker = failInt == 1
	d.HasQCRecord = hasQCInt == 1
	d.HasMetaJSON = hasMetaInt == 1
	d.HasMetaBeforeQC = hasBeforeInt == 1
	d.HasMetadataYAML = hasYAMLInt == 1
	d.HasUploadReceipt = hasUploadInt == 1
	d.FirstSeenAt = firstSeenAt.In(time.Local).Format(time.RFC3339)
	d.LastSeenAt = lastSeenAt.In(time.Local).Format(time.RFC3339)
	d.LiveUpdatedAt = liveUpdatedAt.In(time.Local).Format(time.RFC3339)
	d.PGSynced = true
	d.PGSyncedAt = d.LastSeenAt

	rows, err := pool.Query(qCtx, `
		SELECT topic, channel_id, schema_name, first_frame_ns, end_frame_ns, duration_ns, frame_count, is_primary
		FROM mcap_episode_video_topics
		WHERE episode_id = $1
		ORDER BY is_primary DESC, topic ASC
	`, episodeID)
	if err != nil {
		return d, err
	}
	defer rows.Close()

	d.VideoTopics = make([]statsdb.VideoTopicDetail, 0)
	for rows.Next() {
		var vt statsdb.VideoTopicDetail
		var cid, isPrim int
		var firstNS, endNS, durNS, frames int64
		if err := rows.Scan(&vt.Topic, &cid, &vt.SchemaName, &firstNS, &endNS, &durNS, &frames, &isPrim); err != nil {
			return d, err
		}
		vt.ChannelID = uint16(cid)
		vt.FirstFrameNS = uint64(firstNS)
		vt.EndFrameNS = uint64(endNS)
		vt.DurationNS = uint64(durNS)
		vt.FrameCount = uint64(frames)
		vt.IsPrimary = isPrim == 1
		d.VideoTopics = append(d.VideoTopics, vt)
	}
	return d, rows.Err()
}

// QueryDailyOperatorSummary 按采集人员与日期二维聚合云端每日合格/不合格时长
func (m *Manager) QueryDailyOperatorSummary(ctx context.Context, filter statsdb.StatsFilter) ([]statsdb.DailyOperatorRow, error) {
	pool, err := m.currentPool()
	if err != nil {
		return nil, err
	}
	qCtx, cancel := context.WithTimeout(ctx, DefaultQueryTimeout)
	defer cancel()

	whereClause, args := buildPGFilterWhere(filter)
	rows, err := pool.Query(qCtx, `
		SELECT
			operator_code,
			CASE WHEN operate_date <> '' THEN operate_date ELSE '未知日期' END AS op_date,
			COUNT(1),
			COALESCE(SUM(primary_duration_ns), 0),
			COALESCE(SUM(CASE WHEN qc_status = 'pass' THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN qc_status = 'pass' THEN primary_duration_ns ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN qc_status = 'fail' THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN qc_status = 'fail' THEN primary_duration_ns ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN qc_status = 'pending' THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN qc_status = 'pending' THEN primary_duration_ns ELSE 0 END), 0)
		FROM mcap_episodes
	`+whereClause+`
		GROUP BY operator_code, op_date
		ORDER BY operator_code ASC, op_date ASC
	`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	result := make([]statsdb.DailyOperatorRow, 0, 32)
	for rows.Next() {
		var r statsdb.DailyOperatorRow
		if err := rows.Scan(
			&r.OperatorCode,
			&r.OperateDate,
			&r.TotalCount,
			&r.TotalDurationNS,
			&r.PassCount,
			&r.PassDurationNS,
			&r.FailCount,
			&r.FailDurationNS,
			&r.PendingCount,
			&r.PendingDurationNS,
		); err != nil {
			return nil, err
		}
		r.InspectedPassRate, _ = calcCloudRates(r.PassCount, r.FailCount, r.TotalCount)
		result = append(result, r)
	}
	return result, rows.Err()
}

func (m *Manager) queryFilterOptions(ctx context.Context, pool interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}) (statsdb.FilterOptions, error) {
	opts := statsdb.FilterOptions{
		Operators: make([]string, 0),
		Tasks:     make([]string, 0),
		Clients:   make([]statsdb.ClientFilterOption, 0),
	}

	opRows, err := pool.Query(ctx, `SELECT DISTINCT operator_code FROM mcap_episodes WHERE operator_code <> '' ORDER BY operator_code ASC`)
	if err != nil {
		return opts, err
	}
	for opRows.Next() {
		var op string
		if err := opRows.Scan(&op); err != nil {
			opRows.Close()
			return opts, err
		}
		opts.Operators = append(opts.Operators, op)
	}
	opRows.Close()

	taskRows, err := pool.Query(ctx, `
		SELECT DISTINCT COALESCE(NULLIF(task_code, ''), task_dir) AS tk
		FROM mcap_episodes
		WHERE COALESCE(NULLIF(task_code, ''), task_dir) <> ''
		ORDER BY tk ASC
	`)
	if err != nil {
		return opts, err
	}
	for taskRows.Next() {
		var tk string
		if err := taskRows.Scan(&tk); err != nil {
			taskRows.Close()
			return opts, err
		}
		opts.Tasks = append(opts.Tasks, tk)
	}
	taskRows.Close()

	// 汇总客户端节点与上报记录中的客户端列表
	clientRows, err := pool.Query(ctx, `
		SELECT client_id, hostname, local_ip, upload_username
		FROM (
			(
				SELECT client_id, hostname, local_ip, upload_username, last_heartbeat_at AS sort_at
				FROM mcap_client_nodes
			)
			UNION ALL
			(
				SELECT DISTINCT ON (source_client_id)
					source_client_id AS client_id,
					source_hostname AS hostname,
					source_local_ip AS local_ip,
					source_upload_username AS upload_username,
					live_updated_at AS sort_at
				FROM mcap_episodes
				WHERE source_client_id <> ''
				ORDER BY source_client_id, live_updated_at DESC
			)
		) t
		ORDER BY sort_at DESC
	`)
	if err != nil {
		return opts, err
	}
	seenClient := make(map[string]bool)
	for clientRows.Next() {
		var cid, host, ip, user string
		if err := clientRows.Scan(&cid, &host, &ip, &user); err != nil {
			clientRows.Close()
			return opts, err
		}
		cid = strings.TrimSpace(cid)
		if cid == "" || seenClient[cid] {
			continue
		}
		seenClient[cid] = true
		opts.Clients = append(opts.Clients, statsdb.ClientFilterOption{
			Value: cid,
			Label: formatClientLabel(cid, host, ip, user),
		})
	}
	clientRows.Close()
	return opts, nil
}

func formatClientLabel(clientID, hostname, localIP, username string) string {
	host := strings.TrimSpace(hostname)
	if host == "" {
		host = strings.TrimSpace(clientID)
	}
	ip := strings.TrimSpace(localIP)
	user := strings.TrimSpace(username)
	var parts []string
	if ip != "" {
		parts = append(parts, ip)
	}
	if user != "" {
		parts = append(parts, user)
	}
	if len(parts) > 0 {
		return fmt.Sprintf("%s (%s)", host, strings.Join(parts, " · "))
	}
	return host
}

func buildPGFilterWhere(filter statsdb.StatsFilter) (string, []any) {
	var conds []string
	var args []any
	addArg := func(val any) string {
		args = append(args, val)
		return fmt.Sprintf("$%d", len(args))
	}

	if v := strings.TrimSpace(filter.DateFrom); v != "" {
		conds = append(conds, "operate_date >= "+addArg(v))
	}
	if v := strings.TrimSpace(filter.DateTo); v != "" {
		conds = append(conds, "operate_date <= "+addArg(v))
	}
	if v := strings.TrimSpace(filter.OperatorCode); v != "" {
		conds = append(conds, "operator_code = "+addArg(v))
	}
	if v := strings.TrimSpace(filter.TaskCode); v != "" {
		p := addArg(v)
		conds = append(conds, fmt.Sprintf("(task_code = %s OR task_dir = %s)", p, p))
	}
	if v := strings.TrimSpace(filter.QCStatus); v != "" && v != "all" {
		conds = append(conds, "qc_status = "+addArg(v))
	}
	switch strings.TrimSpace(filter.ScanStatus) {
	case "ok":
		conds = append(conds, "scan_status = 'ok'")
	case "error":
		conds = append(conds, "scan_status <> 'ok'")
	}
	switch strings.TrimSpace(filter.Uploaded) {
	case "yes":
		conds = append(conds, "uploaded = 1")
	case "no":
		conds = append(conds, "uploaded = 0")
	case "uploading":
		conds = append(conds, "("+effectiveLiveStatusExpr+") IN ('preparing', 'uploading', 'verifying')")
	case "queued":
		conds = append(conds, "("+effectiveLiveStatusExpr+") = 'queued'")
	case "failed":
		conds = append(conds, "(failure_reason <> '' OR ("+effectiveLiveStatusExpr+") = 'error' OR (scan_status <> 'ok' AND scan_status <> ''))")
	case "offline":
		conds = append(conds, "("+effectiveLiveStatusExpr+") = 'offline'")
	}
	if v := strings.TrimSpace(filter.ClientFilter); v != "" {
		p := addArg(v)
		conds = append(conds, fmt.Sprintf("(source_client_id = %s OR source_upload_username = %s)", p, p))
	}
	if kw := strings.TrimSpace(filter.Keyword); kw != "" {
		p := addArg("%" + kw + "%")
		conds = append(conds, fmt.Sprintf(
			"(episode_id ILIKE %s OR task_dir ILIKE %s OR task_name ILIKE %s OR inspector_username ILIKE %s OR device_sn ILIKE %s OR failure_reason ILIKE %s OR source_hostname ILIKE %s)",
			p, p, p, p, p, p, p,
		))
	}

	if len(conds) == 0 {
		return "", nil
	}
	return " WHERE " + strings.Join(conds, " AND "), args
}

func resolvePGOrderExpr(sortBy, sortOrder string) string {
	dir := "DESC"
	if strings.EqualFold(strings.TrimSpace(sortOrder), "asc") {
		dir = "ASC"
	}
	switch strings.TrimSpace(sortBy) {
	case "primary_duration_ns":
		return fmt.Sprintf("primary_duration_ns %s, operate_unix_ns DESC", dir)
	case "operator_code":
		return fmt.Sprintf("operator_code %s, operate_unix_ns DESC", dir)
	case "qc_status":
		return fmt.Sprintf("qc_status %s, operate_unix_ns DESC", dir)
	case "task_dir":
		return fmt.Sprintf("task_dir %s, operate_unix_ns DESC", dir)
	case "operate_time":
		return fmt.Sprintf("operate_unix_ns %s, episode_id %s", dir, dir)
	case "upload_speed_bps":
		return fmt.Sprintf("(%s) %s, operate_unix_ns DESC", effectiveSpeedExpr, dir)
	case "live_updated_at":
		return fmt.Sprintf("live_updated_at %s, operate_unix_ns DESC", dir)
	default:
		return "operate_unix_ns DESC, episode_id DESC"
	}
}

func calcCloudRates(passCount, failCount, totalCount int) (float64, float64) {
	var inspectedRate float64
	if inspected := passCount + failCount; inspected > 0 {
		inspectedRate = float64(passCount) * 100 / float64(inspected)
	}
	var totalRatio float64
	if totalCount > 0 {
		totalRatio = float64(passCount) * 100 / float64(totalCount)
	}
	return inspectedRate, totalRatio
}

// hasEpisodeLevelFilter 判断当前筛选是否包含明细级条件（日期/人员/任务/质检/数据状态/上传状态/关键字）
func hasEpisodeLevelFilter(filter statsdb.StatsFilter) bool {
	if strings.TrimSpace(filter.DateFrom) != "" ||
		strings.TrimSpace(filter.DateTo) != "" ||
		strings.TrimSpace(filter.OperatorCode) != "" ||
		strings.TrimSpace(filter.TaskCode) != "" ||
		strings.TrimSpace(filter.ScanStatus) != "" ||
		strings.TrimSpace(filter.Keyword) != "" {
		return true
	}
	qc := strings.TrimSpace(filter.QCStatus)
	if qc != "" && qc != "all" {
		return true
	}
	up := strings.TrimSpace(filter.Uploaded)
	if up != "" && up != "all" {
		return true
	}
	return false
}

// resolveGlobalSpeedBPS 按筛选口径与在途数量计算云端汇总实时总速度：
// 1. 当前筛选范围内无正在上传任务（uploadingCount <= 0）时恒为 0；
// 2. 存在明细级筛选条件时直接采用命中明细的速率之和 episodesSpeedSum；
// 3. 无明细筛选（或仅按客户端筛选）时优先采用节点实测总速率 nodeSpeedSum，归零时回退 episodesSpeedSum。
func resolveGlobalSpeedBPS(uploadingCount int, hasDetailFilter bool, nodeSpeedSum, episodesSpeedSum float64) float64 {
	if uploadingCount <= 0 {
		return 0
	}
	if hasDetailFilter {
		if episodesSpeedSum < 0 {
			return 0
		}
		return episodesSpeedSum
	}
	if nodeSpeedSum > 0 {
		return nodeSpeedSum
	}
	if episodesSpeedSum > 0 {
		return episodesSpeedSum
	}
	return 0
}
