package statsdb

import (
	"database/sql"
	"fmt"
	"strings"
)

// QuerySummary 按筛选条件返回看板 KPI、按人员汇总（严格按主视频 Topic 精确时长）以及筛选项
func (s *Store) QuerySummary(filter StatsFilter) (StatsSummaryResponse, error) {
	whereClause, args := buildFilterWhere(filter)

	var resp StatsSummaryResponse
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
			COALESCE(SUM(CASE WHEN schedule_warning <> '' THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN live_status IN ('preparing', 'uploading', 'verifying') THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN live_status = 'queued' THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN failure_reason <> '' OR live_status = 'error' OR (scan_status <> 'ok' AND scan_status <> '') THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN pg_synced = 1 THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN pg_synced = 0 THEN 1 ELSE 0 END), 0)
		FROM episodes
	` + whereClause

	if err := s.db.QueryRow(queryKPI, args...).Scan(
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
		&resp.KPI.ScheduleUncoveredCount,
		&resp.KPI.UploadingCount,
		&resp.KPI.QueuedCount,
		&resp.KPI.FailedCount,
		&resp.KPI.PGSyncedCount,
		&resp.KPI.PGPendingCount,
	); err != nil {
		return resp, err
	}
	resp.KPI.InspectedPassRate, resp.KPI.TotalPassRatio = calcRates(resp.KPI.PassCount, resp.KPI.FailCount, resp.KPI.TotalCount)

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
		FROM episodes
	` + whereClause + `
		GROUP BY operator_code
		ORDER BY SUM(CASE WHEN qc_status = 'pass' THEN primary_duration_ns ELSE 0 END) DESC,
		         SUM(primary_duration_ns) DESC,
		         operator_code ASC
	`
	rows, err := s.db.Query(queryOperators, args...)
	if err != nil {
		return resp, err
	}
	defer rows.Close()

	resp.Operators = make([]OperatorSummaryRow, 0, 16)
	for rows.Next() {
		var row OperatorSummaryRow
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
		row.InspectedPassRate, row.TotalPassRatio = calcRates(row.PassCount, row.FailCount, row.TotalCount)
		resp.Operators = append(resp.Operators, row)
	}
	if err := rows.Err(); err != nil {
		return resp, err
	}

	options, err := s.queryFilterOptions()
	if err != nil {
		return resp, err
	}
	resp.Options = options
	return resp, nil
}

// QueryEpisodes 按筛选与分页条件查询单条数据明细列表
func (s *Store) QueryEpisodes(filter EpisodeListFilter) (EpisodeListResponse, error) {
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

	whereClause, args := buildFilterWhere(filter.StatsFilter)
	resp := EpisodeListResponse{
		Page:     page,
		PageSize: pageSize,
		Items:    make([]EpisodeListItem, 0),
	}

	if err := s.db.QueryRow("SELECT COUNT(1) FROM episodes"+whereClause, args...).Scan(&resp.Total); err != nil {
		return resp, err
	}

	orderExpr := resolveOrderExpr(filter.SortBy, filter.SortOrder)
	offset := (page - 1) * pageSize

	queryArgs := make([]any, 0, len(args)+2)
	queryArgs = append(queryArgs, args...)
	queryArgs = append(queryArgs, pageSize, offset)

	rows, err := s.db.Query(`
		SELECT
			episode_id, relative_path, source_bucket, task_dir, task_code, task_name,
			operate_time, operate_date, operator_code, operator_source, scan_status, qc_status, uploaded, upload_completed_at,
			primary_topic, primary_duration_ns, primary_frame_count, fin_file_size, inspector_username, schedule_warning, last_seen_at,
			live_status, upload_progress, transferred_bytes, upload_total_bytes, upload_speed_bps,
			current_upload_file, failure_stage, failure_reason, live_updated_at,
			pg_synced, pg_synced_at
		FROM episodes
	`+whereClause+` ORDER BY `+orderExpr+` LIMIT ? OFFSET ?`, queryArgs...)
	if err != nil {
		return resp, err
	}
	defer rows.Close()

	for rows.Next() {
		var item EpisodeListItem
		var uploadedInt, pgSyncedInt int
		if err := rows.Scan(
			&item.EpisodeID, &item.RelativePath, &item.SourceBucket, &item.TaskDir, &item.TaskCode, &item.TaskName,
			&item.OperateTime, &item.OperateDate, &item.OperatorCode, &item.OperatorSource, &item.ScanStatus, &item.QCStatus, &uploadedInt, &item.UploadCompletedAt,
			&item.PrimaryTopic, &item.PrimaryDurationNS, &item.PrimaryFrameCount, &item.FinFileSize, &item.InspectorUsername, &item.ScheduleWarning, &item.LastSeenAt,
			&item.LiveStatus, &item.UploadProgress, &item.TransferredBytes, &item.UploadTotalBytes, &item.UploadSpeedBPS,
			&item.CurrentUploadFile, &item.FailureStage, &item.FailureReason, &item.LiveUpdatedAt,
			&pgSyncedInt, &item.PGSyncedAt,
		); err != nil {
			return resp, err
		}
		item.Uploaded = uploadedInt == 1
		item.PGSynced = pgSyncedInt == 1
		resp.Items = append(resp.Items, item)
	}
	return resp, rows.Err()
}

// GetEpisodeDetail 按 episode_id 查询单条数据的完整记录及全部视频 Topic 明细
func (s *Store) GetEpisodeDetail(episodeID string) (EpisodeDetailResponse, error) {
	var d EpisodeDetailResponse
	var uploadedInt, pgSyncedInt, passInt, failInt, hasQCInt, hasMetaInt, hasBeforeInt, hasYAMLInt, hasUploadInt int

	err := s.db.QueryRow(`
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
			e.live_status, e.upload_progress, e.transferred_bytes, e.upload_total_bytes, e.upload_speed_bps,
			e.current_upload_file, e.failure_stage, e.failure_reason, e.live_updated_at,
			e.pg_synced, e.pg_synced_at
		FROM episodes e
		LEFT JOIN episode_metadata m ON m.episode_id = e.episode_id
		WHERE e.episode_id = ?
	`, episodeID).Scan(
		&d.EpisodeID, &d.RelativePath, &d.SourceBucket, &d.TaskDir, &d.TaskCode, &d.TaskName,
		&d.OperateTime, &d.OperateDate, &d.OperatorCode, &d.OperatorSource, &d.ScanStatus, &d.QCStatus, &uploadedInt,
		&d.PrimaryTopic, &d.PrimaryDurationNS, &d.PrimaryFrameCount, &d.FinFileSize, &d.InspectorUsername, &d.ScheduleWarning, &d.LastSeenAt,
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
		&d.MetadataParseError, &d.FirstSeenAt, &d.QCRecordRaw, &d.MetaJSONRaw, &d.UploadReceiptRaw,
		&d.LiveStatus, &d.UploadProgress, &d.TransferredBytes, &d.UploadTotalBytes, &d.UploadSpeedBPS,
		&d.CurrentUploadFile, &d.FailureStage, &d.FailureReason, &d.LiveUpdatedAt,
		&pgSyncedInt, &d.PGSyncedAt,
	)
	if err != nil {
		return d, err
	}

	d.Uploaded = uploadedInt == 1
	d.PGSynced = pgSyncedInt == 1
	d.HasPassMarker = passInt == 1
	d.HasFailMarker = failInt == 1
	d.HasQCRecord = hasQCInt == 1
	d.HasMetaJSON = hasMetaInt == 1
	d.HasMetaBeforeQC = hasBeforeInt == 1
	d.HasMetadataYAML = hasYAMLInt == 1
	d.HasUploadReceipt = hasUploadInt == 1

	rows, err := s.db.Query(`
		SELECT topic, channel_id, schema_name, first_frame_ns, end_frame_ns, duration_ns, frame_count, is_primary
		FROM episode_video_topics
		WHERE episode_id = ?
		ORDER BY is_primary DESC, topic ASC
	`, episodeID)
	if err != nil {
		return d, err
	}
	defer rows.Close()

	d.VideoTopics = make([]VideoTopicDetail, 0)
	for rows.Next() {
		var vt VideoTopicDetail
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

// QueryDailyOperatorSummary 按采集人员与操作日期二维聚合每天的合格/不合格时长（严格按主视频 Topic 精确时长）
func (s *Store) QueryDailyOperatorSummary(filter StatsFilter) ([]DailyOperatorRow, error) {
	whereClause, args := buildFilterWhere(filter)
	rows, err := s.db.Query(`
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
		FROM episodes
	`+whereClause+`
		GROUP BY operator_code, op_date
		ORDER BY operator_code ASC, op_date ASC
	`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	result := make([]DailyOperatorRow, 0, 32)
	for rows.Next() {
		var r DailyOperatorRow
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
		r.InspectedPassRate, _ = calcRates(r.PassCount, r.FailCount, r.TotalCount)
		result = append(result, r)
	}
	return result, rows.Err()
}

func (s *Store) queryFilterOptions() (FilterOptions, error) {
	opts := FilterOptions{
		Operators: make([]string, 0),
		Tasks:     make([]string, 0),
	}

	opRows, err := s.db.Query(`SELECT DISTINCT operator_code FROM episodes WHERE operator_code <> '' ORDER BY operator_code ASC`)
	if err != nil {
		return opts, err
	}
	for opRows.Next() {
		var op string
		if err := opRows.Scan(&op); err != nil {
			_ = opRows.Close()
			return opts, err
		}
		opts.Operators = append(opts.Operators, op)
	}
	_ = opRows.Close()

	taskRows, err := s.db.Query(`
		SELECT DISTINCT COALESCE(NULLIF(task_code, ''), task_dir) AS tk
		FROM episodes
		WHERE COALESCE(NULLIF(task_code, ''), task_dir) <> ''
		ORDER BY tk ASC
	`)
	if err != nil {
		return opts, err
	}
	for taskRows.Next() {
		var tk string
		if err := taskRows.Scan(&tk); err != nil {
			_ = taskRows.Close()
			return opts, err
		}
		opts.Tasks = append(opts.Tasks, tk)
	}
	_ = taskRows.Close()
	return opts, nil
}

func buildFilterWhere(filter StatsFilter) (string, []any) {
	var conds []string
	var args []any

	if v := strings.TrimSpace(filter.DateFrom); v != "" {
		conds = append(conds, "operate_date >= ?")
		args = append(args, v)
	}
	if v := strings.TrimSpace(filter.DateTo); v != "" {
		conds = append(conds, "operate_date <= ?")
		args = append(args, v)
	}
	if v := strings.TrimSpace(filter.OperatorCode); v != "" {
		conds = append(conds, "operator_code = ?")
		args = append(args, v)
	}
	if v := strings.TrimSpace(filter.TaskCode); v != "" {
		conds = append(conds, "(task_code = ? OR task_dir = ?)")
		args = append(args, v, v)
	}
	if v := strings.TrimSpace(filter.QCStatus); v != "" && v != "all" {
		conds = append(conds, "qc_status = ?")
		args = append(args, v)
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
		conds = append(conds, "live_status IN ('preparing', 'uploading', 'verifying')")
	case "queued":
		conds = append(conds, "live_status = 'queued'")
	case "failed":
		conds = append(conds, "(failure_reason <> '' OR live_status = 'error' OR (scan_status <> 'ok' AND scan_status <> ''))")
	case "offline":
		conds = append(conds, "1 = 0")
	}
	switch strings.TrimSpace(filter.PGSync) {
	case "synced":
		conds = append(conds, "pg_synced = 1")
	case "pending":
		conds = append(conds, "pg_synced = 0")
	}
	if filter.OnlyUncovered {
		conds = append(conds, "schedule_warning <> ''")
	}
	if kw := strings.TrimSpace(filter.Keyword); kw != "" {
		like := "%" + kw + "%"
		conds = append(conds, "(episode_id LIKE ? OR task_dir LIKE ? OR task_name LIKE ? OR inspector_username LIKE ? OR device_sn LIKE ? OR failure_reason LIKE ?)")
		args = append(args, like, like, like, like, like, like)
	}

	if len(conds) == 0 {
		return "", nil
	}
	return " WHERE " + strings.Join(conds, " AND "), args
}

func resolveOrderExpr(sortBy string, sortOrder string) string {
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
		return fmt.Sprintf("upload_speed_bps %s, operate_unix_ns DESC", dir)
	case "live_updated_at":
		return fmt.Sprintf("live_updated_at %s, operate_unix_ns DESC", dir)
	default:
		return "operate_unix_ns DESC, episode_id DESC"
	}
}

func calcRates(passCount int, failCount int, totalCount int) (float64, float64) {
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

// IsNotFound 判断错误是否为 SQLite 未找到记录错误
func IsNotFound(err error) bool {
	return err == sql.ErrNoRows
}
