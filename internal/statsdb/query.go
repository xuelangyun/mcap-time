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
			COALESCE(SUM(CASE WHEN schedule_warning <> '' THEN 1 ELSE 0 END), 0)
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
			operate_time, operate_date, operator_code, operator_source, scan_status, qc_status, uploaded,
			primary_topic, primary_duration_ns, primary_frame_count, fin_file_size, inspector_username, schedule_warning, last_seen_at
		FROM episodes
	`+whereClause+` ORDER BY `+orderExpr+` LIMIT ? OFFSET ?`, queryArgs...)
	if err != nil {
		return resp, err
	}
	defer rows.Close()

	for rows.Next() {
		var item EpisodeListItem
		var uploadedInt int
		if err := rows.Scan(
			&item.EpisodeID, &item.RelativePath, &item.SourceBucket, &item.TaskDir, &item.TaskCode, &item.TaskName,
			&item.OperateTime, &item.OperateDate, &item.OperatorCode, &item.OperatorSource, &item.ScanStatus, &item.QCStatus, &uploadedInt,
			&item.PrimaryTopic, &item.PrimaryDurationNS, &item.PrimaryFrameCount, &item.FinFileSize, &item.InspectorUsername, &item.ScheduleWarning, &item.LastSeenAt,
		); err != nil {
			return resp, err
		}
		item.Uploaded = uploadedInt == 1
		resp.Items = append(resp.Items, item)
	}
	return resp, rows.Err()
}

// GetEpisodeDetail 按 episode_id 查询单条数据的完整记录及全部视频 Topic 明细
func (s *Store) GetEpisodeDetail(episodeID string) (EpisodeDetailResponse, error) {
	var d EpisodeDetailResponse
	var uploadedInt, passInt, failInt, hasQCInt, hasMetaInt, hasBeforeInt, hasYAMLInt, hasUploadInt int

	err := s.db.QueryRow(`
		SELECT
			episode_id, relative_path, source_bucket, task_dir, task_code, task_name,
			operate_time, operate_date, operator_code, operator_source, scan_status, qc_status, uploaded,
			primary_topic, primary_duration_ns, primary_frame_count, fin_file_size, inspector_username, schedule_warning, last_seen_at,
			site_code, dir_operator_suffix, operate_unix_ns, operate_time_source, matched_schedule_rule,
			scan_error, fin_files_json, primary_fin_file, fin_mtime_ns,
			global_start_ns, global_end_ns, global_duration_ns, total_messages, video_topic_count,
			qc_status_source, has_pass_marker, has_fail_marker, marker_warning,
			has_qc_record, has_meta_json, has_meta_before_qc, has_metadata_yaml, has_upload_receipt,
			inspector_id, inspector_supplier, collector_id, collector_username, collector_supplier,
			inspection_started_at, inspection_updated_at, inspection_ended_at,
			qc_start_time_unix, qc_end_time_unix, qc_start_time_ns, qc_end_time_ns,
			qc_duration_seconds, qc_timing_source, qc_incomplete_fields_json, qc_selected_items_json,
			meta_task_id, task_instruction, task_variation, environment_id, scene_name,
			meta_operator_id, source_recording_id, device_sn, robot_id, robot_model, device_kit_id,
			software_baseline, sop_version, task_list_version, city, state_province, country,
			collection_items_json, versions_json,
			upload_status, upload_id, upload_prefix, upload_completed_at, upload_final_file, upload_final_size, upload_record_sha256,
			metadata_parse_error, first_seen_at, qc_record_raw, meta_json_raw, upload_receipt_raw
		FROM episodes
		WHERE episode_id = ?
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
	}
	if filter.OnlyUncovered {
		conds = append(conds, "schedule_warning <> ''")
	}
	if kw := strings.TrimSpace(filter.Keyword); kw != "" {
		like := "%" + kw + "%"
		conds = append(conds, "(episode_id LIKE ? OR task_dir LIKE ? OR task_name LIKE ? OR inspector_username LIKE ? OR device_sn LIKE ?)")
		args = append(args, like, like, like, like, like)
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
