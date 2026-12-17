package statsdb

import (
	"database/sql"
	"encoding/json"
	"time"

	"mcap-time/internal/mcap"
)

// LookupMcapCache 按 episode_id 及主 FIN.mcap 文件特征查询可复用的已解析结果
func (s *Store) LookupMcapCache(req CacheLookupRequest) (CachedMcapResult, bool) {
	if s == nil || s.db == nil || req.EpisodeID == "" || req.PrimaryFinFile == "" || req.FinFileSize <= 0 {
		return CachedMcapResult{}, false
	}

	var storedFile string
	var storedSize int64
	var storedMtime int64
	var scanStatus string
	var gStart, gEnd, gDur, totalMsg int64

	err := s.db.QueryRow(`
		SELECT primary_fin_file, fin_file_size, fin_mtime_ns, scan_status,
		       global_start_ns, global_end_ns, global_duration_ns, total_messages
		FROM episodes
		WHERE episode_id = ?
	`, req.EpisodeID).Scan(&storedFile, &storedSize, &storedMtime, &scanStatus, &gStart, &gEnd, &gDur, &totalMsg)
	if err != nil {
		return CachedMcapResult{}, false
	}

	if storedFile != req.PrimaryFinFile || storedSize != req.FinFileSize || storedMtime != req.FinMtimeNS {
		return CachedMcapResult{}, false
	}
	if scanStatus != "ok" {
		return CachedMcapResult{}, false
	}

	rows, err := s.db.Query(`
		SELECT topic, channel_id, schema_name, first_frame_ns, end_frame_ns, duration_ns, frame_count
		FROM episode_video_topics
		WHERE episode_id = ?
		ORDER BY topic ASC
	`, req.EpisodeID)
	if err != nil {
		return CachedMcapResult{}, false
	}
	defer rows.Close()

	var topics []mcap.TopicDuration
	for rows.Next() {
		var vt mcap.TopicDuration
		var cid int
		var firstNS, endNS, durNS, frames int64
		if err := rows.Scan(&vt.Topic, &cid, &vt.SchemaName, &firstNS, &endNS, &durNS, &frames); err != nil {
			return CachedMcapResult{}, false
		}
		vt.ChannelID = uint16(cid)
		vt.FirstFrameNS = uint64(firstNS)
		vt.EndFrameNS = uint64(endNS)
		vt.DurationNS = uint64(durNS)
		vt.FrameCount = uint64(frames)
		topics = append(topics, vt)
	}
	if err := rows.Err(); err != nil || len(topics) == 0 {
		return CachedMcapResult{}, false
	}

	return CachedMcapResult{
		GlobalStartNS:    uint64(gStart),
		GlobalEndNS:      uint64(gEnd),
		GlobalDurationNS: uint64(gDur),
		TotalMessages:    uint64(totalMsg),
		VideoTopics:      topics,
	}, true
}

// SaveScanBatch 在单个事务内完成扫描批次记录、全量数据 Upsert 与 Topic 明细刷新
func (s *Store) SaveScanBatch(req SaveBatchRequest) (IngestSummary, error) {
	now := time.Now().Format(time.RFC3339)
	summary := IngestSummary{
		TotalScanned:   len(req.Episodes),
		ScheduleSource: req.ScheduleSource,
	}

	tx, err := s.db.Begin()
	if err != nil {
		return summary, err
	}
	defer func() { _ = tx.Rollback() }()

	resRun, err := tx.Exec(`
		INSERT INTO scan_runs (scan_relative_path, schedule_source, total_scanned, inserted_count, updated_count, cache_hit_count, error_count, elapsed_ms, created_at)
		VALUES (?, ?, ?, 0, 0, 0, 0, ?, ?)
	`, req.ScanRelativePath, req.ScheduleSource, len(req.Episodes), req.ElapsedMS, now)
	if err != nil {
		return summary, err
	}
	runID, err := resRun.LastInsertId()
	if err != nil {
		return summary, err
	}
	summary.ScanRunID = runID

	selectExistingStmt, err := tx.Prepare(`
		SELECT qc_status, operator_code, relative_path, first_seen_at
		FROM episodes
		WHERE episode_id = ?
	`)
	if err != nil {
		return summary, err
	}
	defer selectExistingStmt.Close()

	insertLogStmt, err := tx.Prepare(`
		INSERT INTO episode_status_logs (
			episode_id, old_qc_status, new_qc_status, old_operator_code, new_operator_code,
			old_relative_path, new_relative_path, changed_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
	`)
	if err != nil {
		return summary, err
	}
	defer insertLogStmt.Close()

	upsertEpisodeStmt, err := tx.Prepare(`
		INSERT INTO episodes (
			episode_id, relative_path, source_bucket, task_dir, task_code, site_code, dir_operator_suffix,
			operate_time, operate_unix_ns, operate_date, operate_time_source,
			operator_code, operator_source, matched_schedule_rule, schedule_warning,
			scan_status, scan_error, fin_files_json, primary_fin_file, fin_file_size, fin_mtime_ns,
			primary_topic, primary_duration_ns, primary_frame_count,
			global_start_ns, global_end_ns, global_duration_ns, total_messages, video_topic_count,
			qc_status, qc_status_source, has_pass_marker, has_fail_marker, marker_warning,
			has_qc_record, has_meta_json, has_meta_before_qc, has_metadata_yaml, has_upload_receipt, uploaded,
			inspector_id, inspector_username, inspector_supplier,
			collector_id, collector_username, collector_supplier,
			inspection_started_at, inspection_updated_at, inspection_ended_at,
			qc_start_time_unix, qc_end_time_unix, qc_start_time_ns, qc_end_time_ns,
			qc_duration_seconds, qc_timing_source, qc_incomplete_fields_json, qc_selected_items_json, qc_record_raw,
			meta_task_id, task_name, task_instruction, task_variation, environment_id, scene_name,
			meta_operator_id, source_recording_id, device_sn, robot_id, robot_model, device_kit_id,
			software_baseline, sop_version, task_list_version, city, state_province, country,
			collection_items_json, versions_json, meta_json_raw,
			upload_status, upload_id, upload_prefix, upload_completed_at, upload_final_file, upload_final_size, upload_record_sha256, upload_receipt_raw,
			metadata_parse_error, last_scan_run_id, first_seen_at, last_seen_at
		) VALUES (
			?, ?, ?, ?, ?, ?, ?,
			?, ?, ?, ?,
			?, ?, ?, ?,
			?, ?, ?, ?, ?, ?,
			?, ?, ?,
			?, ?, ?, ?, ?,
			?, ?, ?, ?, ?,
			?, ?, ?, ?, ?, ?,
			?, ?, ?,
			?, ?, ?,
			?, ?, ?,
			?, ?, ?, ?,
			?, ?, ?, ?, ?,
			?, ?, ?, ?, ?, ?,
			?, ?, ?, ?, ?, ?,
			?, ?, ?, ?, ?, ?,
			?, ?, ?,
			?, ?, ?, ?, ?, ?, ?, ?,
			?, ?, ?, ?
		)
		ON CONFLICT(episode_id) DO UPDATE SET
			relative_path = excluded.relative_path,
			source_bucket = excluded.source_bucket,
			task_dir = excluded.task_dir,
			task_code = excluded.task_code,
			site_code = excluded.site_code,
			dir_operator_suffix = excluded.dir_operator_suffix,
			operate_time = excluded.operate_time,
			operate_unix_ns = excluded.operate_unix_ns,
			operate_date = excluded.operate_date,
			operate_time_source = excluded.operate_time_source,
			operator_code = excluded.operator_code,
			operator_source = excluded.operator_source,
			matched_schedule_rule = excluded.matched_schedule_rule,
			schedule_warning = excluded.schedule_warning,
			scan_status = excluded.scan_status,
			scan_error = excluded.scan_error,
			fin_files_json = excluded.fin_files_json,
			primary_fin_file = excluded.primary_fin_file,
			fin_file_size = excluded.fin_file_size,
			fin_mtime_ns = excluded.fin_mtime_ns,
			primary_topic = excluded.primary_topic,
			primary_duration_ns = excluded.primary_duration_ns,
			primary_frame_count = excluded.primary_frame_count,
			global_start_ns = excluded.global_start_ns,
			global_end_ns = excluded.global_end_ns,
			global_duration_ns = excluded.global_duration_ns,
			total_messages = excluded.total_messages,
			video_topic_count = excluded.video_topic_count,
			qc_status = excluded.qc_status,
			qc_status_source = excluded.qc_status_source,
			has_pass_marker = excluded.has_pass_marker,
			has_fail_marker = excluded.has_fail_marker,
			marker_warning = excluded.marker_warning,
			has_qc_record = excluded.has_qc_record,
			has_meta_json = excluded.has_meta_json,
			has_meta_before_qc = excluded.has_meta_before_qc,
			has_metadata_yaml = excluded.has_metadata_yaml,
			has_upload_receipt = excluded.has_upload_receipt,
			uploaded = excluded.uploaded,
			inspector_id = excluded.inspector_id,
			inspector_username = excluded.inspector_username,
			inspector_supplier = excluded.inspector_supplier,
			collector_id = excluded.collector_id,
			collector_username = excluded.collector_username,
			collector_supplier = excluded.collector_supplier,
			inspection_started_at = excluded.inspection_started_at,
			inspection_updated_at = excluded.inspection_updated_at,
			inspection_ended_at = excluded.inspection_ended_at,
			qc_start_time_unix = excluded.qc_start_time_unix,
			qc_end_time_unix = excluded.qc_end_time_unix,
			qc_start_time_ns = excluded.qc_start_time_ns,
			qc_end_time_ns = excluded.qc_end_time_ns,
			qc_duration_seconds = excluded.qc_duration_seconds,
			qc_timing_source = excluded.qc_timing_source,
			qc_incomplete_fields_json = excluded.qc_incomplete_fields_json,
			qc_selected_items_json = excluded.qc_selected_items_json,
			qc_record_raw = excluded.qc_record_raw,
			meta_task_id = excluded.meta_task_id,
			task_name = excluded.task_name,
			task_instruction = excluded.task_instruction,
			task_variation = excluded.task_variation,
			environment_id = excluded.environment_id,
			scene_name = excluded.scene_name,
			meta_operator_id = excluded.meta_operator_id,
			source_recording_id = excluded.source_recording_id,
			device_sn = excluded.device_sn,
			robot_id = excluded.robot_id,
			robot_model = excluded.robot_model,
			device_kit_id = excluded.device_kit_id,
			software_baseline = excluded.software_baseline,
			sop_version = excluded.sop_version,
			task_list_version = excluded.task_list_version,
			city = excluded.city,
			state_province = excluded.state_province,
			country = excluded.country,
			collection_items_json = excluded.collection_items_json,
			versions_json = excluded.versions_json,
			meta_json_raw = excluded.meta_json_raw,
			upload_status = excluded.upload_status,
			upload_id = excluded.upload_id,
			upload_prefix = excluded.upload_prefix,
			upload_completed_at = excluded.upload_completed_at,
			upload_final_file = excluded.upload_final_file,
			upload_final_size = excluded.upload_final_size,
			upload_record_sha256 = excluded.upload_record_sha256,
			upload_receipt_raw = excluded.upload_receipt_raw,
			metadata_parse_error = excluded.metadata_parse_error,
			last_scan_run_id = excluded.last_scan_run_id,
			last_seen_at = excluded.last_seen_at
	`)
	if err != nil {
		return summary, err
	}
	defer upsertEpisodeStmt.Close()

	deleteTopicsStmt, err := tx.Prepare(`DELETE FROM episode_video_topics WHERE episode_id = ?`)
	if err != nil {
		return summary, err
	}
	defer deleteTopicsStmt.Close()

	insertTopicStmt, err := tx.Prepare(`
		INSERT INTO episode_video_topics (
			episode_id, topic, channel_id, schema_name, first_frame_ns, end_frame_ns, duration_ns, frame_count, is_primary
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
	`)
	if err != nil {
		return summary, err
	}
	defer insertTopicStmt.Close()

	for _, ep := range req.Episodes {
		if ep.CacheHit {
			summary.CacheHitCount++
		}
		if ep.ScanStatus != "ok" {
			summary.ErrorCount++
		}

		var oldQC, oldOp, oldRel, oldFirstSeen string
		err := selectExistingStmt.QueryRow(ep.EpisodeID).Scan(&oldQC, &oldOp, &oldRel, &oldFirstSeen)
		exists := err == nil
		if err != nil && err != sql.ErrNoRows {
			return summary, err
		}

		firstSeen := now
		if exists {
			summary.UpdatedCount++
			if oldFirstSeen != "" {
				firstSeen = oldFirstSeen
			}
			// 仅当质检状态、采集人员或不含盘符的相对路径真正变更时静默写变更日志
			if oldQC != ep.QC.QCStatus || oldOp != ep.OperatorCode || oldRel != ep.RelativePath {
				if _, err := insertLogStmt.Exec(
					ep.EpisodeID, oldQC, ep.QC.QCStatus, oldOp, ep.OperatorCode, oldRel, ep.RelativePath, now,
				); err != nil {
					return summary, err
				}
			}
		} else {
			summary.InsertedCount++
		}

		finJSONBytes, _ := json.Marshal(ep.FinFiles)
		if len(ep.FinFiles) == 0 {
			finJSONBytes = []byte("[]")
		}

		if _, err := upsertEpisodeStmt.Exec(
			ep.EpisodeID, ep.RelativePath, ep.SourceBucket, ep.TaskDir, ep.TaskCode, ep.SiteCode, ep.DirOperatorSuffix,
			ep.OperateTime, ep.OperateUnixNS, ep.OperateDate, ep.OperateTimeSource,
			ep.OperatorCode, ep.OperatorSource, ep.MatchedScheduleRule, ep.ScheduleWarning,
			ep.ScanStatus, ep.ScanError, string(finJSONBytes), ep.PrimaryFinFile, ep.FinFileSize, ep.FinMtimeNS,
			ep.PrimaryTopic, int64(ep.PrimaryDurationNS), int64(ep.PrimaryFrameCount),
			int64(ep.GlobalStartNS), int64(ep.GlobalEndNS), int64(ep.GlobalDurationNS), int64(ep.TotalMessages), len(ep.VideoTopics),
			ep.QC.QCStatus, ep.QC.QCStatusSource, boolToInt(ep.QC.HasPassMarker), boolToInt(ep.QC.HasFailMarker), ep.QC.MarkerWarning,
			boolToInt(ep.QC.HasQCRecord), boolToInt(ep.QC.HasMetaJSON), boolToInt(ep.QC.HasMetaBeforeQC), boolToInt(ep.QC.HasMetadataYAML), boolToInt(ep.QC.HasUploadReceipt), boolToInt(ep.QC.Uploaded),
			ep.QC.InspectorID, ep.QC.InspectorUsername, ep.QC.InspectorSupplier,
			ep.QC.CollectorID, ep.QC.CollectorUsername, ep.QC.CollectorSupplier,
			ep.QC.InspectionStartedAt, ep.QC.InspectionUpdatedAt, ep.QC.InspectionEndedAt,
			ep.QC.QCStartTimeUnix, ep.QC.QCEndTimeUnix, ep.QC.QCStartTimeNS, ep.QC.QCEndTimeNS,
			ep.QC.QCDurationSeconds, ep.QC.QCTimingSource, ep.QC.QCIncompleteFieldsJSON, ep.QC.QCSelectedItemsJSON, ep.QC.QCRecordRaw,
			ep.QC.TaskID, ep.QC.TaskName, ep.QC.TaskInstruction, ep.QC.TaskVariation, ep.QC.EnvironmentID, ep.QC.SceneName,
			ep.QC.MetaOperatorID, ep.QC.SourceRecordingID, ep.QC.DeviceSN, ep.QC.RobotID, ep.QC.RobotModel, ep.QC.DeviceKitID,
			ep.QC.SoftwareBaseline, ep.QC.SOPVersion, ep.QC.TaskListVersion, ep.QC.City, ep.QC.StateProvince, ep.QC.Country,
			ep.QC.CollectionItemsJSON, ep.QC.VersionsJSON, ep.QC.MetaJSONRaw,
			ep.QC.UploadStatus, ep.QC.UploadID, ep.QC.UploadPrefix, ep.QC.UploadCompletedAt, ep.QC.UploadFinalFile, ep.QC.UploadFinalSize, ep.QC.UploadRecordSHA256, ep.QC.UploadReceiptRaw,
			ep.QC.MetadataParseError, runID, firstSeen, now,
		); err != nil {
			return summary, err
		}

		if _, err := deleteTopicsStmt.Exec(ep.EpisodeID); err != nil {
			return summary, err
		}
		for _, vt := range ep.VideoTopics {
			isPrimary := vt.Topic == ep.PrimaryTopic && ep.PrimaryTopic != ""
			if _, err := insertTopicStmt.Exec(
				ep.EpisodeID, vt.Topic, int(vt.ChannelID), vt.SchemaName,
				int64(vt.FirstFrameNS), int64(vt.EndFrameNS), int64(vt.DurationNS), int64(vt.FrameCount),
				boolToInt(isPrimary),
			); err != nil {
				return summary, err
			}
		}
	}

	if _, err := tx.Exec(`
		UPDATE scan_runs
		SET inserted_count = ?, updated_count = ?, cache_hit_count = ?, error_count = ?
		WHERE id = ?
	`, summary.InsertedCount, summary.UpdatedCount, summary.CacheHitCount, summary.ErrorCount, runID); err != nil {
		return summary, err
	}

	if err := tx.Commit(); err != nil {
		return summary, err
	}
	return summary, nil
}

// UploadReceiptUpdate 描述上传完成后回写 SQLite 已上传状态的具名请求
type UploadReceiptUpdate struct {
	EpisodeID          string // 文件夹名主键
	UploadStatus       string // 上传状态（complete）
	UploadID           string // 云端上传任务 ID
	UploadPrefix       string // OSS 目标前缀
	UploadCompletedAt  string // 完成时间（ISO8601）
	UploadFinalFile    string // 回执校验的主 FIN 文件名
	UploadFinalSize    int64  // 回执校验的文件大小（字节）
	UploadRecordSHA256 string // 回执校验的 qc_record.json SHA-256
	UploadReceiptRaw   string // .qc_upload.json 原始 JSON 文本
}

// MarkEpisodeUploaded 当 SQLite 中已存在对应 episode_id 时同步更新其上传回执字段
func (s *Store) MarkEpisodeUploaded(req UploadReceiptUpdate) error {
	if s == nil || s.db == nil || req.EpisodeID == "" {
		return nil
	}
	now := time.Now().Format(time.RFC3339)
	_, err := s.db.Exec(`
		UPDATE episodes
		SET has_upload_receipt = 1,
		    uploaded = 1,
		    upload_status = ?,
		    upload_id = ?,
		    upload_prefix = ?,
		    upload_completed_at = ?,
		    upload_final_file = ?,
		    upload_final_size = ?,
		    upload_record_sha256 = ?,
		    upload_receipt_raw = ?,
		    last_seen_at = ?
		WHERE episode_id = ?
	`,
		req.UploadStatus,
		req.UploadID,
		req.UploadPrefix,
		req.UploadCompletedAt,
		req.UploadFinalFile,
		req.UploadFinalSize,
		req.UploadRecordSHA256,
		req.UploadReceiptRaw,
		now,
		req.EpisodeID,
	)
	return err
}
