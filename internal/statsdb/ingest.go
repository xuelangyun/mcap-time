package statsdb

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"mcap-time/internal/mcap"
	"mcap-time/internal/qcmeta"
)

// McapCacheIndex 保存批量预加载的 MCAP 解析缓存索引，供单次目录扫描在内存中 O(1) 无锁并发查询
type McapCacheIndex struct {
	entries map[string]mcapCacheRecord
}

type mcapCacheRecord struct {
	primaryFinFile string
	finFileSize    int64
	finMtimeNS     int64
	result         CachedMcapResult
}

// Lookup 按 episode_id 及主 FIN.mcap 文件特征查询内存缓存（并发只读安全）
func (idx *McapCacheIndex) Lookup(req CacheLookupRequest) (CachedMcapResult, bool) {
	if idx == nil || req.EpisodeID == "" || req.PrimaryFinFile == "" || req.FinFileSize <= 0 {
		return CachedMcapResult{}, false
	}
	rec, ok := idx.entries[req.EpisodeID]
	if !ok {
		return CachedMcapResult{}, false
	}
	if rec.primaryFinFile != req.PrimaryFinFile || rec.finFileSize != req.FinFileSize || rec.finMtimeNS != req.FinMtimeNS {
		return CachedMcapResult{}, false
	}
	if len(rec.result.VideoTopics) == 0 {
		return CachedMcapResult{}, false
	}
	return rec.result, true
}

// LoadMcapCacheIndex 一次性将全部 scan_status='ok' 的 MCAP 解析缓存加载到内存，避免扫描循环内产生 N+1 SQLite 查询与锁竞争
func (s *Store) LoadMcapCacheIndex() (*McapCacheIndex, error) {
	idx := &McapCacheIndex{
		entries: make(map[string]mcapCacheRecord),
	}
	if s == nil || s.db == nil {
		return idx, nil
	}

	rows, err := s.db.Query(`
		SELECT episode_id, primary_fin_file, fin_file_size, fin_mtime_ns,
		       global_start_ns, global_end_ns, global_duration_ns, total_messages
		FROM episodes
		WHERE scan_status = 'ok' AND primary_fin_file != '' AND fin_file_size > 0
	`)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var epID, storedFile string
		var storedSize, storedMtime int64
		var gStart, gEnd, gDur, totalMsg int64
		if err := rows.Scan(&epID, &storedFile, &storedSize, &storedMtime, &gStart, &gEnd, &gDur, &totalMsg); err != nil {
			rows.Close()
			return nil, err
		}
		idx.entries[epID] = mcapCacheRecord{
			primaryFinFile: storedFile,
			finFileSize:    storedSize,
			finMtimeNS:     storedMtime,
			result: CachedMcapResult{
				GlobalStartNS:    uint64(gStart),
				GlobalEndNS:      uint64(gEnd),
				GlobalDurationNS: uint64(gDur),
				TotalMessages:    uint64(totalMsg),
			},
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()

	if len(idx.entries) == 0 {
		return idx, nil
	}

	tRows, err := s.db.Query(`
		SELECT episode_id, topic, channel_id, schema_name, first_frame_ns, end_frame_ns, duration_ns, frame_count
		FROM episode_video_topics
		ORDER BY episode_id ASC, topic ASC
	`)
	if err != nil {
		return nil, err
	}
	defer tRows.Close()

	for tRows.Next() {
		var epID string
		var vt mcap.TopicDuration
		var cid int
		var firstNS, endNS, durNS, frames int64
		if err := tRows.Scan(&epID, &vt.Topic, &cid, &vt.SchemaName, &firstNS, &endNS, &durNS, &frames); err != nil {
			return nil, err
		}
		rec, ok := idx.entries[epID]
		if !ok {
			continue
		}
		vt.ChannelID = uint16(cid)
		vt.FirstFrameNS = uint64(firstNS)
		vt.EndFrameNS = uint64(endNS)
		vt.DurationNS = uint64(durNS)
		vt.FrameCount = uint64(frames)
		rec.result.VideoTopics = append(rec.result.VideoTopics, vt)
		idx.entries[epID] = rec
	}
	if err := tRows.Err(); err != nil {
		return nil, err
	}
	return idx, nil
}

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
		SELECT qc_status, operator_code, relative_path, first_seen_at,
		       live_status, upload_progress, failure_stage, failure_reason, uploaded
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
			scan_status, scan_error, primary_fin_file, fin_file_size, fin_mtime_ns,
			primary_topic, primary_duration_ns, primary_frame_count,
			global_start_ns, global_end_ns, global_duration_ns, total_messages, video_topic_count,
			qc_status, qc_status_source, has_pass_marker, has_fail_marker, marker_warning,
			has_qc_record, has_meta_json, has_meta_before_qc, has_metadata_yaml, has_upload_receipt, uploaded,
			inspector_id, inspector_username, inspector_supplier,
			collector_id, collector_username, collector_supplier,
			inspection_started_at, inspection_updated_at, inspection_ended_at,
			qc_start_time_unix, qc_end_time_unix, qc_start_time_ns, qc_end_time_ns,
			qc_duration_seconds, qc_timing_source,
			meta_task_id, task_name, environment_id, scene_name,
			meta_operator_id, source_recording_id, device_sn, robot_id, robot_model, device_kit_id,
			software_baseline, sop_version, task_list_version, city, state_province, country,
			upload_status, upload_id, upload_prefix, upload_completed_at,
			live_status, upload_progress, failure_stage, failure_reason, live_updated_at, sync_seq,
			last_scan_run_id, first_seen_at, last_seen_at
		) VALUES (
			?, ?, ?, ?, ?, ?, ?,
			?, ?, ?, ?,
			?, ?, ?, ?,
			?, ?, ?, ?, ?,
			?, ?, ?,
			?, ?, ?, ?, ?,
			?, ?, ?, ?, ?,
			?, ?, ?, ?, ?, ?,
			?, ?, ?,
			?, ?, ?,
			?, ?, ?,
			?, ?, ?, ?,
			?, ?,
			?, ?, ?, ?,
			?, ?, ?, ?, ?, ?,
			?, ?, ?, ?, ?, ?,
			?, ?, ?, ?,
			?, ?, ?, ?, ?, ?,
			?, ?, ?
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
			meta_task_id = excluded.meta_task_id,
			task_name = excluded.task_name,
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
			upload_status = excluded.upload_status,
			upload_id = excluded.upload_id,
			upload_prefix = excluded.upload_prefix,
			upload_completed_at = excluded.upload_completed_at,
			live_status = excluded.live_status,
			upload_progress = excluded.upload_progress,
			failure_stage = excluded.failure_stage,
			failure_reason = excluded.failure_reason,
			live_updated_at = excluded.live_updated_at,
			sync_seq = excluded.sync_seq,
			pg_synced = 0,
			last_scan_run_id = excluded.last_scan_run_id,
			last_seen_at = excluded.last_seen_at
	`)
	if err != nil {
		return summary, err
	}
	defer upsertEpisodeStmt.Close()

	upsertMetaStmt, err := tx.Prepare(`
		INSERT INTO episode_metadata (
			episode_id, fin_files_json, qc_incomplete_fields_json, qc_selected_items_json, qc_record_raw,
			task_instruction, task_variation, collection_items_json, versions_json, meta_json_raw,
			upload_final_file, upload_final_size, upload_record_sha256, upload_receipt_raw,
			metadata_parse_error, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(episode_id) DO UPDATE SET
			fin_files_json = excluded.fin_files_json,
			qc_incomplete_fields_json = excluded.qc_incomplete_fields_json,
			qc_selected_items_json = excluded.qc_selected_items_json,
			qc_record_raw = excluded.qc_record_raw,
			task_instruction = excluded.task_instruction,
			task_variation = excluded.task_variation,
			collection_items_json = excluded.collection_items_json,
			versions_json = excluded.versions_json,
			meta_json_raw = excluded.meta_json_raw,
			upload_final_file = excluded.upload_final_file,
			upload_final_size = excluded.upload_final_size,
			upload_record_sha256 = excluded.upload_record_sha256,
			upload_receipt_raw = excluded.upload_receipt_raw,
			metadata_parse_error = excluded.metadata_parse_error,
			updated_at = excluded.updated_at
	`)
	if err != nil {
		return summary, err
	}
	defer upsertMetaStmt.Close()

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
		var oldLiveStatus, oldFailStage, oldFailReason string
		var oldUploadProgress float64
		var oldUploaded int
		err := selectExistingStmt.QueryRow(ep.EpisodeID).Scan(
			&oldQC, &oldOp, &oldRel, &oldFirstSeen,
			&oldLiveStatus, &oldUploadProgress, &oldFailStage, &oldFailReason, &oldUploaded,
		)
		exists := err == nil
		if err != nil && err != sql.ErrNoRows {
			return summary, err
		}

		// 计算本次扫描后的实时状态与失败原因（支持原地修复重扫后自动清空 scan/validate 异常）
		newLiveStatus := "idle"
		newUploadProgress := 0.0
		newFailStage := ""
		newFailReason := ""
		if exists {
			if strings.TrimSpace(oldLiveStatus) != "" {
				newLiveStatus = oldLiveStatus
			}
			newUploadProgress = oldUploadProgress
			newFailStage = oldFailStage
			newFailReason = oldFailReason
		}
		if ep.QC.Uploaded {
			newLiveStatus = "completed"
			newUploadProgress = 1
			newFailStage = ""
			newFailReason = ""
		} else if ep.ScanStatus != "ok" {
			newLiveStatus = "error"
			newFailStage = "scan"
			newFailReason = strings.TrimSpace(ep.ScanError)
			if newFailReason == "" {
				newFailReason = ep.ScanStatus
			}
		} else if strings.TrimSpace(ep.QC.MetadataParseError) != "" {
			newLiveStatus = "error"
			newFailStage = "validate"
			newFailReason = strings.TrimSpace(ep.QC.MetadataParseError)
		} else {
			if oldFailStage == "scan" || oldFailStage == "validate" {
				newFailStage = ""
				newFailReason = ""
				if newLiveStatus == "error" {
					newLiveStatus = "idle"
				}
			}
		}
		seq := s.nextSyncSeq()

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
			ep.ScanStatus, ep.ScanError, ep.PrimaryFinFile, ep.FinFileSize, ep.FinMtimeNS,
			ep.PrimaryTopic, int64(ep.PrimaryDurationNS), int64(ep.PrimaryFrameCount),
			int64(ep.GlobalStartNS), int64(ep.GlobalEndNS), int64(ep.GlobalDurationNS), int64(ep.TotalMessages), len(ep.VideoTopics),
			ep.QC.QCStatus, ep.QC.QCStatusSource, boolToInt(ep.QC.HasPassMarker), boolToInt(ep.QC.HasFailMarker), ep.QC.MarkerWarning,
			boolToInt(ep.QC.HasQCRecord), boolToInt(ep.QC.HasMetaJSON), boolToInt(ep.QC.HasMetaBeforeQC), boolToInt(ep.QC.HasMetadataYAML), boolToInt(ep.QC.HasUploadReceipt), boolToInt(ep.QC.Uploaded),
			ep.QC.InspectorID, ep.QC.InspectorUsername, ep.QC.InspectorSupplier,
			ep.QC.CollectorID, ep.QC.CollectorUsername, ep.QC.CollectorSupplier,
			ep.QC.InspectionStartedAt, ep.QC.InspectionUpdatedAt, ep.QC.InspectionEndedAt,
			ep.QC.QCStartTimeUnix, ep.QC.QCEndTimeUnix, ep.QC.QCStartTimeNS, ep.QC.QCEndTimeNS,
			ep.QC.QCDurationSeconds, ep.QC.QCTimingSource,
			ep.QC.TaskID, ep.QC.TaskName, ep.QC.EnvironmentID, ep.QC.SceneName,
			ep.QC.MetaOperatorID, ep.QC.SourceRecordingID, ep.QC.DeviceSN, ep.QC.RobotID, ep.QC.RobotModel, ep.QC.DeviceKitID,
			ep.QC.SoftwareBaseline, ep.QC.SOPVersion, ep.QC.TaskListVersion, ep.QC.City, ep.QC.StateProvince, ep.QC.Country,
			ep.QC.UploadStatus, ep.QC.UploadID, ep.QC.UploadPrefix, ep.QC.UploadCompletedAt,
			newLiveStatus, newUploadProgress, newFailStage, newFailReason, now, seq,
			runID, firstSeen, now,
		); err != nil {
			return summary, err
		}

		if _, err := upsertMetaStmt.Exec(
			ep.EpisodeID, string(finJSONBytes), ep.QC.QCIncompleteFieldsJSON, ep.QC.QCSelectedItemsJSON, ep.QC.QCRecordRaw,
			ep.QC.TaskInstruction, ep.QC.TaskVariation, ep.QC.CollectionItemsJSON, ep.QC.VersionsJSON, ep.QC.MetaJSONRaw,
			ep.QC.UploadFinalFile, ep.QC.UploadFinalSize, ep.QC.UploadRecordSHA256, ep.QC.UploadReceiptRaw,
			ep.QC.MetadataParseError, now,
		); err != nil {
			return summary, err
		}

		// 命中 MCAP 解析缓存且记录已存在时，episode_video_topics 内容与库内完全一致，跳过无意义的 DELETE+INSERT
		if !(exists && ep.CacheHit) {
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
	if len(req.Episodes) > 0 {
		s.notifySyncDirty()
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

// MarkEpisodeUploaded 当 SQLite 中已存在对应 episode_id 时同步更新其上传回执字段（不新增未扫描记录）
func (s *Store) MarkEpisodeUploaded(req UploadReceiptUpdate) error {
	if s == nil || s.db == nil || req.EpisodeID == "" {
		return nil
	}
	now := time.Now().Format(time.RFC3339)
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	seq := s.nextSyncSeq()
	res, err := tx.Exec(`
		UPDATE episodes
		SET has_upload_receipt = 1,
		    uploaded = 1,
		    upload_status = ?,
		    upload_id = ?,
		    upload_prefix = ?,
		    upload_completed_at = ?,
		    live_status = 'completed',
		    upload_progress = 1,
		    upload_speed_bps = 0,
		    current_upload_file = '',
		    failure_stage = '',
		    failure_reason = '',
		    live_updated_at = ?,
		    sync_seq = ?,
		    pg_synced = 0,
		    last_seen_at = ?
		WHERE episode_id = ?
	`, req.UploadStatus, req.UploadID, req.UploadPrefix, req.UploadCompletedAt, now, seq, now, req.EpisodeID)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n > 0 {
		if _, err := tx.Exec(`
			INSERT INTO episode_metadata (
				episode_id, upload_final_file, upload_final_size, upload_record_sha256, upload_receipt_raw, updated_at
			) VALUES (?, ?, ?, ?, ?, ?)
			ON CONFLICT(episode_id) DO UPDATE SET
				upload_final_file = excluded.upload_final_file,
				upload_final_size = excluded.upload_final_size,
				upload_record_sha256 = excluded.upload_record_sha256,
				upload_receipt_raw = excluded.upload_receipt_raw,
				updated_at = excluded.updated_at
		`, req.EpisodeID, req.UploadFinalFile, req.UploadFinalSize, req.UploadRecordSHA256, req.UploadReceiptRaw, now); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	if n > 0 {
		s.notifySyncDirty()
	}
	return nil
}

// UploadedEpisodeIngestRequest 描述「本次实际上传完成」直接计入人员时长统计的具名参数
type UploadedEpisodeIngestRequest struct {
	EpisodeID          string // 单条数据文件夹名（唯一主键）
	RelativePath       string // 不含盘符的正斜杠相对路径
	SourceBucket       string // 数据来源桶（data_original/upload）
	TaskDir            string // 任务目录名（如 PRT-584_site_006_op11）
	PrimaryFinFile     string // 主 FIN.mcap 文件名
	FinFileSize        int64  // 主 FIN.mcap 大小（字节）
	FinMtimeNS         int64  // 主 FIN.mcap 修改时间（Unix 纳秒）
	GlobalStartNS      uint64 // FIN.mcap 起始时间戳（纳秒）
	GlobalEndNS        uint64 // FIN.mcap 结束时间戳（纳秒）
	GlobalDurationNS   uint64 // FIN.mcap 全局时长（纳秒）
	UploadStatus       string // 上传状态（complete）
	UploadID           string // 云端 uploadId
	UploadPrefix       string // OSS 对象前缀
	UploadCompletedAt  string // 上传完成时间（ISO8601）
	UploadFinalFile    string // 回执校验的主 FIN 文件名
	UploadFinalSize    int64  // 回执校验的文件大小（字节）
	UploadRecordSHA256 string // 回执校验的 qc_record.json SHA-256
	UploadReceiptRaw   string // .qc_upload.json 原文
	MetaJSONRaw        string // meta.json 原文
	QCRecordRaw        string // qc_record.json 原文
	FinFilesJSON       string // FIN.mcap 文件名数组 JSON
}

// UpsertUploadedEpisode 将本次实际上传完成的数据计入人员时长统计（已有扫描记录仅刷新上传与质检状态，保留原主视频时长与排班人员）
func (s *Store) UpsertUploadedEpisode(req UploadedEpisodeIngestRequest) error {
	if s == nil || s.db == nil || strings.TrimSpace(req.EpisodeID) == "" {
		return nil
	}
	now := time.Now().Format(time.RFC3339)

	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	var (
		existingID, oldQC, oldRel, oldBucket                 string
		oldTaskDir, oldTaskCode, oldSiteCode, oldDirOpSuffix string
		oldOp, oldOpSource, oldMetaTaskID, oldMetaOperatorID string
	)
	err = tx.QueryRow(`
		SELECT episode_id, qc_status, relative_path, source_bucket,
		       task_dir, task_code, site_code, dir_operator_suffix,
		       operator_code, operator_source, meta_task_id, meta_operator_id
		FROM episodes
		WHERE episode_id = ?
	`, req.EpisodeID).Scan(
		&existingID, &oldQC, &oldRel, &oldBucket,
		&oldTaskDir, &oldTaskCode, &oldSiteCode, &oldDirOpSuffix,
		&oldOp, &oldOpSource, &oldMetaTaskID, &oldMetaOperatorID,
	)
	if err != nil && err != sql.ErrNoRows {
		return err
	}
	exists := err == nil

	seq := s.nextSyncSeq()
	if exists {
		parsedMeta := parseUploadedMetaSummary(req.MetaJSONRaw)
		parsedQC := parseUploadedQCSummary(req.QCRecordRaw)
		newRel := strings.TrimSpace(req.RelativePath)
		if newRel == "" {
			newRel = oldRel
		}
		newBucket := strings.TrimSpace(req.SourceBucket)
		if newBucket == "" {
			newBucket = oldBucket
		}
		idRes := resolveUpdatedEpisodeIdentity(episodeIdentitySnapshot{
			TaskDir:           oldTaskDir,
			TaskCode:          oldTaskCode,
			SiteCode:          oldSiteCode,
			DirOperatorSuffix: oldDirOpSuffix,
			OperatorCode:      oldOp,
			OperatorSource:    oldOpSource,
			MetaTaskID:        oldMetaTaskID,
			MetaOperatorID:    oldMetaOperatorID,
		}, episodeIdentityUpdate{
			TaskDir:        req.TaskDir,
			MetaTaskID:     parsedMeta.TaskID,
			MetaOperatorID: parsedMeta.OperatorID,
			QCTaskID:       parsedQC.TaskID,
		})
		if oldRel != newRel || oldOp != idRes.OperatorCode {
			if _, err := tx.Exec(`
				INSERT INTO episode_status_logs (
					episode_id, old_qc_status, new_qc_status, old_operator_code, new_operator_code,
					old_relative_path, new_relative_path, changed_at
				) VALUES (?, ?, 'pass', ?, ?, ?, ?, ?)
			`, req.EpisodeID, oldQC, oldOp, idRes.OperatorCode, oldRel, newRel, now); err != nil {
				return err
			}
		}
		if _, err := tx.Exec(`
			UPDATE episodes
			SET relative_path = ?,
			    source_bucket = ?,
			    task_dir = ?,
			    task_code = ?,
			    site_code = ?,
			    dir_operator_suffix = ?,
			    operator_code = ?,
			    operator_source = ?,
			    qc_status = 'pass',
			    qc_status_source = 'upload_complete',
			    has_pass_marker = 1,
			    has_fail_marker = 0,
			    has_qc_record = CASE WHEN ? <> '' THEN 1 ELSE has_qc_record END,
			    has_meta_json = CASE WHEN ? <> '' THEN 1 ELSE has_meta_json END,
			    meta_task_id = COALESCE(NULLIF(?, ''), meta_task_id),
			    task_name = COALESCE(NULLIF(?, ''), task_name),
			    environment_id = COALESCE(NULLIF(?, ''), environment_id),
			    scene_name = COALESCE(NULLIF(?, ''), scene_name),
			    meta_operator_id = COALESCE(NULLIF(?, ''), meta_operator_id),
			    has_upload_receipt = 1,
			    uploaded = 1,
			    upload_status = ?,
			    upload_id = ?,
			    upload_prefix = ?,
			    upload_completed_at = ?,
			    live_status = 'completed',
			    upload_progress = 1,
			    upload_speed_bps = 0,
			    current_upload_file = '',
			    failure_stage = '',
			    failure_reason = '',
			    live_updated_at = ?,
			    sync_seq = ?,
			    pg_synced = 0,
			    last_seen_at = ?
			WHERE episode_id = ?
		`, newRel, newBucket,
			idRes.TaskDir, idRes.TaskCode, idRes.SiteCode, idRes.DirOperatorSuffix,
			idRes.OperatorCode, idRes.OperatorSource,
			strings.TrimSpace(req.QCRecordRaw), strings.TrimSpace(req.MetaJSONRaw),
			parsedMeta.TaskID, parsedMeta.TaskName, parsedMeta.EnvironmentID, parsedMeta.SceneName, parsedMeta.OperatorID,
			req.UploadStatus, req.UploadID, req.UploadPrefix, req.UploadCompletedAt, now, seq, now, req.EpisodeID); err != nil {
			return err
		}
		if _, err := tx.Exec(`
			INSERT INTO episode_metadata (
				episode_id, fin_files_json, qc_record_raw, meta_json_raw,
				upload_final_file, upload_final_size, upload_record_sha256, upload_receipt_raw, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(episode_id) DO UPDATE SET
				fin_files_json = COALESCE(NULLIF(excluded.fin_files_json, ''), episode_metadata.fin_files_json),
				qc_record_raw = COALESCE(NULLIF(excluded.qc_record_raw, ''), episode_metadata.qc_record_raw),
				meta_json_raw = COALESCE(NULLIF(excluded.meta_json_raw, ''), episode_metadata.meta_json_raw),
				upload_final_file = excluded.upload_final_file,
				upload_final_size = excluded.upload_final_size,
				upload_record_sha256 = excluded.upload_record_sha256,
				upload_receipt_raw = excluded.upload_receipt_raw,
				updated_at = excluded.updated_at
		`, req.EpisodeID, nonEmptyJSON(req.FinFilesJSON, "[]"), req.QCRecordRaw, req.MetaJSONRaw,
			req.UploadFinalFile, req.UploadFinalSize, req.UploadRecordSHA256, req.UploadReceiptRaw, now); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		s.notifySyncDirty()
		return nil
	}

	// 新条目（此前未通过目录扫描入库）：零额外磁盘 I/O，直接以 FIN.mcap 全局时长与目录后缀/meta 入库
	taskInfo := qcmeta.ParseTaskDir(req.TaskDir)
	parsedMeta := parseUploadedMetaSummary(req.MetaJSONRaw)
	parsedQC := parseUploadedQCSummary(req.QCRecordRaw)

	taskCode := taskInfo.TaskCode
	if taskCode == "" {
		taskCode = parsedMeta.TaskID
	}
	if taskCode == "" {
		taskCode = parsedQC.TaskID
	}

	operatorCode := taskInfo.OperatorSuffix
	operatorSource := "dir_suffix"
	if operatorCode == "" {
		if parsedMeta.OperatorID != "" {
			operatorCode = parsedMeta.OperatorID
			operatorSource = "meta_json"
		} else {
			operatorCode = "未分配"
			operatorSource = "unassigned"
		}
	}

	opTime := qcmeta.ParseOperateTime(req.EpisodeID, 0, req.GlobalStartNS, parsedQC.StartTimeNS)
	bucket := strings.TrimSpace(req.SourceBucket)
	if bucket == "" {
		bucket = "upload"
	}
	finFilesJSON := strings.TrimSpace(req.FinFilesJSON)
	if finFilesJSON == "" && req.PrimaryFinFile != "" {
		b, _ := json.Marshal([]string{req.PrimaryFinFile})
		finFilesJSON = string(b)
	} else if finFilesJSON == "" {
		finFilesJSON = "[]"
	}

	if _, err := tx.Exec(`
		INSERT INTO episodes (
			episode_id, relative_path, source_bucket, task_dir, task_code, site_code, dir_operator_suffix,
			operate_time, operate_unix_ns, operate_date, operate_time_source,
			operator_code, operator_source, matched_schedule_rule, schedule_warning,
			scan_status, scan_error, primary_fin_file, fin_file_size, fin_mtime_ns,
			primary_topic, primary_duration_ns, primary_frame_count,
			global_start_ns, global_end_ns, global_duration_ns, total_messages, video_topic_count,
			qc_status, qc_status_source, has_pass_marker, has_fail_marker, marker_warning,
			has_qc_record, has_meta_json, has_meta_before_qc, has_metadata_yaml, has_upload_receipt, uploaded,
			inspector_id, inspector_username, inspector_supplier,
			collector_id, collector_username, collector_supplier,
			inspection_started_at, inspection_updated_at, inspection_ended_at,
			qc_start_time_unix, qc_end_time_unix, qc_start_time_ns, qc_end_time_ns,
			qc_duration_seconds, qc_timing_source,
			meta_task_id, task_name, environment_id, scene_name,
			meta_operator_id, source_recording_id, device_sn, robot_id, robot_model, device_kit_id,
			software_baseline, sop_version, task_list_version, city, state_province, country,
			upload_status, upload_id, upload_prefix, upload_completed_at,
			live_status, upload_progress, upload_speed_bps, current_upload_file, failure_stage, failure_reason, live_updated_at, sync_seq,
			last_scan_run_id, first_seen_at, last_seen_at
		) VALUES (
			?, ?, ?, ?, ?, ?, ?,
			?, ?, ?, ?,
			?, ?, '', '',
			'ok', '', ?, ?, ?,
			'upload_global', ?, 0,
			?, ?, ?, 0, 0,
			'pass', 'upload_complete', 1, 0, '',
			?, ?, 0, 0, 1, 1,
			?, ?, ?,
			?, ?, ?,
			?, ?, ?,
			?, ?, ?, ?,
			?, ?,
			?, ?, ?, ?,
			?, ?, ?, ?, ?, ?,
			?, ?, ?, ?, ?, ?,
			?, ?, ?, ?,
			'completed', 1, 0, '', '', '', ?, ?,
			0, ?, ?
		)
	`, req.EpisodeID, req.RelativePath, bucket, req.TaskDir, taskCode, taskInfo.SiteCode, taskInfo.OperatorSuffix,
		opTime.OperateTime, opTime.OperateUnixNS, opTime.OperateDate, opTime.TimeSource,
		operatorCode, operatorSource,
		req.PrimaryFinFile, req.FinFileSize, req.FinMtimeNS,
		int64(req.GlobalDurationNS),
		int64(req.GlobalStartNS), int64(req.GlobalEndNS), int64(req.GlobalDurationNS),
		boolToInt(strings.TrimSpace(req.QCRecordRaw) != ""), boolToInt(strings.TrimSpace(req.MetaJSONRaw) != ""),
		parsedQC.InspectorID, parsedQC.InspectorUsername, parsedQC.InspectorSupplier,
		parsedQC.CollectorID, parsedQC.CollectorUsername, parsedQC.CollectorSupplier,
		parsedQC.InspectionStartedAt, parsedQC.InspectionUpdatedAt, parsedQC.InspectionEndedAt,
		parsedQC.StartTimeUnix, parsedQC.EndTimeUnix, parsedQC.StartTimeNS, parsedQC.EndTimeNS,
		parsedQC.DurationSeconds, parsedQC.TimingSource,
		parsedMeta.TaskID, parsedMeta.TaskName, parsedMeta.EnvironmentID, parsedMeta.SceneName,
		parsedMeta.OperatorID, parsedMeta.SourceRecordingID, parsedMeta.DeviceSN, parsedMeta.RobotID, parsedMeta.RobotModel, parsedMeta.DeviceKitID,
		parsedMeta.SoftwareBaseline, parsedMeta.SOPVersion, parsedMeta.TaskListVersion, parsedMeta.City, parsedMeta.StateProvince, parsedMeta.Country,
		req.UploadStatus, req.UploadID, req.UploadPrefix, req.UploadCompletedAt,
		now, seq,
		now, now,
	); err != nil {
		return err
	}

	if _, err := tx.Exec(`
		INSERT INTO episode_metadata (
			episode_id, fin_files_json, qc_incomplete_fields_json, qc_selected_items_json, qc_record_raw,
			task_instruction, task_variation, collection_items_json, versions_json, meta_json_raw,
			upload_final_file, upload_final_size, upload_record_sha256, upload_receipt_raw,
			metadata_parse_error, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '', ?)
	`, req.EpisodeID, finFilesJSON, parsedQC.IncompleteFieldsJSON, parsedQC.SelectedItemsJSON, req.QCRecordRaw,
		parsedMeta.TaskInstruction, parsedMeta.TaskVariation, parsedMeta.CollectionItemsJSON, parsedMeta.VersionsJSON, req.MetaJSONRaw,
		req.UploadFinalFile, req.UploadFinalSize, req.UploadRecordSHA256, req.UploadReceiptRaw,
		now,
	); err != nil {
		return err
	}

	if err := tx.Commit(); err != nil {
		return err
	}
	s.notifySyncDirty()
	return nil
}

// ManualReviewEpisodeIngestRequest 描述「手动质检（合格/不合格/撤销）」实时同步至人员时长统计表的具名参数
type ManualReviewEpisodeIngestRequest struct {
	EpisodeID        string // 单条数据文件夹名（唯一主键）
	RelativePath     string // 不含盘符的正斜杠相对路径（不合格时为 fail_data 路径）
	SourceBucket     string // 数据来源桶（data_original/fail_data/upload）
	TaskDir          string // 任务目录名（如 PRT-584_site_006_op11）
	PrimaryFinFile   string // 主 FIN.mcap 文件名
	FinFileSize      int64  // 主 FIN.mcap 大小（字节）
	FinMtimeNS       int64  // 主 FIN.mcap 修改时间（Unix 纳秒）
	GlobalStartNS    uint64 // FIN.mcap 起始时间戳（纳秒）
	GlobalEndNS      uint64 // FIN.mcap 结束时间戳（纳秒）
	GlobalDurationNS uint64 // FIN.mcap 全局时长（纳秒）
	QCStatus         string // 质检状态（pass/fail/pending）
	QCStatusSource   string // 质检状态来源（为空时按状态自动填充）
	MetaJSONRaw      string // meta.json 原文
	QCRecordRaw      string // qc_record.json 原文
	FinFilesJSON     string // FIN.mcap 文件名数组 JSON
}

// UpsertManualReviewEpisode 将手动质检结果（pass / fail / pending）实时同步至 episodes 统计表；
// 已存在记录保留原主视频时长与排班人员，仅刷新质检状态、路径桶与元数据，并记录 episode_status_logs 审计日志；
// 尚未扫描入库的记录在标为 pass 或 fail 时直接按 FIN.mcap 全局时长入库，标为 pending 时不新增空记录。
func (s *Store) UpsertManualReviewEpisode(req ManualReviewEpisodeIngestRequest) error {
	if s == nil || s.db == nil || strings.TrimSpace(req.EpisodeID) == "" {
		return nil
	}
	qcStatus := strings.ToLower(strings.TrimSpace(req.QCStatus))
	if qcStatus != qcmeta.QCStatusPass && qcStatus != qcmeta.QCStatusFail && qcStatus != qcmeta.QCStatusPending {
		return fmt.Errorf("无效的手动质检状态: %s", req.QCStatus)
	}
	return s.SyncManualReviewState(ManualReviewSyncRequest{
		EpisodeID:        req.EpisodeID,
		RelativePath:     req.RelativePath,
		SourceBucket:     req.SourceBucket,
		TaskDir:          req.TaskDir,
		PrimaryFinFile:   req.PrimaryFinFile,
		FinFileSize:      req.FinFileSize,
		FinMtimeNS:       req.FinMtimeNS,
		GlobalStartNS:    req.GlobalStartNS,
		GlobalEndNS:      req.GlobalEndNS,
		GlobalDurationNS: req.GlobalDurationNS,
		QCStatus:         qcStatus,
		QCStatusSource:   req.QCStatusSource,
		MetaJSONRaw:      req.MetaJSONRaw,
		QCRecordRaw:      req.QCRecordRaw,
		FinFilesJSON:     req.FinFilesJSON,
	})
}

type uploadedMetaSummary struct {
	TaskID              string
	TaskName            string
	TaskInstruction     string
	TaskVariation       string
	EnvironmentID       string
	SceneName           string
	OperatorID          string
	SourceRecordingID   string
	DeviceSN            string
	RobotID             string
	RobotModel          string
	DeviceKitID         string
	SoftwareBaseline    string
	SOPVersion          string
	TaskListVersion     string
	City                string
	StateProvince       string
	Country             string
	CollectionItemsJSON string
	VersionsJSON        string
	Collector           *qcmeta.AccountInfo
}

func parseUploadedMetaSummary(raw string) uploadedMetaSummary {
	var parsed struct {
		DeviceSN          string              `json:"device_sn"`
		RobotID           string              `json:"robot-id"`
		RobotModel        string              `json:"robot_model"`
		DeviceKitID       string              `json:"device_kit_id"`
		SoftwareBaseline  string              `json:"software_baseline"`
		SOPVersion        string              `json:"sop_version"`
		TaskListVersion   string              `json:"task_list_version"`
		City              string              `json:"city"`
		StateProvince     string              `json:"state_province"`
		Country           string              `json:"country"`
		TaskID            string              `json:"task-id"`
		TaskName          string              `json:"task_name"`
		TaskInstruction   string              `json:"task_instruction"`
		TaskVariation     string              `json:"task_variation"`
		EnvironmentID     string              `json:"environment-id"`
		SceneName         string              `json:"scene_name"`
		OperatorID        string              `json:"operator-id"`
		SourceRecordingID string              `json:"source_recording_id"`
		CollectionItems   json.RawMessage     `json:"collection_items"`
		Versions          json.RawMessage     `json:"versions"`
		Collector         *qcmeta.AccountInfo `json:"collector"`
	}
	if strings.TrimSpace(raw) == "" {
		return uploadedMetaSummary{}
	}
	if json.Unmarshal([]byte(raw), &parsed) != nil {
		return uploadedMetaSummary{}
	}
	return uploadedMetaSummary{
		TaskID:              strings.TrimSpace(parsed.TaskID),
		TaskName:            strings.TrimSpace(parsed.TaskName),
		TaskInstruction:     strings.TrimSpace(parsed.TaskInstruction),
		TaskVariation:       strings.TrimSpace(parsed.TaskVariation),
		EnvironmentID:       strings.TrimSpace(parsed.EnvironmentID),
		SceneName:           strings.TrimSpace(parsed.SceneName),
		OperatorID:          strings.TrimSpace(parsed.OperatorID),
		SourceRecordingID:   strings.TrimSpace(parsed.SourceRecordingID),
		DeviceSN:            strings.TrimSpace(parsed.DeviceSN),
		RobotID:             strings.TrimSpace(parsed.RobotID),
		RobotModel:          strings.TrimSpace(parsed.RobotModel),
		DeviceKitID:         strings.TrimSpace(parsed.DeviceKitID),
		SoftwareBaseline:    strings.TrimSpace(parsed.SoftwareBaseline),
		SOPVersion:          strings.TrimSpace(parsed.SOPVersion),
		TaskListVersion:     strings.TrimSpace(parsed.TaskListVersion),
		City:                strings.TrimSpace(parsed.City),
		StateProvince:       strings.TrimSpace(parsed.StateProvince),
		Country:             strings.TrimSpace(parsed.Country),
		CollectionItemsJSON: strings.TrimSpace(string(parsed.CollectionItems)),
		VersionsJSON:        strings.TrimSpace(string(parsed.Versions)),
		Collector:           parsed.Collector,
	}
}

type uploadedQCSummary struct {
	TaskID               string
	InspectorID          string
	InspectorUsername    string
	InspectorSupplier    string
	CollectorID          string
	CollectorUsername    string
	CollectorSupplier    string
	InspectionStartedAt  string
	InspectionUpdatedAt  string
	InspectionEndedAt    string
	StartTimeUnix        string
	EndTimeUnix          string
	StartTimeNS          string
	EndTimeNS            string
	DurationSeconds      float64
	TimingSource         string
	IncompleteFieldsJSON string
	SelectedItemsJSON    string
}

func parseUploadedQCSummary(raw string) uploadedQCSummary {
	var parsed struct {
		InspectionStartedAt string              `json:"inspection_started_at"`
		InspectionUpdatedAt string              `json:"inspection_updated_at"`
		InspectionEndedAt   string              `json:"inspection_ended_at"`
		StartTimeUnix       json.RawMessage     `json:"start_time_unix"`
		EndTimeUnix         json.RawMessage     `json:"end_time_unix"`
		StartTimeNS         json.RawMessage     `json:"start_time_ns"`
		EndTimeNS           json.RawMessage     `json:"end_time_ns"`
		DurationSeconds     float64             `json:"collection_duration_seconds"`
		TimingSource        string              `json:"timing_source"`
		IncompleteFields    json.RawMessage     `json:"incomplete_fields"`
		Inspector           *qcmeta.AccountInfo `json:"inspector"`
		Collector           *qcmeta.AccountInfo `json:"collector"`
		TaskID              string              `json:"task_id"`
		SelectedItems       json.RawMessage     `json:"selected_items"`
	}
	if strings.TrimSpace(raw) == "" {
		return uploadedQCSummary{}
	}
	if json.Unmarshal([]byte(raw), &parsed) != nil {
		return uploadedQCSummary{}
	}
	out := uploadedQCSummary{
		TaskID:               strings.TrimSpace(parsed.TaskID),
		InspectionStartedAt:  strings.TrimSpace(parsed.InspectionStartedAt),
		InspectionUpdatedAt:  strings.TrimSpace(parsed.InspectionUpdatedAt),
		InspectionEndedAt:    strings.TrimSpace(parsed.InspectionEndedAt),
		StartTimeUnix:        rawJSONScalar(parsed.StartTimeUnix),
		EndTimeUnix:          rawJSONScalar(parsed.EndTimeUnix),
		StartTimeNS:          rawJSONScalar(parsed.StartTimeNS),
		EndTimeNS:            rawJSONScalar(parsed.EndTimeNS),
		DurationSeconds:      parsed.DurationSeconds,
		TimingSource:         strings.TrimSpace(parsed.TimingSource),
		IncompleteFieldsJSON: strings.TrimSpace(string(parsed.IncompleteFields)),
		SelectedItemsJSON:    strings.TrimSpace(string(parsed.SelectedItems)),
	}
	if parsed.Inspector != nil {
		out.InspectorID = strings.TrimSpace(parsed.Inspector.ID)
		out.InspectorUsername = strings.TrimSpace(parsed.Inspector.Username)
		out.InspectorSupplier = strings.TrimSpace(parsed.Inspector.Supplier)
	}
	if parsed.Collector != nil {
		out.CollectorID = strings.TrimSpace(parsed.Collector.ID)
		out.CollectorUsername = strings.TrimSpace(parsed.Collector.Username)
		out.CollectorSupplier = strings.TrimSpace(parsed.Collector.Supplier)
	}
	return out
}

func rawJSONScalar(raw json.RawMessage) string {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return ""
	}
	if strings.HasPrefix(trimmed, `"`) && strings.HasSuffix(trimmed, `"`) {
		if unq, err := strconv.Unquote(trimmed); err == nil {
			return strings.TrimSpace(unq)
		}
	}
	return trimmed
}
