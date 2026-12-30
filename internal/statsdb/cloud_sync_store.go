package statsdb

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"mcap-time/internal/qcmeta"
)

const (
	// MetaKeySyncedEpisodeSeq 记录已同步至云端 PG 的 episodes 最大 sync_seq 水位
	MetaKeySyncedEpisodeSeq = "pg_synced_episode_seq"
	// MetaKeySyncedStatusLogID 记录已同步至云端 PG 的 episode_status_logs 最大 id 水位
	MetaKeySyncedStatusLogID = "pg_synced_status_log_id"
	// MetaKeySyncedUploadRecordSeq 记录已同步至云端 PG 的 upload_records 最大 sync_seq 水位
	MetaKeySyncedUploadRecordSeq = "pg_synced_upload_record_seq"
)

// UploadLibrarySyncItem 描述「数据上传」目录挂载或刷新后同步到本地 episodes 的单条数据摘要
type UploadLibrarySyncItem struct {
	EpisodeID        string // 单条数据文件夹名（唯一主键）
	RelativePath     string // 剥离盘符后的正斜杠相对路径
	SourceBucket     string // 来源桶（data_original/fail_data/upload）
	TaskDir          string // 任务目录名
	PrimaryFinFile   string // 主 FIN.mcap 文件名
	FinFileSize      int64  // 主 FIN.mcap 文件大小（字节）
	FinMtimeNS       int64  // 主 FIN.mcap 修改时间（Unix 纳秒）
	GlobalStartNS    uint64 // 采集起始纳秒时间戳
	GlobalEndNS      uint64 // 采集结束纳秒时间戳
	GlobalDurationNS uint64 // 采集全局时长（纳秒）
	QCStatus         string // 当前质检状态（pass/fail/pending）
	Uploaded         bool   // 是否已有上传回执确认完成
	UploadID         string // 已上传回执中的 uploadId
	UploadPrefix     string // 已上传回执中的 OSS 前缀
	UploadCompletedAt string // 已上传完成时间
	ValidationError  string // 目录或元数据校验异常（为空表示校验正常）
	MetaJSONRaw      string // meta.json 原文（可选）
	QCRecordRaw      string // qc_record.json 原文（可选）
}

// ManualReviewSyncRequest 描述手动质检（合格/不合格/撤销）及云端质检同步状态变更的落库参数
type ManualReviewSyncRequest struct {
	EpisodeID           string // 单条数据文件夹名（唯一主键）
	RelativePath        string // 不含盘符的正斜杠相对路径
	SourceBucket        string // 数据来源桶（data_original/fail_data/upload）
	TaskDir             string // 任务目录名
	PrimaryFinFile      string // 主 FIN.mcap 文件名
	FinFileSize         int64  // 主 FIN.mcap 大小（字节）
	FinMtimeNS          int64  // 主 FIN.mcap 修改时间（Unix 纳秒）
	GlobalStartNS       uint64 // 采集起始纳秒时间戳
	GlobalEndNS         uint64 // 采集结束纳秒时间戳
	GlobalDurationNS    uint64 // 采集全局时长（纳秒）
	QCStatus            string // 质检状态（pass/fail/pending；若仅更新同步错误可留空保留原值）
	QCStatusSource      string // 质检状态来源
	ReviewSyncError     string // 云端质检同步报错（非空时记为 review_sync 阶段失败）
	ClearReviewSyncFail bool   // 云端质检同步成功或撤销重置时清空 review_sync 阶段失败
	MetaJSONRaw         string // meta.json 原文
	QCRecordRaw         string // qc_record.json 原文
	FinFilesJSON        string // FIN.mcap 文件名数组 JSON
}

// LiveUploadStateUpdate 描述上传任务状态跃迁时写入本地 episodes 的实时状态参数
type LiveUploadStateUpdate struct {
	EpisodeID         string  // 单条数据文件夹名（唯一主键）
	RelativePath      string  // 剥离盘符后的相对路径（新建行时使用）
	SourceBucket      string  // 来源桶（新建行时使用）
	TaskDir           string  // 任务目录名
	PrimaryFinFile    string  // 主 FIN.mcap 文件名
	FinFileSize       int64   // 主 FIN.mcap 大小（字节）
	FinMtimeNS        int64   // 主 FIN.mcap 修改时间（Unix 纳秒）
	GlobalStartNS     uint64  // 采集起始纳秒时间戳
	GlobalEndNS       uint64  // 采集结束纳秒时间戳
	GlobalDurationNS  uint64  // 采集全局时长（纳秒）
	QCStatus          string  // 当前质检状态（新建行时使用）
	LiveStatus        string  // 新状态（idle/queued/preparing/uploading/verifying/paused/cancelled/error/completed）
	UploadProgress    float64 // 当前进度（0..1）
	TransferredBytes  int64   // 已传输字节数
	UploadTotalBytes  int64   // 待上传总字节数
	UploadSpeedBPS    float64 // 最近速率（B/s）
	CurrentUploadFile string  // 当前正在传输的文件名
	ErrorMessage      string  // 状态为 error 时的失败原因
	UploadID          string  // 可选：云端 uploadId
	UploadPrefix      string  // 可选：OSS 前缀
	UploadCompletedAt string  // 可选：上传完成时间
}

// EpisodeSyncBundle 描述单条待同步至云端 PG 的全量数据（主表 + 元数据附属表 + 视频 Topic 明细）
type EpisodeSyncBundle struct {
	SyncSeq                int64              // 本地变更序号
	EpisodeID              string             // 主键
	RelativePath           string             // 相对路径
	SourceBucket           string             // 来源桶
	TaskDir                string             // 任务目录
	TaskCode               string             // 标准任务编号
	SiteCode               string             // 站点编号
	DirOperatorSuffix      string             // 目录后缀人员
	OperateTime            string             // 操作时间
	OperateUnixNS          int64              // 操作时间纳秒
	OperateDate            string             // 操作日期
	OperateTimeSource      string             // 操作时间来源
	OperatorCode           string             // 采集人员编号
	OperatorSource         string             // 人员归属来源
	MatchedScheduleRule    string             // 命中排班规则
	ScheduleWarning        string             // 排班告警
	ScanStatus             string             // 扫描状态
	ScanError              string             // 扫描异常
	PrimaryFinFile         string             // 主 FIN 文件名
	FinFileSize            int64              // 主 FIN 字节数
	FinMtimeNS             int64              // 主 FIN 修改时间纳秒
	PrimaryTopic           string             // 主视频 Topic
	PrimaryDurationNS      int64              // 主视频时长纳秒
	PrimaryFrameCount      int64              // 主视频帧数
	GlobalStartNS          int64              // 全局起始纳秒
	GlobalEndNS            int64              // 全局结束纳秒
	GlobalDurationNS       int64              // 全局时长纳秒
	TotalMessages          int64              // 总消息数
	VideoTopicCount        int                // 视频 Topic 数
	QCStatus               string             // 质检状态
	QCStatusSource         string             // 质检状态来源
	HasPassMarker          int                // 是否有合格标记
	HasFailMarker          int                // 是否有不合格标记
	MarkerWarning          string             // 标记告警
	HasQCRecord            int                // 是否有 qc_record.json
	HasMetaJSON            int                // 是否有 meta.json
	HasMetaBeforeQC        int                // 是否有 meta.before-qc.json
	HasMetadataYAML        int                // 是否有 metadata.yaml
	HasUploadReceipt       int                // 是否有 .qc_upload.json
	Uploaded               int                // 是否已上传
	InspectorID            string             // 质检员 ID
	InspectorUsername      string             // 质检员名称
	InspectorSupplier      string             // 质检员供应商
	CollectorID            string             // 采集员 ID
	CollectorUsername      string             // 采集员名称
	CollectorSupplier      string             // 采集员供应商
	InspectionStartedAt    string             // 质检开始时间
	InspectionUpdatedAt    string             // 质检更新时间
	InspectionEndedAt      string             // 质检结束时间
	QCStartTimeUnix        string             // qc_record Unix 起点
	QCEndTimeUnix          string             // qc_record Unix 终点
	QCStartTimeNS          string             // qc_record 纳秒起点
	QCEndTimeNS            string             // qc_record 纳秒终点
	QCDurationSeconds      float64            // qc_record 时长秒
	QCTimingSource         string             // qc_record 时间来源
	MetaTaskID             string             // meta 任务 ID
	TaskName               string             // 任务名称
	EnvironmentID          string             // 环境编号
	SceneName              string             // 场景名称
	MetaOperatorID         string             // meta 操作员 ID
	SourceRecordingID      string             // 源录制 ID
	DeviceSN               string             // 设备 SN
	RobotID                string             // 机器人 ID
	RobotModel             string             // 机器人型号
	DeviceKitID            string             // 设备套件 ID
	SoftwareBaseline       string             // 软件基线
	SOPVersion             string             // SOP 版本
	TaskListVersion        string             // 任务清单版本
	City                   string             // 城市
	StateProvince          string             // 省份
	Country                string             // 国家
	UploadStatus           string             // 上传状态
	UploadID               string             // 上传 ID
	UploadPrefix           string             // OSS 前缀
	UploadCompletedAt      string             // 上传完成时间
	LiveStatus             string             // 实时状态
	UploadProgress         float64            // 上传进度
	TransferredBytes       int64              // 已传输字节
	UploadTotalBytes       int64              // 总字节
	UploadSpeedBPS         float64            // 上传速度
	CurrentUploadFile      string             // 当前传输文件
	FailureStage           string             // 失败阶段
	FailureReason          string             // 失败原因
	LiveUpdatedAt          string             // 实时状态更新时间
	FirstSeenAt            string             // 首次入库时间
	LastSeenAt             string             // 最近更新时间
	HasMetadataRow         bool               // 是否存在 episode_metadata 附属行
	FinFilesJSON           string             // FIN 列表 JSON
	QCIncompleteFieldsJSON string             // 未填完整字段 JSON
	QCSelectedItemsJSON    string             // 选定物品 JSON
	QCRecordRaw            string             // qc_record 原文
	TaskInstruction        string             // 任务说明
	TaskVariation          string             // 任务变体
	CollectionItemsJSON    string             // 采集物品 JSON
	VersionsJSON           string             // 版本 JSON
	MetaJSONRaw            string             // meta 原文
	UploadFinalFile        string             // 回执主 FIN 文件
	UploadFinalSize        int64              // 回执文件大小
	UploadRecordSHA256     string             // 回执记录哈希
	UploadReceiptRaw       string             // 回执原文
	MetadataParseError     string             // 元数据解析错误
	VideoTopics            []VideoTopicDetail // 多视频通道明细
}

// StatusLogSyncRow 描述待同步至云端 PG 的单条状态变更审计日志
type StatusLogSyncRow struct {
	LocalLogID      int64  // 本地 SQLite episode_status_logs 自增 ID
	EpisodeID       string // 关联数据 ID
	OldQCStatus     string // 变更前质检状态
	NewQCStatus     string // 变更后质检状态
	OldOperatorCode string // 变更前采集人员
	NewOperatorCode string // 变更后采集人员
	OldRelativePath string // 变更前相对路径
	NewRelativePath string // 变更后相对路径
	ChangedAt       string // 变更发生时间
}

// UploadRecordSyncRow 描述待同步至云端 PG 的单条上传全量审计记录
type UploadRecordSyncRow struct {
	UploadRecordEntry
	SyncSeq int64 // 本地变更递增序号
}

// GetMetaValue 读取 schema_meta 中指定键的值（不存在返回空字符串）
func (s *Store) GetMetaValue(key string) (string, error) {
	if s == nil || s.db == nil || strings.TrimSpace(key) == "" {
		return "", nil
	}
	var val string
	err := s.db.QueryRow(`SELECT value FROM schema_meta WHERE key = ?`, strings.TrimSpace(key)).Scan(&val)
	if err == sql.ErrNoRows {
		return "", nil
	}
	return val, err
}

// SetMetaValue 写入或更新 schema_meta 中指定键的值
func (s *Store) SetMetaValue(key, value string) error {
	if s == nil || s.db == nil || strings.TrimSpace(key) == "" {
		return nil
	}
	now := time.Now().Format(time.RFC3339)
	_, err := s.db.Exec(`
		INSERT INTO schema_meta (key, value, updated_at)
		VALUES (?, ?, ?)
		ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at
	`, strings.TrimSpace(key), value, now)
	return err
}

// SyncUploadLibraryBatch 批量将「数据上传」页挂载/刷新扫描到的条目同步至本地 episodes 与 episode_metadata
func (s *Store) SyncUploadLibraryBatch(items []UploadLibrarySyncItem) error {
	if s == nil || s.db == nil || len(items) == 0 {
		return nil
	}
	now := time.Now().Format(time.RFC3339)
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	selectStmt, err := tx.Prepare(`
		SELECT qc_status, uploaded, live_status, failure_stage, failure_reason,
		       relative_path, source_bucket,
		       task_dir, task_code, site_code, dir_operator_suffix,
		       operator_code, operator_source, meta_task_id, meta_operator_id,
		       upload_progress
		FROM episodes
		WHERE episode_id = ?
	`)
	if err != nil {
		return err
	}
	defer selectStmt.Close()

	insertLogStmt, err := tx.Prepare(`
		INSERT INTO episode_status_logs (
			episode_id, old_qc_status, new_qc_status, old_operator_code, new_operator_code,
			old_relative_path, new_relative_path, changed_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
	`)
	if err != nil {
		return err
	}
	defer insertLogStmt.Close()

	changed := false
	for _, item := range items {
		epID := strings.TrimSpace(item.EpisodeID)
		if epID == "" {
			continue
		}
		qcStatus := normalizeQCStatus(item.QCStatus)
		valErr := strings.TrimSpace(item.ValidationError)

		var (
			oldQC, oldLive, oldFailStage, oldFailReason             string
			oldRel, oldBucket                                       string
			oldTaskDir, oldTaskCode, oldSiteCode, oldDirOpSuffix    string
			oldOp, oldOpSource, oldMetaTaskID, oldMetaOperatorID    string
			oldUploaded                                             int
			oldProgress                                             float64
		)
		err := selectStmt.QueryRow(epID).Scan(
			&oldQC, &oldUploaded, &oldLive, &oldFailStage, &oldFailReason,
			&oldRel, &oldBucket,
			&oldTaskDir, &oldTaskCode, &oldSiteCode, &oldDirOpSuffix,
			&oldOp, &oldOpSource, &oldMetaTaskID, &oldMetaOperatorID,
			&oldProgress,
		)
		if err != nil && err != sql.ErrNoRows {
			return err
		}
		exists := err == nil

		if exists {
			newUploaded := oldUploaded
			if item.Uploaded {
				newUploaded = 1
			}
			newLive := oldLive
			if newLive == "" {
				newLive = "idle"
			}
			newProgress := oldProgress
			newFailStage := oldFailStage
			newFailReason := oldFailReason

			if newUploaded == 1 {
				newLive = "completed"
				newProgress = 1
				newFailStage = ""
				newFailReason = ""
			} else if valErr != "" {
				newLive = "error"
				newFailStage = "validate"
				newFailReason = valErr
			} else if oldFailStage == "validate" || oldFailStage == "scan" {
				newFailStage = ""
				newFailReason = ""
				if newLive == "error" {
					newLive = "idle"
				}
			}

			newRel := strings.TrimSpace(item.RelativePath)
			if newRel == "" {
				newRel = oldRel
			}
			newBucket := strings.TrimSpace(item.SourceBucket)
			if newBucket == "" {
				newBucket = oldBucket
			}

			parsedMeta := parseUploadedMetaSummary(item.MetaJSONRaw)
			parsedQC := parseUploadedQCSummary(item.QCRecordRaw)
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
				TaskDir:        item.TaskDir,
				MetaTaskID:     parsedMeta.TaskID,
				MetaOperatorID: parsedMeta.OperatorID,
				QCTaskID:       parsedQC.TaskID,
			})

			// 仅当关键状态、路径、任务目录或人员字段真正变化时更新并递增 sync_seq，避免无变更刷新产生无效同步流量
			if oldQC == qcStatus && oldUploaded == newUploaded && oldLive == newLive &&
				oldFailStage == newFailStage && oldFailReason == newFailReason &&
				oldRel == newRel && oldBucket == newBucket &&
				oldTaskDir == idRes.TaskDir && oldTaskCode == idRes.TaskCode &&
				oldSiteCode == idRes.SiteCode && oldDirOpSuffix == idRes.DirOperatorSuffix &&
				oldOp == idRes.OperatorCode && oldOpSource == idRes.OperatorSource {
				continue
			}

			if oldQC != qcStatus || oldRel != newRel || oldOp != idRes.OperatorCode {
				if _, err := insertLogStmt.Exec(epID, oldQC, qcStatus, oldOp, idRes.OperatorCode, oldRel, newRel, now); err != nil {
					return err
				}
			}

			hasPass := boolToInt(qcStatus == qcmeta.QCStatusPass)
			hasFail := boolToInt(qcStatus == qcmeta.QCStatusFail)
			seq := s.nextSyncSeq()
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
				    qc_status = ?,
				    has_pass_marker = ?,
				    has_fail_marker = ?,
				    uploaded = ?,
				    has_upload_receipt = CASE WHEN ? = 1 THEN 1 ELSE has_upload_receipt END,
				    upload_id = COALESCE(NULLIF(?, ''), upload_id),
				    upload_prefix = COALESCE(NULLIF(?, ''), upload_prefix),
				    upload_completed_at = COALESCE(NULLIF(?, ''), upload_completed_at),
				    live_status = ?,
				    upload_progress = ?,
				    failure_stage = ?,
				    failure_reason = ?,
				    live_updated_at = ?,
				    sync_seq = ?,
				    pg_synced = 0,
				    last_seen_at = ?
				WHERE episode_id = ?
			`, newRel, newBucket,
				idRes.TaskDir, idRes.TaskCode, idRes.SiteCode, idRes.DirOperatorSuffix,
				idRes.OperatorCode, idRes.OperatorSource,
				qcStatus, hasPass, hasFail, newUploaded, newUploaded,
				strings.TrimSpace(item.UploadID), strings.TrimSpace(item.UploadPrefix), strings.TrimSpace(item.UploadCompletedAt),
				newLive, newProgress, newFailStage, newFailReason, now, seq, now, epID); err != nil {
				return err
			}
			changed = true
			continue
		}

		// 尚不在本地 episodes 中：直接按上传目录扫描结果新建记录
		liveStatus := "idle"
		uploadProgress := 0.0
		failStage := ""
		failReason := ""
		if item.Uploaded {
			liveStatus = "completed"
			uploadProgress = 1
		} else if valErr != "" {
			liveStatus = "error"
			failStage = "validate"
			failReason = valErr
		}
		if err := s.insertCoarseEpisodeTx(tx, coarseEpisodeInsertParams{
			EpisodeID:         epID,
			RelativePath:      strings.TrimSpace(item.RelativePath),
			SourceBucket:      strings.TrimSpace(item.SourceBucket),
			TaskDir:           strings.TrimSpace(item.TaskDir),
			PrimaryFinFile:    strings.TrimSpace(item.PrimaryFinFile),
			FinFileSize:       item.FinFileSize,
			FinMtimeNS:        item.FinMtimeNS,
			GlobalStartNS:     item.GlobalStartNS,
			GlobalEndNS:       item.GlobalEndNS,
			GlobalDurationNS:  item.GlobalDurationNS,
			QCStatus:          qcStatus,
			QCStatusSource:    "upload_library",
			Uploaded:          item.Uploaded,
			UploadID:          strings.TrimSpace(item.UploadID),
			UploadPrefix:      strings.TrimSpace(item.UploadPrefix),
			UploadCompletedAt: strings.TrimSpace(item.UploadCompletedAt),
			LiveStatus:        liveStatus,
			UploadProgress:    uploadProgress,
			FailureStage:      failStage,
			FailureReason:     failReason,
			MetaJSONRaw:       item.MetaJSONRaw,
			QCRecordRaw:       item.QCRecordRaw,
			Now:               now,
		}); err != nil {
			return err
		}
		changed = true
	}

	if err := tx.Commit(); err != nil {
		return err
	}
	if changed {
		s.notifySyncDirty()
	}
	return nil
}

// SyncManualReviewState 同步手动质检（合格/不合格/撤销）及云端质检同步报错状态到本地 episodes
func (s *Store) SyncManualReviewState(req ManualReviewSyncRequest) error {
	if s == nil || s.db == nil || strings.TrimSpace(req.EpisodeID) == "" {
		return nil
	}
	epID := strings.TrimSpace(req.EpisodeID)
	qcStatus := strings.ToLower(strings.TrimSpace(req.QCStatus))
	if qcStatus != "" && qcStatus != qcmeta.QCStatusPass && qcStatus != qcmeta.QCStatusFail && qcStatus != qcmeta.QCStatusPending {
		return fmt.Errorf("无效的手动质检状态: %s", req.QCStatus)
	}
	reviewErr := strings.TrimSpace(req.ReviewSyncError)
	now := time.Now().Format(time.RFC3339)
	parsedMeta := parseUploadedMetaSummary(req.MetaJSONRaw)
	parsedQC := parseUploadedQCSummary(req.QCRecordRaw)

	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	var (
		oldQCStatus, oldOperatorCode, oldOperatorSource, oldRelPath, oldBucket string
		oldTaskDir, oldTaskCode, oldSiteCode, oldDirOpSuffix                   string
		oldMetaTaskID, oldMetaOperatorID                                       string
		oldLiveStatus, oldFailStage, oldFailReason                             string
		oldUploaded                                                            int
	)
	err = tx.QueryRow(`
		SELECT qc_status, operator_code, operator_source, relative_path, source_bucket,
		       task_dir, task_code, site_code, dir_operator_suffix,
		       meta_task_id, meta_operator_id,
		       live_status, failure_stage, failure_reason, uploaded
		FROM episodes
		WHERE episode_id = ?
	`, epID).Scan(
		&oldQCStatus, &oldOperatorCode, &oldOperatorSource, &oldRelPath, &oldBucket,
		&oldTaskDir, &oldTaskCode, &oldSiteCode, &oldDirOpSuffix,
		&oldMetaTaskID, &oldMetaOperatorID,
		&oldLiveStatus, &oldFailStage, &oldFailReason, &oldUploaded,
	)
	if err != nil && err != sql.ErrNoRows {
		return err
	}
	exists := err == nil

	if exists {
		newQC := qcStatus
		if newQC == "" {
			newQC = oldQCStatus
		}
		hasPassMarker := boolToInt(newQC == qcmeta.QCStatusPass)
		hasFailMarker := boolToInt(newQC == qcmeta.QCStatusFail)
		qcStatusSource := strings.TrimSpace(req.QCStatusSource)
		if qcStatusSource == "" {
			if newQC == qcmeta.QCStatusPending {
				qcStatusSource = "manual_review_undo"
			} else {
				qcStatusSource = "manual_review"
			}
		}

		newRelPath := strings.TrimSpace(req.RelativePath)
		if newRelPath == "" {
			newRelPath = oldRelPath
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
			OperatorCode:      oldOperatorCode,
			OperatorSource:    oldOperatorSource,
			MetaTaskID:        oldMetaTaskID,
			MetaOperatorID:    oldMetaOperatorID,
		}, episodeIdentityUpdate{
			TaskDir:        req.TaskDir,
			MetaTaskID:     parsedMeta.TaskID,
			MetaOperatorID: parsedMeta.OperatorID,
			QCTaskID:       parsedQC.TaskID,
		})

		newLive := oldLiveStatus
		if newLive == "" {
			newLive = "idle"
		}
		newFailStage := oldFailStage
		newFailReason := oldFailReason
		if oldUploaded == 1 {
			newLive = "completed"
			newFailStage = ""
			newFailReason = ""
		} else if reviewErr != "" {
			newLive = "error"
			newFailStage = "review_sync"
			newFailReason = reviewErr
		} else if req.ClearReviewSyncFail || newQC == qcmeta.QCStatusPending || newQC == qcmeta.QCStatusFail {
			if newFailStage == "review_sync" || (newQC == qcmeta.QCStatusFail && newFailStage == "upload") {
				newFailStage = ""
				newFailReason = ""
				if newLive == "error" {
					newLive = "idle"
				}
			}
			if newQC == qcmeta.QCStatusFail && (newLive == "queued" || newLive == "paused" || newLive == "error") && newFailStage == "" {
				newLive = "idle"
			}
		}

		if oldQCStatus != newQC || oldRelPath != newRelPath || oldOperatorCode != idRes.OperatorCode {
			if _, err := tx.Exec(`
				INSERT INTO episode_status_logs (
					episode_id, old_qc_status, new_qc_status, old_operator_code, new_operator_code,
					old_relative_path, new_relative_path, changed_at
				) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
			`, epID, oldQCStatus, newQC, oldOperatorCode, idRes.OperatorCode, oldRelPath, newRelPath, now); err != nil {
				return err
			}
		}

		clearEndedAt := boolToInt(newQC == qcmeta.QCStatusPending)
		seq := s.nextSyncSeq()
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
			    qc_status = ?,
			    qc_status_source = ?,
			    has_pass_marker = ?,
			    has_fail_marker = ?,
			    marker_warning = '',
			    has_qc_record = CASE WHEN ? <> '' THEN 1 ELSE has_qc_record END,
			    has_meta_json = CASE WHEN ? <> '' THEN 1 ELSE has_meta_json END,
			    inspector_id = COALESCE(NULLIF(?, ''), inspector_id),
			    inspector_username = COALESCE(NULLIF(?, ''), inspector_username),
			    inspector_supplier = COALESCE(NULLIF(?, ''), inspector_supplier),
			    collector_id = COALESCE(NULLIF(?, ''), collector_id),
			    collector_username = COALESCE(NULLIF(?, ''), collector_username),
			    collector_supplier = COALESCE(NULLIF(?, ''), collector_supplier),
			    inspection_started_at = COALESCE(NULLIF(?, ''), inspection_started_at),
			    inspection_updated_at = COALESCE(NULLIF(?, ''), inspection_updated_at),
			    inspection_ended_at = CASE WHEN ? = 1 THEN '' ELSE COALESCE(NULLIF(?, ''), inspection_ended_at) END,
			    meta_task_id = COALESCE(NULLIF(?, ''), meta_task_id),
			    task_name = COALESCE(NULLIF(?, ''), task_name),
			    environment_id = COALESCE(NULLIF(?, ''), environment_id),
			    scene_name = COALESCE(NULLIF(?, ''), scene_name),
			    meta_operator_id = COALESCE(NULLIF(?, ''), meta_operator_id),
			    live_status = ?,
			    failure_stage = ?,
			    failure_reason = ?,
			    live_updated_at = ?,
			    sync_seq = ?,
			    pg_synced = 0,
			    last_seen_at = ?
			WHERE episode_id = ?
		`, newRelPath, newBucket,
			idRes.TaskDir, idRes.TaskCode, idRes.SiteCode, idRes.DirOperatorSuffix,
			idRes.OperatorCode, idRes.OperatorSource,
			newQC, qcStatusSource, hasPassMarker, hasFailMarker,
			strings.TrimSpace(req.QCRecordRaw), strings.TrimSpace(req.MetaJSONRaw),
			parsedQC.InspectorID, parsedQC.InspectorUsername, parsedQC.InspectorSupplier,
			parsedQC.CollectorID, parsedQC.CollectorUsername, parsedQC.CollectorSupplier,
			parsedQC.InspectionStartedAt, parsedQC.InspectionUpdatedAt,
			clearEndedAt, parsedQC.InspectionEndedAt,
			parsedMeta.TaskID, parsedMeta.TaskName, parsedMeta.EnvironmentID, parsedMeta.SceneName, parsedMeta.OperatorID,
			newLive, newFailStage, newFailReason, now, seq, now, epID); err != nil {
			return err
		}

		if strings.TrimSpace(req.QCRecordRaw) != "" || strings.TrimSpace(req.MetaJSONRaw) != "" || strings.TrimSpace(req.FinFilesJSON) != "" {
			if _, err := tx.Exec(`
				INSERT INTO episode_metadata (
					episode_id, fin_files_json, qc_incomplete_fields_json, qc_selected_items_json, qc_record_raw,
					task_instruction, task_variation, collection_items_json, versions_json, meta_json_raw, updated_at
				) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
				ON CONFLICT(episode_id) DO UPDATE SET
					fin_files_json = COALESCE(NULLIF(excluded.fin_files_json, ''), episode_metadata.fin_files_json),
					qc_incomplete_fields_json = COALESCE(NULLIF(excluded.qc_incomplete_fields_json, ''), episode_metadata.qc_incomplete_fields_json),
					qc_selected_items_json = COALESCE(NULLIF(excluded.qc_selected_items_json, ''), episode_metadata.qc_selected_items_json),
					qc_record_raw = COALESCE(NULLIF(excluded.qc_record_raw, ''), episode_metadata.qc_record_raw),
					task_instruction = COALESCE(NULLIF(excluded.task_instruction, ''), episode_metadata.task_instruction),
					task_variation = COALESCE(NULLIF(excluded.task_variation, ''), episode_metadata.task_variation),
					collection_items_json = COALESCE(NULLIF(excluded.collection_items_json, ''), episode_metadata.collection_items_json),
					versions_json = COALESCE(NULLIF(excluded.versions_json, ''), episode_metadata.versions_json),
					meta_json_raw = COALESCE(NULLIF(excluded.meta_json_raw, ''), episode_metadata.meta_json_raw),
					updated_at = excluded.updated_at
			`, epID, strings.TrimSpace(req.FinFilesJSON),
				parsedQC.IncompleteFieldsJSON, parsedQC.SelectedItemsJSON, req.QCRecordRaw,
				parsedMeta.TaskInstruction, parsedMeta.TaskVariation, parsedMeta.CollectionItemsJSON, parsedMeta.VersionsJSON, req.MetaJSONRaw,
				now); err != nil {
				return err
			}
		}

		if err := tx.Commit(); err != nil {
			return err
		}
		s.notifySyncDirty()
		return nil
	}

	// 尚未入库且被重置为 pending（无报错）时，不新增空记录
	if (qcStatus == "" || qcStatus == qcmeta.QCStatusPending) && reviewErr == "" {
		return tx.Commit()
	}

	if qcStatus == "" {
		qcStatus = qcmeta.QCStatusPending
	}
	liveStatus := "idle"
	failStage := ""
	failReason := ""
	if reviewErr != "" {
		liveStatus = "error"
		failStage = "review_sync"
		failReason = reviewErr
	}
	qcSource := strings.TrimSpace(req.QCStatusSource)
	if qcSource == "" {
		qcSource = "manual_review"
	}
	if err := s.insertCoarseEpisodeTx(tx, coarseEpisodeInsertParams{
		EpisodeID:        epID,
		RelativePath:     strings.TrimSpace(req.RelativePath),
		SourceBucket:     strings.TrimSpace(req.SourceBucket),
		TaskDir:          strings.TrimSpace(req.TaskDir),
		PrimaryFinFile:   strings.TrimSpace(req.PrimaryFinFile),
		FinFileSize:      req.FinFileSize,
		FinMtimeNS:       req.FinMtimeNS,
		GlobalStartNS:    req.GlobalStartNS,
		GlobalEndNS:      req.GlobalEndNS,
		GlobalDurationNS: req.GlobalDurationNS,
		QCStatus:         qcStatus,
		QCStatusSource:   qcSource,
		LiveStatus:       liveStatus,
		FailureStage:     failStage,
		FailureReason:    failReason,
		MetaJSONRaw:      req.MetaJSONRaw,
		QCRecordRaw:      req.QCRecordRaw,
		FinFilesJSON:     req.FinFilesJSON,
		Now:              now,
	}); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	s.notifySyncDirty()
	return nil
}

// UpdateEpisodeLiveUploadState 在上传队列状态跃迁时实时写入本地 SQLite 并触发增量同步
func (s *Store) UpdateEpisodeLiveUploadState(req LiveUploadStateUpdate) error {
	if s == nil || s.db == nil || strings.TrimSpace(req.EpisodeID) == "" {
		return nil
	}
	epID := strings.TrimSpace(req.EpisodeID)
	rawStatus := strings.ToLower(strings.TrimSpace(req.LiveStatus))
	now := time.Now().Format(time.RFC3339)

	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	var (
		oldUploaded                                           int
		oldQCStatus, oldFailStage, oldFailReason              string
		oldRel, oldBucket                                     string
		oldTaskDir, oldTaskCode, oldSiteCode, oldDirOpSuffix  string
		oldOp, oldOpSource, oldMetaTaskID, oldMetaOperatorID  string
	)
	err = tx.QueryRow(`
		SELECT uploaded, qc_status, failure_stage, failure_reason,
		       relative_path, source_bucket,
		       task_dir, task_code, site_code, dir_operator_suffix,
		       operator_code, operator_source, meta_task_id, meta_operator_id
		FROM episodes
		WHERE episode_id = ?
	`, epID).Scan(
		&oldUploaded, &oldQCStatus, &oldFailStage, &oldFailReason,
		&oldRel, &oldBucket,
		&oldTaskDir, &oldTaskCode, &oldSiteCode, &oldDirOpSuffix,
		&oldOp, &oldOpSource, &oldMetaTaskID, &oldMetaOperatorID,
	)
	if err != nil && err != sql.ErrNoRows {
		return err
	}
	exists := err == nil

	if !exists {
		if rawStatus == "" || rawStatus == "idle" || rawStatus == "cancelled" {
			return tx.Commit()
		}
		if err := s.insertCoarseEpisodeTx(tx, coarseEpisodeInsertParams{
			EpisodeID:        epID,
			RelativePath:     strings.TrimSpace(req.RelativePath),
			SourceBucket:     strings.TrimSpace(req.SourceBucket),
			TaskDir:          strings.TrimSpace(req.TaskDir),
			PrimaryFinFile:   strings.TrimSpace(req.PrimaryFinFile),
			FinFileSize:      req.FinFileSize,
			FinMtimeNS:       req.FinMtimeNS,
			GlobalStartNS:    req.GlobalStartNS,
			GlobalEndNS:      req.GlobalEndNS,
			GlobalDurationNS: req.GlobalDurationNS,
			QCStatus:         normalizeQCStatus(req.QCStatus),
			QCStatusSource:   "upload_state",
			LiveStatus:       "idle",
			Now:              now,
		}); err != nil {
			return err
		}
		if err := tx.QueryRow(`
			SELECT qc_status, relative_path, source_bucket,
			       task_dir, task_code, site_code, dir_operator_suffix,
			       operator_code, operator_source, meta_task_id, meta_operator_id
			FROM episodes
			WHERE episode_id = ?
		`, epID).Scan(
			&oldQCStatus, &oldRel, &oldBucket,
			&oldTaskDir, &oldTaskCode, &oldSiteCode, &oldDirOpSuffix,
			&oldOp, &oldOpSource, &oldMetaTaskID, &oldMetaOperatorID,
		); err != nil {
			return err
		}
	}

	// 已完成上传的记录单向锁定，不被滞后的非 completed 事件回退
	if oldUploaded == 1 && rawStatus != "completed" {
		return tx.Commit()
	}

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
		TaskDir: req.TaskDir,
	})
	if exists && (oldRel != newRel || oldOp != idRes.OperatorCode) {
		if _, err := tx.Exec(`
			INSERT INTO episode_status_logs (
				episode_id, old_qc_status, new_qc_status, old_operator_code, new_operator_code,
				old_relative_path, new_relative_path, changed_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
		`, epID, oldQCStatus, oldQCStatus, oldOp, idRes.OperatorCode, oldRel, newRel, now); err != nil {
			return err
		}
	}

	liveStatus := rawStatus
	progress := req.UploadProgress
	transferred := req.TransferredBytes
	totalBytes := req.UploadTotalBytes
	speedBPS := req.UploadSpeedBPS
	currentFile := strings.TrimSpace(req.CurrentUploadFile)
	failStage := oldFailStage
	failReason := oldFailReason
	uploaded := oldUploaded

	switch rawStatus {
	case "queued", "preparing", "uploading", "verifying":
		if failStage == "upload" {
			failStage = ""
			failReason = ""
		}
	case "error":
		liveStatus = "error"
		speedBPS = 0
		failStage = "upload"
		failReason = strings.TrimSpace(req.ErrorMessage)
		if failReason == "" {
			failReason = "上传失败"
		}
	case "paused":
		liveStatus = "paused"
		speedBPS = 0
	case "cancelled", "idle", "":
		liveStatus = "idle"
		progress = 0
		speedBPS = 0
		currentFile = ""
		if failStage == "upload" {
			failStage = ""
			failReason = ""
		}
	case "completed":
		liveStatus = "completed"
		uploaded = 1
		progress = 1
		speedBPS = 0
		currentFile = ""
		failStage = ""
		failReason = ""
	default:
		liveStatus = rawStatus
	}

	seq := s.nextSyncSeq()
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
		    uploaded = ?,
		    has_upload_receipt = CASE WHEN ? = 1 THEN 1 ELSE has_upload_receipt END,
		    upload_id = COALESCE(NULLIF(?, ''), upload_id),
		    upload_prefix = COALESCE(NULLIF(?, ''), upload_prefix),
		    upload_completed_at = COALESCE(NULLIF(?, ''), upload_completed_at),
		    live_status = ?,
		    upload_progress = ?,
		    transferred_bytes = CASE WHEN ? > 0 OR ? IN ('idle', 'completed') THEN ? ELSE transferred_bytes END,
		    upload_total_bytes = CASE WHEN ? > 0 THEN ? ELSE upload_total_bytes END,
		    upload_speed_bps = ?,
		    current_upload_file = ?,
		    failure_stage = ?,
		    failure_reason = ?,
		    live_updated_at = ?,
		    sync_seq = ?,
		    pg_synced = 0,
		    last_seen_at = ?
		WHERE episode_id = ?
	`, newRel, newBucket,
		idRes.TaskDir, idRes.TaskCode, idRes.SiteCode, idRes.DirOperatorSuffix,
		idRes.OperatorCode, idRes.OperatorSource,
		uploaded, uploaded,
		strings.TrimSpace(req.UploadID), strings.TrimSpace(req.UploadPrefix), strings.TrimSpace(req.UploadCompletedAt),
		liveStatus, progress,
		transferred, liveStatus, transferred,
		totalBytes, totalBytes,
		speedBPS, currentFile,
		failStage, failReason,
		now, seq, now, epID); err != nil {
		return err
	}

	if err := tx.Commit(); err != nil {
		return err
	}
	s.notifySyncDirty()
	return nil
}

// LoadUnsyncedEpisodes 按 sync_seq 升序批量读取尚未同步至云端 PG 的单条数据全量包
func (s *Store) LoadUnsyncedEpisodes(afterSeq int64, limit int) ([]EpisodeSyncBundle, error) {
	if s == nil || s.db == nil {
		return nil, nil
	}
	if limit <= 0 || limit > 500 {
		limit = 100
	}

	rows, err := s.db.Query(`
		SELECT
			e.sync_seq, e.episode_id, e.relative_path, e.source_bucket, e.task_dir, e.task_code, e.site_code, e.dir_operator_suffix,
			e.operate_time, e.operate_unix_ns, e.operate_date, e.operate_time_source,
			e.operator_code, e.operator_source, e.matched_schedule_rule, e.schedule_warning,
			e.scan_status, e.scan_error, e.primary_fin_file, e.fin_file_size, e.fin_mtime_ns,
			e.primary_topic, e.primary_duration_ns, e.primary_frame_count,
			e.global_start_ns, e.global_end_ns, e.global_duration_ns, e.total_messages, e.video_topic_count,
			e.qc_status, e.qc_status_source, e.has_pass_marker, e.has_fail_marker, e.marker_warning,
			e.has_qc_record, e.has_meta_json, e.has_meta_before_qc, e.has_metadata_yaml, e.has_upload_receipt, e.uploaded,
			e.inspector_id, e.inspector_username, e.inspector_supplier,
			e.collector_id, e.collector_username, e.collector_supplier,
			e.inspection_started_at, e.inspection_updated_at, e.inspection_ended_at,
			e.qc_start_time_unix, e.qc_end_time_unix, e.qc_start_time_ns, e.qc_end_time_ns,
			e.qc_duration_seconds, e.qc_timing_source,
			e.meta_task_id, e.task_name, e.environment_id, e.scene_name,
			e.meta_operator_id, e.source_recording_id, e.device_sn, e.robot_id, e.robot_model, e.device_kit_id,
			e.software_baseline, e.sop_version, e.task_list_version, e.city, e.state_province, e.country,
			e.upload_status, e.upload_id, e.upload_prefix, e.upload_completed_at,
			e.live_status, e.upload_progress, e.transferred_bytes, e.upload_total_bytes, e.upload_speed_bps,
			e.current_upload_file, e.failure_stage, e.failure_reason, e.live_updated_at,
			e.first_seen_at, e.last_seen_at,
			CASE WHEN m.episode_id IS NOT NULL THEN 1 ELSE 0 END,
			COALESCE(m.fin_files_json, '[]'), COALESCE(m.qc_incomplete_fields_json, ''), COALESCE(m.qc_selected_items_json, ''),
			COALESCE(m.qc_record_raw, ''), COALESCE(m.task_instruction, ''), COALESCE(m.task_variation, ''),
			COALESCE(m.collection_items_json, ''), COALESCE(m.versions_json, ''), COALESCE(m.meta_json_raw, ''),
			COALESCE(m.upload_final_file, ''), COALESCE(m.upload_final_size, 0), COALESCE(m.upload_record_sha256, ''),
			COALESCE(m.upload_receipt_raw, ''), COALESCE(m.metadata_parse_error, '')
		FROM episodes e
		LEFT JOIN episode_metadata m ON m.episode_id = e.episode_id
		WHERE e.sync_seq > ?
		ORDER BY e.sync_seq ASC
		LIMIT ?
	`, afterSeq, limit)
	if err != nil {
		return nil, err
	}

	bundles := make([]EpisodeSyncBundle, 0, limit)
	for rows.Next() {
		var b EpisodeSyncBundle
		var hasMetaInt int
		if err := rows.Scan(
			&b.SyncSeq, &b.EpisodeID, &b.RelativePath, &b.SourceBucket, &b.TaskDir, &b.TaskCode, &b.SiteCode, &b.DirOperatorSuffix,
			&b.OperateTime, &b.OperateUnixNS, &b.OperateDate, &b.OperateTimeSource,
			&b.OperatorCode, &b.OperatorSource, &b.MatchedScheduleRule, &b.ScheduleWarning,
			&b.ScanStatus, &b.ScanError, &b.PrimaryFinFile, &b.FinFileSize, &b.FinMtimeNS,
			&b.PrimaryTopic, &b.PrimaryDurationNS, &b.PrimaryFrameCount,
			&b.GlobalStartNS, &b.GlobalEndNS, &b.GlobalDurationNS, &b.TotalMessages, &b.VideoTopicCount,
			&b.QCStatus, &b.QCStatusSource, &b.HasPassMarker, &b.HasFailMarker, &b.MarkerWarning,
			&b.HasQCRecord, &b.HasMetaJSON, &b.HasMetaBeforeQC, &b.HasMetadataYAML, &b.HasUploadReceipt, &b.Uploaded,
			&b.InspectorID, &b.InspectorUsername, &b.InspectorSupplier,
			&b.CollectorID, &b.CollectorUsername, &b.CollectorSupplier,
			&b.InspectionStartedAt, &b.InspectionUpdatedAt, &b.InspectionEndedAt,
			&b.QCStartTimeUnix, &b.QCEndTimeUnix, &b.QCStartTimeNS, &b.QCEndTimeNS,
			&b.QCDurationSeconds, &b.QCTimingSource,
			&b.MetaTaskID, &b.TaskName, &b.EnvironmentID, &b.SceneName,
			&b.MetaOperatorID, &b.SourceRecordingID, &b.DeviceSN, &b.RobotID, &b.RobotModel, &b.DeviceKitID,
			&b.SoftwareBaseline, &b.SOPVersion, &b.TaskListVersion, &b.City, &b.StateProvince, &b.Country,
			&b.UploadStatus, &b.UploadID, &b.UploadPrefix, &b.UploadCompletedAt,
			&b.LiveStatus, &b.UploadProgress, &b.TransferredBytes, &b.UploadTotalBytes, &b.UploadSpeedBPS,
			&b.CurrentUploadFile, &b.FailureStage, &b.FailureReason, &b.LiveUpdatedAt,
			&b.FirstSeenAt, &b.LastSeenAt,
			&hasMetaInt,
			&b.FinFilesJSON, &b.QCIncompleteFieldsJSON, &b.QCSelectedItemsJSON,
			&b.QCRecordRaw, &b.TaskInstruction, &b.TaskVariation,
			&b.CollectionItemsJSON, &b.VersionsJSON, &b.MetaJSONRaw,
			&b.UploadFinalFile, &b.UploadFinalSize, &b.UploadRecordSHA256,
			&b.UploadReceiptRaw, &b.MetadataParseError,
		); err != nil {
			_ = rows.Close()
			return nil, err
		}
		b.HasMetadataRow = hasMetaInt == 1
		bundles = append(bundles, b)
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(bundles) == 0 {
		return bundles, nil
	}

	// 批量查询对应视频 Topic 明细（避免 N+1 查询）
	placeholders := make([]string, len(bundles))
	args := make([]any, len(bundles))
	indexByID := make(map[string]int, len(bundles))
	for i, b := range bundles {
		placeholders[i] = "?"
		args[i] = b.EpisodeID
		indexByID[b.EpisodeID] = i
	}
	tRows, err := s.db.Query(`
		SELECT episode_id, topic, channel_id, schema_name, first_frame_ns, end_frame_ns, duration_ns, frame_count, is_primary
		FROM episode_video_topics
		WHERE episode_id IN (`+strings.Join(placeholders, ",")+`)
		ORDER BY episode_id ASC, is_primary DESC, topic ASC
	`, args...)
	if err != nil {
		return nil, err
	}
	defer tRows.Close()

	for tRows.Next() {
		var epID string
		var vt VideoTopicDetail
		var cid, isPrim int
		var firstNS, endNS, durNS, frames int64
		if err := tRows.Scan(&epID, &vt.Topic, &cid, &vt.SchemaName, &firstNS, &endNS, &durNS, &frames, &isPrim); err != nil {
			return nil, err
		}
		vt.ChannelID = uint16(cid)
		vt.FirstFrameNS = uint64(firstNS)
		vt.EndFrameNS = uint64(endNS)
		vt.DurationNS = uint64(durNS)
		vt.FrameCount = uint64(frames)
		vt.IsPrimary = isPrim == 1
		if idx, ok := indexByID[epID]; ok {
			bundles[idx].VideoTopics = append(bundles[idx].VideoTopics, vt)
		}
	}
	return bundles, tRows.Err()
}

// LoadUnsyncedStatusLogs 按 id 升序读取尚未同步至云端 PG 的状态变更审计日志
func (s *Store) LoadUnsyncedStatusLogs(afterID int64, limit int) ([]StatusLogSyncRow, error) {
	if s == nil || s.db == nil {
		return nil, nil
	}
	if limit <= 0 || limit > 500 {
		limit = 200
	}
	rows, err := s.db.Query(`
		SELECT id, episode_id, old_qc_status, new_qc_status, old_operator_code, new_operator_code,
		       old_relative_path, new_relative_path, changed_at
		FROM episode_status_logs
		WHERE id > ?
		ORDER BY id ASC
		LIMIT ?
	`, afterID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]StatusLogSyncRow, 0, limit)
	for rows.Next() {
		var r StatusLogSyncRow
		if err := rows.Scan(
			&r.LocalLogID, &r.EpisodeID, &r.OldQCStatus, &r.NewQCStatus,
			&r.OldOperatorCode, &r.NewOperatorCode, &r.OldRelativePath, &r.NewRelativePath, &r.ChangedAt,
		); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// LoadUnsyncedUploadRecords 按 sync_seq 升序读取尚未同步至云端 PG 的上传审计记录
func (s *Store) LoadUnsyncedUploadRecords(afterSeq int64, limit int) ([]UploadRecordSyncRow, error) {
	if s == nil || s.db == nil {
		return nil, nil
	}
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	rows, err := s.db.Query(`
		SELECT id, source_id, episode_id, task_dir, user_id, upload_id, review_id,
		       bucket, region, endpoint, prefix, status, resumed,
		       file_count, total_bytes, duration_seconds, elapsed_ms,
		       meta_json, qc_record_json, manifest_json, receipt_json, error_message,
		       started_at, completed_at, updated_at, sync_seq
		FROM upload_records
		WHERE sync_seq > ?
		ORDER BY sync_seq ASC
		LIMIT ?
	`, afterSeq, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]UploadRecordSyncRow, 0, limit)
	for rows.Next() {
		var r UploadRecordSyncRow
		var resumedInt int
		if err := rows.Scan(
			&r.ID, &r.SourceID, &r.EpisodeID, &r.TaskDir, &r.UserID, &r.UploadID, &r.ReviewID,
			&r.Bucket, &r.Region, &r.Endpoint, &r.Prefix, &r.Status, &resumedInt,
			&r.FileCount, &r.TotalBytes, &r.DurationSeconds, &r.ElapsedMS,
			&r.MetaJSON, &r.QCRecordJSON, &r.ManifestJSON, &r.ReceiptJSON, &r.ErrorMessage,
			&r.StartedAt, &r.CompletedAt, &r.UpdatedAt, &r.SyncSeq,
		); err != nil {
			return nil, err
		}
		r.Resumed = resumedInt == 1
		out = append(out, r)
	}
	return out, rows.Err()
}

// EpisodePGSyncState 描述单条数据在本地 SQLite 中的云端 PostgreSQL 行级同步状态
type EpisodePGSyncState struct {
	PGSynced   bool
	PGSyncedAt string
}

// LoadEpisodePGSyncStates 按 episode_id 批量查询本地 episodes 表的云端 PG 同步状态
func (s *Store) LoadEpisodePGSyncStates(episodeIDs []string) map[string]EpisodePGSyncState {
	if s == nil || s.db == nil || len(episodeIDs) == 0 {
		return nil
	}
	uniq := make([]string, 0, len(episodeIDs))
	seen := make(map[string]struct{}, len(episodeIDs))
	for _, raw := range episodeIDs {
		id := strings.TrimSpace(raw)
		if id == "" {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		uniq = append(uniq, id)
	}
	if len(uniq) == 0 {
		return nil
	}

	out := make(map[string]EpisodePGSyncState, len(uniq))
	const batchSize = 400
	for start := 0; start < len(uniq); start += batchSize {
		end := start + batchSize
		if end > len(uniq) {
			end = len(uniq)
		}
		chunk := uniq[start:end]
		placeholders := make([]string, len(chunk))
		args := make([]any, len(chunk))
		for i, id := range chunk {
			placeholders[i] = "?"
			args[i] = id
		}
		query := "SELECT episode_id, pg_synced, pg_synced_at FROM episodes WHERE episode_id IN (" + strings.Join(placeholders, ",") + ")"
		rows, err := s.db.Query(query, args...)
		if err != nil {
			continue
		}
		for rows.Next() {
			var epID, syncedAt string
			var syncedInt int
			if err := rows.Scan(&epID, &syncedInt, &syncedAt); err != nil {
				continue
			}
			out[epID] = EpisodePGSyncState{
				PGSynced:   syncedInt == 1,
				PGSyncedAt: syncedAt,
			}
		}
		_ = rows.Close()
	}
	return out
}

// EpisodeSyncAck 描述单条数据成功同步至云端 PostgreSQL 后的本地回写确认项
type EpisodeSyncAck struct {
	EpisodeID string // 单条数据文件夹名（主键）
	SyncSeq   int64  // 本次同步已确认的本地变更序号
}

// MarkEpisodesPGSynced 按批次逐条回写本地 episodes 的云端已同步标记；
// 仅当确认序号 >= 当前行 sync_seq 时才置 pg_synced = 1，防止并发本地修改被旧批次误标为已同步。
func (s *Store) MarkEpisodesPGSynced(acks []EpisodeSyncAck) error {
	if s == nil || s.db == nil || len(acks) == 0 {
		return nil
	}
	now := time.Now().Format(time.RFC3339)
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	stmt, err := tx.Prepare(`
		UPDATE episodes
		SET pg_synced_seq = CASE WHEN pg_synced_seq < ? THEN ? ELSE pg_synced_seq END,
		    pg_synced = CASE
		        WHEN sync_seq <= (CASE WHEN pg_synced_seq < ? THEN ? ELSE pg_synced_seq END) THEN 1
		        ELSE 0
		    END,
		    pg_synced_at = CASE WHEN pg_synced_seq <= ? THEN ? ELSE pg_synced_at END
		WHERE episode_id = ?
	`)
	if err != nil {
		return err
	}
	defer stmt.Close()

	for _, ack := range acks {
		epID := strings.TrimSpace(ack.EpisodeID)
		if epID == "" || ack.SyncSeq <= 0 {
			continue
		}
		if _, err := stmt.Exec(ack.SyncSeq, ack.SyncSeq, ack.SyncSeq, ack.SyncSeq, ack.SyncSeq, now, epID); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// CountPendingSync 统计本地尚未同步至云端 PG 水位的待推总条数（episodes + status_logs + upload_records）
func (s *Store) CountPendingSync() (int, error) {
	if s == nil || s.db == nil {
		return 0, nil
	}
	epSeq := s.getMetaInt64(MetaKeySyncedEpisodeSeq)
	logID := s.getMetaInt64(MetaKeySyncedStatusLogID)
	recSeq := s.getMetaInt64(MetaKeySyncedUploadRecordSeq)

	var epCnt, logCnt, recCnt int
	if err := s.db.QueryRow(`SELECT COUNT(1) FROM episodes WHERE sync_seq > ?`, epSeq).Scan(&epCnt); err != nil {
		return 0, err
	}
	if err := s.db.QueryRow(`SELECT COUNT(1) FROM episode_status_logs WHERE id > ?`, logID).Scan(&logCnt); err != nil {
		return 0, err
	}
	if err := s.db.QueryRow(`SELECT COUNT(1) FROM upload_records WHERE sync_seq > ?`, recSeq).Scan(&recCnt); err != nil {
		return 0, err
	}
	return epCnt + logCnt + recCnt, nil
}

func (s *Store) getMetaInt64(key string) int64 {
	raw, err := s.GetMetaValue(key)
	if err != nil || strings.TrimSpace(raw) == "" {
		return 0
	}
	v, _ := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
	return v
}

type coarseEpisodeInsertParams struct {
	EpisodeID         string
	RelativePath      string
	SourceBucket      string
	TaskDir           string
	PrimaryFinFile    string
	FinFileSize       int64
	FinMtimeNS        int64
	GlobalStartNS     uint64
	GlobalEndNS       uint64
	GlobalDurationNS  uint64
	QCStatus          string
	QCStatusSource    string
	Uploaded          bool
	UploadID          string
	UploadPrefix      string
	UploadCompletedAt string
	LiveStatus        string
	UploadProgress    float64
	FailureStage      string
	FailureReason     string
	MetaJSONRaw       string
	QCRecordRaw       string
	FinFilesJSON      string
	Now               string
}

// insertCoarseEpisodeTx 在事务中插入一条尚未通过目录扫描入库的粗略时长记录（primary_topic = 'upload_global'）
func (s *Store) insertCoarseEpisodeTx(tx *sql.Tx, p coarseEpisodeInsertParams) error {
	taskInfo := qcmeta.ParseTaskDir(p.TaskDir)
	parsedMeta := parseUploadedMetaSummary(p.MetaJSONRaw)
	parsedQC := parseUploadedQCSummary(p.QCRecordRaw)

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

	opTime := qcmeta.ParseOperateTime(p.EpisodeID, 0, p.GlobalStartNS, parsedQC.StartTimeNS)
	bucket := strings.TrimSpace(p.SourceBucket)
	if bucket == "" {
		if p.QCStatus == qcmeta.QCStatusFail {
			bucket = "fail_data"
		} else {
			bucket = "upload"
		}
	}
	finFilesJSON := strings.TrimSpace(p.FinFilesJSON)
	if finFilesJSON == "" && p.PrimaryFinFile != "" {
		b, _ := json.Marshal([]string{p.PrimaryFinFile})
		finFilesJSON = string(b)
	} else if finFilesJSON == "" {
		finFilesJSON = "[]"
	}

	qcStatus := normalizeQCStatus(p.QCStatus)
	hasPass := boolToInt(qcStatus == qcmeta.QCStatusPass)
	hasFail := boolToInt(qcStatus == qcmeta.QCStatusFail)
	uploadedInt := boolToInt(p.Uploaded)
	uploadStatus := ""
	if p.Uploaded {
		uploadStatus = "complete"
	}
	liveStatus := strings.TrimSpace(p.LiveStatus)
	if liveStatus == "" {
		if p.Uploaded {
			liveStatus = "completed"
		} else {
			liveStatus = "idle"
		}
	}
	seq := s.nextSyncSeq()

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
			live_status, upload_progress, transferred_bytes, upload_total_bytes, upload_speed_bps,
			current_upload_file, failure_stage, failure_reason, live_updated_at, sync_seq,
			last_scan_run_id, first_seen_at, last_seen_at
		) VALUES (
			?, ?, ?, ?, ?, ?, ?,
			?, ?, ?, ?,
			?, ?, '', '',
			'ok', '', ?, ?, ?,
			'upload_global', ?, 0,
			?, ?, ?, 0, 0,
			?, ?, ?, ?, '',
			?, ?, 0, 0, ?, ?,
			?, ?, ?,
			?, ?, ?,
			?, ?, ?,
			?, ?, ?, ?,
			?, ?,
			?, ?, ?, ?,
			?, ?, ?, ?, ?, ?,
			?, ?, ?, ?, ?, ?,
			?, ?, ?, ?,
			?, ?, 0, ?, 0,
			'', ?, ?, ?, ?,
			0, ?, ?
		)
	`, p.EpisodeID, p.RelativePath, bucket, p.TaskDir, taskCode, taskInfo.SiteCode, taskInfo.OperatorSuffix,
		opTime.OperateTime, opTime.OperateUnixNS, opTime.OperateDate, opTime.TimeSource,
		operatorCode, operatorSource,
		p.PrimaryFinFile, p.FinFileSize, p.FinMtimeNS,
		int64(p.GlobalDurationNS),
		int64(p.GlobalStartNS), int64(p.GlobalEndNS), int64(p.GlobalDurationNS),
		qcStatus, p.QCStatusSource, hasPass, hasFail,
		boolToInt(strings.TrimSpace(p.QCRecordRaw) != ""), boolToInt(strings.TrimSpace(p.MetaJSONRaw) != ""), uploadedInt, uploadedInt,
		parsedQC.InspectorID, parsedQC.InspectorUsername, parsedQC.InspectorSupplier,
		parsedQC.CollectorID, parsedQC.CollectorUsername, parsedQC.CollectorSupplier,
		parsedQC.InspectionStartedAt, parsedQC.InspectionUpdatedAt, parsedQC.InspectionEndedAt,
		parsedQC.StartTimeUnix, parsedQC.EndTimeUnix, parsedQC.StartTimeNS, parsedQC.EndTimeNS,
		parsedQC.DurationSeconds, parsedQC.TimingSource,
		parsedMeta.TaskID, parsedMeta.TaskName, parsedMeta.EnvironmentID, parsedMeta.SceneName,
		parsedMeta.OperatorID, parsedMeta.SourceRecordingID, parsedMeta.DeviceSN, parsedMeta.RobotID, parsedMeta.RobotModel, parsedMeta.DeviceKitID,
		parsedMeta.SoftwareBaseline, parsedMeta.SOPVersion, parsedMeta.TaskListVersion, parsedMeta.City, parsedMeta.StateProvince, parsedMeta.Country,
		uploadStatus, p.UploadID, p.UploadPrefix, p.UploadCompletedAt,
		liveStatus, p.UploadProgress, p.FinFileSize,
		p.FailureStage, p.FailureReason, p.Now, seq,
		p.Now, p.Now,
	); err != nil {
		return err
	}

	if _, err := tx.Exec(`
		INSERT INTO episode_metadata (
			episode_id, fin_files_json, qc_incomplete_fields_json, qc_selected_items_json, qc_record_raw,
			task_instruction, task_variation, collection_items_json, versions_json, meta_json_raw,
			upload_final_file, upload_final_size, upload_record_sha256, upload_receipt_raw,
			metadata_parse_error, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '', 0, '', '', '', ?)
		ON CONFLICT(episode_id) DO UPDATE SET
			fin_files_json = COALESCE(NULLIF(excluded.fin_files_json, ''), episode_metadata.fin_files_json),
			qc_record_raw = COALESCE(NULLIF(excluded.qc_record_raw, ''), episode_metadata.qc_record_raw),
			meta_json_raw = COALESCE(NULLIF(excluded.meta_json_raw, ''), episode_metadata.meta_json_raw),
			updated_at = excluded.updated_at
	`, p.EpisodeID, finFilesJSON, parsedQC.IncompleteFieldsJSON, parsedQC.SelectedItemsJSON, p.QCRecordRaw,
		parsedMeta.TaskInstruction, parsedMeta.TaskVariation, parsedMeta.CollectionItemsJSON, parsedMeta.VersionsJSON, p.MetaJSONRaw,
		p.Now,
	); err != nil {
		return err
	}
	return nil
}

// episodeIdentitySnapshot 描述已有记录的任务目录与采集员归属快照
type episodeIdentitySnapshot struct {
	TaskDir           string // 当前任务目录名
	TaskCode          string // 当前标准任务编号
	SiteCode          string // 当前站点编号
	DirOperatorSuffix string // 当前目录名人员后缀
	OperatorCode      string // 当前归属采集人员编号
	OperatorSource    string // 当前采集人员归属来源
	MetaTaskID        string // 库内记录的 meta.json 任务 ID
	MetaOperatorID    string // 库内记录的 meta.json 操作员 ID
}

// episodeIdentityUpdate 描述上传目录刷新、手动质检或上传完成传入的最新任务目录与元数据摘要
type episodeIdentityUpdate struct {
	TaskDir        string // 最新任务目录名
	MetaTaskID     string // 最新 meta.json 任务 ID
	MetaOperatorID string // 最新 meta.json 操作员 ID
	QCTaskID       string // 最新 qc_record.json 任务 ID
}

// resolvedEpisodeIdentity 描述合并后的任务目录、编号与采集员归属结果
type resolvedEpisodeIdentity struct {
	TaskDir           string // 合并后的任务目录名
	TaskCode          string // 合并后的标准任务编号
	SiteCode          string // 合并后的站点编号
	DirOperatorSuffix string // 合并后的目录名人员后缀
	OperatorCode      string // 合并后的采集人员编号
	OperatorSource    string // 合并后的采集人员归属来源
}

// isScheduleOperatorSource 判断采集员归属是否来自排班规则（优先级高于目录名后缀与 meta.json）
func isScheduleOperatorSource(src string) bool {
	s := strings.TrimSpace(src)
	return s == "disk_schedule" || s == "db_schedule" || strings.HasPrefix(s, "schedule_")
}

// resolveUpdatedEpisodeIdentity 在保留排班人员优先的前提下，按最新任务目录名与元数据同步任务编号、站点与采集人员
func resolveUpdatedEpisodeIdentity(cur episodeIdentitySnapshot, incoming episodeIdentityUpdate) resolvedEpisodeIdentity {
	res := resolvedEpisodeIdentity{
		TaskDir:           cur.TaskDir,
		TaskCode:          cur.TaskCode,
		SiteCode:          cur.SiteCode,
		DirOperatorSuffix: cur.DirOperatorSuffix,
		OperatorCode:      cur.OperatorCode,
		OperatorSource:    cur.OperatorSource,
	}

	inMetaTaskID := strings.TrimSpace(incoming.MetaTaskID)
	inQCTaskID := strings.TrimSpace(incoming.QCTaskID)
	inMetaOpID := strings.TrimSpace(incoming.MetaOperatorID)
	rawTaskDir := strings.TrimSpace(incoming.TaskDir)

	if rawTaskDir == "" {
		if res.TaskCode == "" {
			if inMetaTaskID != "" {
				res.TaskCode = inMetaTaskID
			} else if inQCTaskID != "" {
				res.TaskCode = inQCTaskID
			}
		}
		if !isScheduleOperatorSource(cur.OperatorSource) && (res.OperatorCode == "" || res.OperatorCode == "未分配") && inMetaOpID != "" {
			res.OperatorCode = inMetaOpID
			res.OperatorSource = "meta_json"
		}
		return res
	}

	taskInfo := qcmeta.ParseTaskDir(rawTaskDir)
	taskDirChanged := rawTaskDir != cur.TaskDir
	res.TaskDir = rawTaskDir

	if taskInfo.TaskCode != "" {
		res.TaskCode = taskInfo.TaskCode
	} else if inMetaTaskID != "" {
		res.TaskCode = inMetaTaskID
	} else if inQCTaskID != "" {
		res.TaskCode = inQCTaskID
	} else if strings.TrimSpace(cur.MetaTaskID) != "" {
		res.TaskCode = strings.TrimSpace(cur.MetaTaskID)
	} else if taskDirChanged {
		res.TaskCode = ""
	}

	if taskInfo.SiteCode != "" {
		res.SiteCode = taskInfo.SiteCode
	} else if taskDirChanged {
		res.SiteCode = ""
	}

	if taskInfo.OperatorSuffix != "" {
		res.DirOperatorSuffix = taskInfo.OperatorSuffix
	} else if taskDirChanged {
		res.DirOperatorSuffix = ""
	}

	if isScheduleOperatorSource(cur.OperatorSource) {
		return res
	}

	if taskInfo.OperatorSuffix != "" {
		res.OperatorCode = taskInfo.OperatorSuffix
		res.OperatorSource = "dir_suffix"
	} else if inMetaOpID != "" {
		res.OperatorCode = inMetaOpID
		res.OperatorSource = "meta_json"
	} else if strings.TrimSpace(cur.MetaOperatorID) != "" {
		res.OperatorCode = strings.TrimSpace(cur.MetaOperatorID)
		res.OperatorSource = "meta_json"
	} else if taskDirChanged {
		res.OperatorCode = "未分配"
		res.OperatorSource = "unassigned"
	}
	return res
}

func normalizeQCStatus(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case qcmeta.QCStatusPass:
		return qcmeta.QCStatusPass
	case qcmeta.QCStatusFail:
		return qcmeta.QCStatusFail
	default:
		return qcmeta.QCStatusPending
	}
}
