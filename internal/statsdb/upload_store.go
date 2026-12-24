package statsdb

import (
	"database/sql"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// UploadSettingsRecord 描述独立数据上传全局配置记录（对应 upload_settings 表）
type UploadSettingsRecord struct {
	APIURL              string  // 云端服务根地址
	ClientVersion       string  // 客户端上报版本号
	AutoFollowVersion   bool    // 是否自动跟随云端策略版本号
	UseInternalEndpoint bool    // 是否启用阿里云北京 OSS 内网上传
	Concurrency         int     // 同时上传数据包并发数（1~6）
	NetWaitMinutes      float64 // 断网等待恢复上限（分钟）
	UpdatedAt           string  // 最近更新时间（RFC3339）
}

// UploadAccountRecord 描述云端账号凭据与汇总计数记录（对应 upload_accounts 表，及 exe device.json + cloud-state.json 顶层字段）
type UploadAccountRecord struct {
	UserID                  string // 云端用户唯一标识
	Username                string // 登录用户名
	Supplier                string // 所属供应商名称
	SupplierAbbr            string // 供应商 OSS 前缀
	IsActive                bool   // 是否为当前活跃登录账号
	DeviceCredentialEncoded string // 编码后的设备凭据载荷
	ReviewCount             int    // 累计质检提交计数（对应 exe local.reviewCount）
	StatisticsJSON          string // 最近一次云端统计 JSON（对应 exe state.statistics）
	UpdatedAt               string // 最近更新时间（RFC3339）
}

// UploadTaskRow 描述单条数据的实时上传任务状态行（对应 upload_tasks 表，及 exe cloud-state.json local.uploads[sourceId]）
type UploadTaskRow struct {
	UserID           string  // 归属云端账号 ID
	SourceID         string  // 归一化条目两级 ID（task/uuid）
	EpisodeID        string  // 数据 UUID 文件夹名
	Status           string  // 任务状态（queued/preparing/uploading/verifying/completed/paused/error/cancelled）
	UploadID         string  // 云端授权 ID
	Prefix           string  // OSS 目标前缀
	Progress         float64 // 传输进度（0..1）
	TransferredBytes int64   // 已传输字节数
	TotalBytes       int64   // 数据包总字节数
	SpeedBytesPerSec float64 // 最近滑窗速率（B/s）
	CurrentFile      string  // 当前传输的相对文件
	PartSize         int64   // 当前文件分片大小
	PartCount        int     // 当前文件分片数
	PartParallel     int     // 当前文件分片并发度
	ErrorMessage     string  // 最近错误信息
	RecoveryNote     string  // 云端元数据恢复提示
	RetryAtUnixMs    int64   // 下次自动重试时间戳（毫秒）
	RetryCount       int     // 连续自动重试次数
	ManualRetryOnly  bool    // 是否需人工修正（禁止自动重试）
	CompletedAt      string  // 完成时间（ISO8601）
	UpdatedAt        string  // 最近更新时间（RFC3339Nano）
}

// UploadReviewRow 描述单条数据的质检同步状态行（对应 upload_reviews 表，合并对应 exe pendingReviews / reviews / reviewSyncFailures）
type UploadReviewRow struct {
	UserID         string // 归属云端账号 ID
	SourceID       string // 归一化条目 ID（task/uuid）
	EpisodeID      string // 数据 UUID 文件夹名
	SyncStatus     string // 同步状态：pending | synced | failed
	ReviewID       string // 云端确认返回的 reviewId（synced 时有效）
	ReviewStatus   string // 质检结论（pass/fail/pending）
	ReviewUserID   string // 云端质检员用户 ID
	Resumable      bool   // 是否允许跨账号断点续传
	UploadStatus   string // 云端关联上传状态
	ErrorCode      string // 同步失败错误码（failed 时有效）
	ErrorMessage   string // 同步失败说明（failed 时有效）
	FailedAt       string // 同步失败时间（failed 时有效）
	SubmissionJSON string // 原始提交载荷 JSON（pending / failed 时有效）
	ReviewJSON     string // 云端确认返回的 CloudReviewRecord JSON（synced 时有效）
	Seq            int64  // 待同步入队顺序（保证 pending 按 FIFO 顺序 flush）
	UpdatedAt      string // 最近更新时间（RFC3339Nano）
}

// UploadSTSCredentialRecord 描述当前账号最近获取的 OSS 授权凭据缓存（对应 upload_sts_credentials 表）
type UploadSTSCredentialRecord struct {
	UserID          string // 归属云端账号 ID
	EpisodeID       string // 授权对应的数据条目 ID（task/uuid）
	AuthorizedAt    string // 授权时间文本
	UploadID        string // 云端 uploadId
	Prefix          string // 授权 OSS 目录前缀
	Bucket          string // 目标 OSS Bucket
	Region          string // 目标 OSS Region
	Endpoint        string // 授权生效 OSS Endpoint
	AccessKeyID     string // AccessKeyId
	AccessKeySecret string // AccessKeySecret
	SecurityToken   string // 可选 STS SecurityToken
	UpdatedAt       string // 最近更新时间（RFC3339）
}

// UploadRecordEntry 描述单次上传任务的完整上下文与全量 JSON 载荷（对应 upload_records 表）
type UploadRecordEntry struct {
	ID              int64   // 自增主键
	SourceID        string  // 归一化来源 ID（task/uuid）
	EpisodeID       string  // 数据文件夹名唯一 ID
	TaskDir         string  // 任务目录名
	UserID          string  // 执行上传的云端账号 ID
	UploadID        string  // 云端分配的 uploadId
	ReviewID        string  // 关联云端 reviewId
	Bucket          string  // 目标 Bucket
	Region          string  // 目标 Region
	Endpoint        string  // 实际上传使用的 Endpoint
	Prefix          string  // OSS 目录前缀
	Status          string  // 上传状态（authorized/uploading/completed/error）
	Resumed         bool    // 是否命中续传授权
	FileCount       int     // 上传文件个数
	TotalBytes      int64   // 本次上传总字节数
	DurationSeconds float64 // 本次采集时长（秒）
	ElapsedMS       int64   // 实际上传耗时（毫秒）
	MetaJSON        string  // 上传校验时冻结的 meta.json 原文
	QCRecordJSON    string  // 上传校验时冻结的 qc_record.json 原文
	ManifestJSON    string  // 本次上传文件与 SHA-256 清单 JSON
	ReceiptJSON     string  // 完成后写入的 .qc_upload.json 回执原文
	ErrorMessage    string  // 失败时的错误描述
	StartedAt       string  // 开始时间（RFC3339）
	CompletedAt     string  // 完成时间（ISO8601）
	UpdatedAt       string  // 最近更新时间（RFC3339）
}

// UploadMetadataBackupRecord 描述元数据防损两阶段日志与云端恢复备份（对应 upload_metadata_backups 表）
type UploadMetadataBackupRecord struct {
	ID             int64  // 自增主键
	EpisodeID      string // 数据唯一标识
	DirectoryHash  string // 数据目录绝对路径 SHA-256
	BackupKind     string // 备份类型（pending_save/before_qc/cloud_meta_recovery/cloud_quality_recovery）
	Status         string // 状态（pending/committed/rolled_back/saved）
	ReviewID       string // 关联云端 reviewId
	BeforeMetaJSON string // 修改前 meta.json 文本
	BeforeQCJSON   string // 修改前 qc_record.json 文本
	AfterMetaJSON  string // 修改后 meta.json 文本
	AfterQCJSON    string // 修改后 qc_record.json 文本
	AuditJSON      string // 恢复审计说明 JSON
	CreatedAt      string // 创建时间（RFC3339）
	UpdatedAt      string // 更新时间（RFC3339）
}

// LoadUploadSettings 从 upload_settings 表读取上传全局配置
func (s *Store) LoadUploadSettings() (UploadSettingsRecord, bool, error) {
	if s == nil || s.db == nil {
		return UploadSettingsRecord{}, false, nil
	}
	var rec UploadSettingsRecord
	var autoFollowInt, internalInt int
	err := s.db.QueryRow(`
		SELECT api_url, client_version, auto_follow_version, use_internal_endpoint, concurrency, net_wait_minutes, updated_at
		FROM upload_settings
		WHERE id = 1
	`).Scan(&rec.APIURL, &rec.ClientVersion, &autoFollowInt, &internalInt, &rec.Concurrency, &rec.NetWaitMinutes, &rec.UpdatedAt)
	if err == sql.ErrNoRows {
		return UploadSettingsRecord{}, false, nil
	}
	if err != nil {
		return UploadSettingsRecord{}, false, err
	}
	rec.AutoFollowVersion = autoFollowInt == 1
	rec.UseInternalEndpoint = internalInt == 1
	return rec, true, nil
}

// SaveUploadSettings 保存或更新 upload_settings 单行全局配置
func (s *Store) SaveUploadSettings(rec UploadSettingsRecord) error {
	if s == nil || s.db == nil {
		return nil
	}
	now := time.Now().Format(time.RFC3339)
	ver := strings.TrimSpace(rec.ClientVersion)
	if ver == "" {
		ver = "1.2.23"
	}
	_, err := s.db.Exec(`
		INSERT INTO upload_settings (id, api_url, client_version, auto_follow_version, use_internal_endpoint, concurrency, net_wait_minutes, updated_at)
		VALUES (1, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET
			api_url = excluded.api_url,
			client_version = excluded.client_version,
			auto_follow_version = excluded.auto_follow_version,
			use_internal_endpoint = excluded.use_internal_endpoint,
			concurrency = excluded.concurrency,
			net_wait_minutes = excluded.net_wait_minutes,
			updated_at = excluded.updated_at
	`, strings.TrimSpace(rec.APIURL), ver, boolToInt(rec.AutoFollowVersion), boolToInt(rec.UseInternalEndpoint), rec.Concurrency, rec.NetWaitMinutes, now)
	return err
}

// LoadActiveUploadAccount 读取当前设备的活跃登录账号（对应 exe device.json 活跃账号）
func (s *Store) LoadActiveUploadAccount() (UploadAccountRecord, bool, error) {
	if s == nil || s.db == nil {
		return UploadAccountRecord{}, false, nil
	}
	return s.scanUploadAccount(`
		SELECT user_id, username, supplier, supplier_abbr, is_active, device_credential_encoded,
		       review_count, statistics_json, updated_at
		FROM upload_accounts
		WHERE is_active = 1
		ORDER BY updated_at DESC
		LIMIT 1
	`)
}

// LoadUploadAccountByID 按用户 ID 读取已保存的账号元数据（用于切换登录恢复账号上下文）
func (s *Store) LoadUploadAccountByID(userID string) (UploadAccountRecord, bool, error) {
	if s == nil || s.db == nil || strings.TrimSpace(userID) == "" {
		return UploadAccountRecord{}, false, nil
	}
	return s.scanUploadAccount(`
		SELECT user_id, username, supplier, supplier_abbr, is_active, device_credential_encoded,
		       review_count, statistics_json, updated_at
		FROM upload_accounts
		WHERE user_id = ?
	`, strings.TrimSpace(userID))
}

func (s *Store) scanUploadAccount(query string, args ...any) (UploadAccountRecord, bool, error) {
	var rec UploadAccountRecord
	var activeInt int
	err := s.db.QueryRow(query, args...).Scan(
		&rec.UserID, &rec.Username, &rec.Supplier, &rec.SupplierAbbr, &activeInt, &rec.DeviceCredentialEncoded,
		&rec.ReviewCount, &rec.StatisticsJSON, &rec.UpdatedAt,
	)
	if err == sql.ErrNoRows {
		return UploadAccountRecord{}, false, nil
	}
	if err != nil {
		return UploadAccountRecord{}, false, err
	}
	rec.IsActive = activeInt == 1
	return rec, true, nil
}

// SaveUploadAccount 保存或更新云端账号基础信息与汇总计数；活跃账号会互斥取消其他账号的活跃标记
func (s *Store) SaveUploadAccount(rec UploadAccountRecord) error {
	if s == nil || s.db == nil || strings.TrimSpace(rec.UserID) == "" {
		return nil
	}
	now := time.Now().Format(time.RFC3339)
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if rec.IsActive {
		if _, err := tx.Exec(`UPDATE upload_accounts SET is_active = 0 WHERE user_id <> ? AND is_active = 1`, rec.UserID); err != nil {
			return err
		}
	}

	if _, err := tx.Exec(`
		INSERT INTO upload_accounts (
			user_id, username, supplier, supplier_abbr, is_active, device_credential_encoded,
			review_count, statistics_json, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(user_id) DO UPDATE SET
			username = excluded.username,
			supplier = excluded.supplier,
			supplier_abbr = excluded.supplier_abbr,
			is_active = excluded.is_active,
			device_credential_encoded = excluded.device_credential_encoded,
			review_count = excluded.review_count,
			statistics_json = excluded.statistics_json,
			updated_at = excluded.updated_at
	`, rec.UserID, rec.Username, rec.Supplier, rec.SupplierAbbr, boolToInt(rec.IsActive), rec.DeviceCredentialEncoded,
		rec.ReviewCount, rec.StatisticsJSON, now); err != nil {
		return err
	}

	return tx.Commit()
}

// DeactivateUploadAccount 安全退出时停用账号并清除设备登录凭据（保留关联 upload_tasks / upload_reviews 历史行）
func (s *Store) DeactivateUploadAccount(userID string) error {
	if s == nil || s.db == nil || strings.TrimSpace(userID) == "" {
		return nil
	}
	now := time.Now().Format(time.RFC3339)
	_, err := s.db.Exec(`
		UPDATE upload_accounts
		SET is_active = 0,
		    device_credential_encoded = '',
		    updated_at = ?
		WHERE user_id = ?
	`, now, strings.TrimSpace(userID))
	return err
}

// LoadUploadTasksByUser 按账号加载全部上传任务状态行（对应 exe 初始化/登录时读取 local.uploads）
func (s *Store) LoadUploadTasksByUser(userID string) ([]UploadTaskRow, error) {
	if s == nil || s.db == nil || strings.TrimSpace(userID) == "" {
		return nil, nil
	}
	rows, err := s.db.Query(`
		SELECT user_id, source_id, episode_id, status, upload_id, prefix,
		       progress, transferred_bytes, total_bytes, speed_bytes_per_sec,
		       current_file, part_size, part_count, part_parallel,
		       error_message, recovery_note, retry_at_unix_ms, retry_count, manual_retry_only,
		       completed_at, updated_at
		FROM upload_tasks
		WHERE user_id = ?
	`, strings.TrimSpace(userID))
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []UploadTaskRow
	for rows.Next() {
		var r UploadTaskRow
		var manualInt int
		if err := rows.Scan(
			&r.UserID, &r.SourceID, &r.EpisodeID, &r.Status, &r.UploadID, &r.Prefix,
			&r.Progress, &r.TransferredBytes, &r.TotalBytes, &r.SpeedBytesPerSec,
			&r.CurrentFile, &r.PartSize, &r.PartCount, &r.PartParallel,
			&r.ErrorMessage, &r.RecoveryNote, &r.RetryAtUnixMs, &r.RetryCount, &manualInt,
			&r.CompletedAt, &r.UpdatedAt,
		); err != nil {
			return nil, err
		}
		r.ManualRetryOnly = manualInt == 1
		out = append(out, r)
	}
	return out, rows.Err()
}

// UpsertUploadTask 单行写入或更新一条上传任务状态（对应 exe cloud.cjs:uploadState(id, patch)）
func (s *Store) UpsertUploadTask(row UploadTaskRow) error {
	if s == nil || s.db == nil || strings.TrimSpace(row.UserID) == "" || strings.TrimSpace(row.SourceID) == "" {
		return nil
	}
	updatedAt := strings.TrimSpace(row.UpdatedAt)
	if updatedAt == "" {
		updatedAt = time.Now().UTC().Format(time.RFC3339Nano)
	}
	_, err := s.db.Exec(`
		INSERT INTO upload_tasks (
			user_id, source_id, episode_id, status, upload_id, prefix,
			progress, transferred_bytes, total_bytes, speed_bytes_per_sec,
			current_file, part_size, part_count, part_parallel,
			error_message, recovery_note, retry_at_unix_ms, retry_count, manual_retry_only,
			completed_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(user_id, source_id) DO UPDATE SET
			episode_id = excluded.episode_id,
			status = excluded.status,
			upload_id = excluded.upload_id,
			prefix = excluded.prefix,
			progress = excluded.progress,
			transferred_bytes = excluded.transferred_bytes,
			total_bytes = excluded.total_bytes,
			speed_bytes_per_sec = excluded.speed_bytes_per_sec,
			current_file = excluded.current_file,
			part_size = excluded.part_size,
			part_count = excluded.part_count,
			part_parallel = excluded.part_parallel,
			error_message = excluded.error_message,
			recovery_note = excluded.recovery_note,
			retry_at_unix_ms = excluded.retry_at_unix_ms,
			retry_count = excluded.retry_count,
			manual_retry_only = excluded.manual_retry_only,
			completed_at = excluded.completed_at,
			updated_at = excluded.updated_at
	`, strings.TrimSpace(row.UserID), strings.TrimSpace(row.SourceID), row.EpisodeID, row.Status, row.UploadID, row.Prefix,
		row.Progress, row.TransferredBytes, row.TotalBytes, row.SpeedBytesPerSec,
		row.CurrentFile, row.PartSize, row.PartCount, row.PartParallel,
		row.ErrorMessage, row.RecoveryNote, row.RetryAtUnixMs, row.RetryCount, boolToInt(row.ManualRetryOnly),
		row.CompletedAt, updatedAt)
	return err
}

// DeleteUploadTask 删除单条上传任务状态行（对应 exe cloud.cjs:reopenReview 中的 delete local.uploads[id]）
func (s *Store) DeleteUploadTask(userID, sourceID string) error {
	if s == nil || s.db == nil || strings.TrimSpace(userID) == "" || strings.TrimSpace(sourceID) == "" {
		return nil
	}
	_, err := s.db.Exec(`DELETE FROM upload_tasks WHERE user_id = ? AND source_id = ?`, strings.TrimSpace(userID), strings.TrimSpace(sourceID))
	return err
}

// LoadUploadReviewsByUser 按账号加载全部质检同步状态行，按 seq 升序保持 pending FIFO 顺序
func (s *Store) LoadUploadReviewsByUser(userID string) ([]UploadReviewRow, error) {
	if s == nil || s.db == nil || strings.TrimSpace(userID) == "" {
		return nil, nil
	}
	rows, err := s.db.Query(`
		SELECT user_id, source_id, episode_id, sync_status,
		       review_id, review_status, review_user_id, resumable, upload_status,
		       error_code, error_message, failed_at,
		       submission_json, review_json, seq, updated_at
		FROM upload_reviews
		WHERE user_id = ?
		ORDER BY seq ASC, updated_at ASC
	`, strings.TrimSpace(userID))
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []UploadReviewRow
	for rows.Next() {
		var r UploadReviewRow
		var resumableInt int
		if err := rows.Scan(
			&r.UserID, &r.SourceID, &r.EpisodeID, &r.SyncStatus,
			&r.ReviewID, &r.ReviewStatus, &r.ReviewUserID, &resumableInt, &r.UploadStatus,
			&r.ErrorCode, &r.ErrorMessage, &r.FailedAt,
			&r.SubmissionJSON, &r.ReviewJSON, &r.Seq, &r.UpdatedAt,
		); err != nil {
			return nil, err
		}
		r.Resumable = resumableInt == 1
		out = append(out, r)
	}
	return out, rows.Err()
}

// UpsertUploadReview 单行写入或更新一条质检同步状态（对应 exe recordReview / flushPendingReviews / acceptAutomatically）
func (s *Store) UpsertUploadReview(row UploadReviewRow) error {
	if s == nil || s.db == nil || strings.TrimSpace(row.UserID) == "" || strings.TrimSpace(row.SourceID) == "" {
		return nil
	}
	updatedAt := strings.TrimSpace(row.UpdatedAt)
	if updatedAt == "" {
		updatedAt = time.Now().UTC().Format(time.RFC3339Nano)
	}
	_, err := s.db.Exec(`
		INSERT INTO upload_reviews (
			user_id, source_id, episode_id, sync_status,
			review_id, review_status, review_user_id, resumable, upload_status,
			error_code, error_message, failed_at,
			submission_json, review_json, seq, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(user_id, source_id) DO UPDATE SET
			episode_id = excluded.episode_id,
			sync_status = excluded.sync_status,
			review_id = excluded.review_id,
			review_status = excluded.review_status,
			review_user_id = excluded.review_user_id,
			resumable = excluded.resumable,
			upload_status = excluded.upload_status,
			error_code = excluded.error_code,
			error_message = excluded.error_message,
			failed_at = excluded.failed_at,
			submission_json = excluded.submission_json,
			review_json = excluded.review_json,
			seq = excluded.seq,
			updated_at = excluded.updated_at
	`, strings.TrimSpace(row.UserID), strings.TrimSpace(row.SourceID), row.EpisodeID, row.SyncStatus,
		row.ReviewID, row.ReviewStatus, row.ReviewUserID, boolToInt(row.Resumable), row.UploadStatus,
		row.ErrorCode, row.ErrorMessage, row.FailedAt,
		row.SubmissionJSON, row.ReviewJSON, row.Seq, updatedAt)
	return err
}

// DeleteUploadReview 删除单条质检同步状态行（对应 exe cloud.cjs:reopenReview 清理 review 状态）
func (s *Store) DeleteUploadReview(userID, sourceID string) error {
	if s == nil || s.db == nil || strings.TrimSpace(userID) == "" || strings.TrimSpace(sourceID) == "" {
		return nil
	}
	_, err := s.db.Exec(`DELETE FROM upload_reviews WHERE user_id = ? AND source_id = ?`, strings.TrimSpace(userID), strings.TrimSpace(sourceID))
	return err
}

// LoadUploadSTSCredential 读取指定云端账号缓存的最新 OSS 授权凭据
func (s *Store) LoadUploadSTSCredential(userID string) (UploadSTSCredentialRecord, bool, error) {
	if s == nil || s.db == nil || strings.TrimSpace(userID) == "" {
		return UploadSTSCredentialRecord{}, false, nil
	}
	var rec UploadSTSCredentialRecord
	err := s.db.QueryRow(`
		SELECT user_id, episode_id, authorized_at, upload_id, prefix, bucket, region, endpoint,
		       access_key_id, access_key_secret, security_token, updated_at
		FROM upload_sts_credentials
		WHERE user_id = ?
	`, strings.TrimSpace(userID)).Scan(
		&rec.UserID, &rec.EpisodeID, &rec.AuthorizedAt, &rec.UploadID, &rec.Prefix,
		&rec.Bucket, &rec.Region, &rec.Endpoint, &rec.AccessKeyID, &rec.AccessKeySecret, &rec.SecurityToken, &rec.UpdatedAt,
	)
	if err == sql.ErrNoRows {
		return UploadSTSCredentialRecord{}, false, nil
	}
	if err != nil {
		return UploadSTSCredentialRecord{}, false, err
	}
	return rec, true, nil
}

// SaveUploadSTSCredential 保存或刷新当前账号的 OSS 授权凭据记录
func (s *Store) SaveUploadSTSCredential(rec UploadSTSCredentialRecord) error {
	if s == nil || s.db == nil || strings.TrimSpace(rec.UserID) == "" || strings.TrimSpace(rec.AccessKeyID) == "" {
		return nil
	}
	now := time.Now().Format(time.RFC3339)
	_, err := s.db.Exec(`
		INSERT INTO upload_sts_credentials (
			user_id, episode_id, authorized_at, upload_id, prefix, bucket, region, endpoint,
			access_key_id, access_key_secret, security_token, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(user_id) DO UPDATE SET
			episode_id = excluded.episode_id,
			authorized_at = excluded.authorized_at,
			upload_id = excluded.upload_id,
			prefix = excluded.prefix,
			bucket = excluded.bucket,
			region = excluded.region,
			endpoint = excluded.endpoint,
			access_key_id = excluded.access_key_id,
			access_key_secret = excluded.access_key_secret,
			security_token = excluded.security_token,
			updated_at = excluded.updated_at
	`, rec.UserID, rec.EpisodeID, rec.AuthorizedAt, rec.UploadID, rec.Prefix,
		rec.Bucket, rec.Region, rec.Endpoint, rec.AccessKeyID, rec.AccessKeySecret, rec.SecurityToken, now)
	return err
}

// DeleteUploadSTSCredential 退出登录或切换账号时删除已缓存的 OSS 凭据
func (s *Store) DeleteUploadSTSCredential(userID string) error {
	if s == nil || s.db == nil {
		return nil
	}
	if strings.TrimSpace(userID) == "" {
		_, err := s.db.Exec(`DELETE FROM upload_sts_credentials`)
		return err
	}
	_, err := s.db.Exec(`DELETE FROM upload_sts_credentials WHERE user_id = ?`, strings.TrimSpace(userID))
	return err
}

// UpsertUploadRecord 按 (source_id, upload_id) 写入或更新一次上传任务及全部上传数据 JSON 载荷
func (s *Store) UpsertUploadRecord(rec UploadRecordEntry) error {
	if s == nil || s.db == nil || strings.TrimSpace(rec.EpisodeID) == "" {
		return nil
	}
	now := time.Now().Format(time.RFC3339)
	startedAt := strings.TrimSpace(rec.StartedAt)
	if startedAt == "" {
		startedAt = now
	}
	sourceID := strings.ReplaceAll(strings.TrimSpace(rec.SourceID), "\\", "/")
	if sourceID == "" {
		sourceID = rec.EpisodeID
	}
	seq := s.nextSyncSeq()
	_, err := s.db.Exec(`
		INSERT INTO upload_records (
			source_id, episode_id, task_dir, user_id, upload_id, review_id,
			bucket, region, endpoint, prefix, status, resumed,
			file_count, total_bytes, duration_seconds, elapsed_ms,
			meta_json, qc_record_json, manifest_json, receipt_json, error_message,
			started_at, completed_at, sync_seq, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(source_id, upload_id) DO UPDATE SET
			episode_id = excluded.episode_id,
			task_dir = excluded.task_dir,
			user_id = excluded.user_id,
			review_id = COALESCE(NULLIF(excluded.review_id, ''), upload_records.review_id),
			bucket = COALESCE(NULLIF(excluded.bucket, ''), upload_records.bucket),
			region = COALESCE(NULLIF(excluded.region, ''), upload_records.region),
			endpoint = COALESCE(NULLIF(excluded.endpoint, ''), upload_records.endpoint),
			prefix = COALESCE(NULLIF(excluded.prefix, ''), upload_records.prefix),
			status = excluded.status,
			resumed = excluded.resumed,
			file_count = CASE WHEN excluded.file_count > 0 THEN excluded.file_count ELSE upload_records.file_count END,
			total_bytes = CASE WHEN excluded.total_bytes > 0 THEN excluded.total_bytes ELSE upload_records.total_bytes END,
			duration_seconds = CASE WHEN excluded.duration_seconds > 0 THEN excluded.duration_seconds ELSE upload_records.duration_seconds END,
			elapsed_ms = CASE WHEN excluded.elapsed_ms > 0 THEN excluded.elapsed_ms ELSE upload_records.elapsed_ms END,
			meta_json = COALESCE(NULLIF(excluded.meta_json, ''), upload_records.meta_json),
			qc_record_json = COALESCE(NULLIF(excluded.qc_record_json, ''), upload_records.qc_record_json),
			manifest_json = COALESCE(NULLIF(excluded.manifest_json, ''), upload_records.manifest_json),
			receipt_json = COALESCE(NULLIF(excluded.receipt_json, ''), upload_records.receipt_json),
			error_message = excluded.error_message,
			completed_at = COALESCE(NULLIF(excluded.completed_at, ''), upload_records.completed_at),
			sync_seq = excluded.sync_seq,
			updated_at = excluded.updated_at
	`, sourceID, rec.EpisodeID, rec.TaskDir, rec.UserID, rec.UploadID, rec.ReviewID,
		rec.Bucket, rec.Region, rec.Endpoint, rec.Prefix, rec.Status, boolToInt(rec.Resumed),
		rec.FileCount, rec.TotalBytes, rec.DurationSeconds, rec.ElapsedMS,
		rec.MetaJSON, rec.QCRecordJSON, rec.ManifestJSON, rec.ReceiptJSON, rec.ErrorMessage,
		startedAt, rec.CompletedAt, seq, now)
	if err == nil {
		s.notifySyncDirty()
	}
	return err
}

// ListUploadRecords 按最近更新时间倒序查询上传记录与全量 JSON 载荷
func (s *Store) ListUploadRecords(limit int) ([]UploadRecordEntry, error) {
	if s == nil || s.db == nil {
		return nil, nil
	}
	if limit <= 0 || limit > 500 {
		limit = 50
	}
	rows, err := s.db.Query(`
		SELECT id, source_id, episode_id, task_dir, user_id, upload_id, review_id,
		       bucket, region, endpoint, prefix, status, resumed,
		       file_count, total_bytes, duration_seconds, elapsed_ms,
		       meta_json, qc_record_json, manifest_json, receipt_json, error_message,
		       started_at, completed_at, updated_at
		FROM upload_records
		ORDER BY updated_at DESC, id DESC
		LIMIT ?
	`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []UploadRecordEntry
	for rows.Next() {
		var r UploadRecordEntry
		var resumedInt int
		if err := rows.Scan(
			&r.ID, &r.SourceID, &r.EpisodeID, &r.TaskDir, &r.UserID, &r.UploadID, &r.ReviewID,
			&r.Bucket, &r.Region, &r.Endpoint, &r.Prefix, &r.Status, &resumedInt,
			&r.FileCount, &r.TotalBytes, &r.DurationSeconds, &r.ElapsedMS,
			&r.MetaJSON, &r.QCRecordJSON, &r.ManifestJSON, &r.ReceiptJSON, &r.ErrorMessage,
			&r.StartedAt, &r.CompletedAt, &r.UpdatedAt,
		); err != nil {
			return nil, err
		}
		r.Resumed = resumedInt == 1
		out = append(out, r)
	}
	return out, rows.Err()
}

// SaveUploadMetadataBackup 写入一条元数据防损快照或两阶段事务日志并返回自增 ID
func (s *Store) SaveUploadMetadataBackup(rec UploadMetadataBackupRecord) (int64, error) {
	if s == nil || s.db == nil {
		return 0, nil
	}
	now := time.Now().Format(time.RFC3339)
	res, err := s.db.Exec(`
		INSERT INTO upload_metadata_backups (
			episode_id, directory_hash, backup_kind, status, review_id,
			before_meta_json, before_qc_json, after_meta_json, after_qc_json, audit_json,
			created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, rec.EpisodeID, rec.DirectoryHash, rec.BackupKind, rec.Status, rec.ReviewID,
		rec.BeforeMetaJSON, rec.BeforeQCJSON, rec.AfterMetaJSON, rec.AfterQCJSON, rec.AuditJSON,
		now, now)
	if err != nil {
		return 0, err
	}
	return res.LastInsertId()
}

// FindPendingMetadataJournal 查询指定目录尚未清理的最近一条两阶段元数据保存日志
func (s *Store) FindPendingMetadataJournal(dirHash string) (UploadMetadataBackupRecord, bool, error) {
	if s == nil || s.db == nil || strings.TrimSpace(dirHash) == "" {
		return UploadMetadataBackupRecord{}, false, nil
	}
	var rec UploadMetadataBackupRecord
	err := s.db.QueryRow(`
		SELECT id, episode_id, directory_hash, backup_kind, status, review_id,
		       before_meta_json, before_qc_json, after_meta_json, after_qc_json, audit_json,
		       created_at, updated_at
		FROM upload_metadata_backups
		WHERE directory_hash = ? AND backup_kind = 'pending_save' AND status IN ('pending', 'committed')
		ORDER BY id DESC
		LIMIT 1
	`, strings.TrimSpace(dirHash)).Scan(
		&rec.ID, &rec.EpisodeID, &rec.DirectoryHash, &rec.BackupKind, &rec.Status, &rec.ReviewID,
		&rec.BeforeMetaJSON, &rec.BeforeQCJSON, &rec.AfterMetaJSON, &rec.AfterQCJSON, &rec.AuditJSON,
		&rec.CreatedAt, &rec.UpdatedAt,
	)
	if err == sql.ErrNoRows {
		return UploadMetadataBackupRecord{}, false, nil
	}
	if err != nil {
		return UploadMetadataBackupRecord{}, false, err
	}
	return rec, true, nil
}

// UpdateMetadataBackupStatus 更新两阶段元数据日志或恢复记录的状态
func (s *Store) UpdateMetadataBackupStatus(id int64, status string) error {
	if s == nil || s.db == nil || id <= 0 {
		return nil
	}
	now := time.Now().Format(time.RFC3339)
	_, err := s.db.Exec(`
		UPDATE upload_metadata_backups
		SET status = ?, updated_at = ?
		WHERE id = ?
	`, status, now, id)
	return err
}

// HasOriginalMetaBackup 检查指定目录是否已在库中保留了首次质检前原始 meta.json 快照
func (s *Store) HasOriginalMetaBackup(dirHash string) (bool, error) {
	if s == nil || s.db == nil || strings.TrimSpace(dirHash) == "" {
		return false, nil
	}
	var count int
	err := s.db.QueryRow(`
		SELECT COUNT(1)
		FROM upload_metadata_backups
		WHERE directory_hash = ? AND backup_kind = 'before_qc'
	`, strings.TrimSpace(dirHash)).Scan(&count)
	return count > 0, err
}

func nonEmptyJSON(raw, fallback string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return fallback
	}
	return trimmed
}

// LoadUploadDirectories 按添加顺序读取持久化的多目录上传根目录列表
func (s *Store) LoadUploadDirectories() ([]string, error) {
	if s == nil || s.db == nil {
		return nil, nil
	}
	rows, err := s.db.Query(`
		SELECT root_path
		FROM upload_directories
		ORDER BY id ASC
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var roots []string
	for rows.Next() {
		var rootPath string
		if scanErr := rows.Scan(&rootPath); scanErr != nil {
			return nil, scanErr
		}
		if trimmed := strings.TrimSpace(rootPath); trimmed != "" {
			roots = append(roots, trimmed)
		}
	}
	return roots, rows.Err()
}

// SaveUploadDirectories 原子覆盖保存已挂载的多目录上传根目录列表（保留顺序）
func (s *Store) SaveUploadDirectories(roots []string) error {
	if s == nil || s.db == nil {
		return nil
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = tx.Rollback()
		}
	}()

	if _, err = tx.Exec(`DELETE FROM upload_directories`); err != nil {
		return err
	}
	now := time.Now().Format(time.RFC3339)
	seen := make(map[string]bool, len(roots))
	for _, r := range roots {
		trimmed := strings.TrimSpace(r)
		if trimmed == "" || seen[trimmed] {
			continue
		}
		seen[trimmed] = true
		if _, err = tx.Exec(`
			INSERT INTO upload_directories (root_path, added_at)
			VALUES (?, ?)
		`, trimmed, now); err != nil {
			return err
		}
	}
	err = tx.Commit()
	return err
}

// UploadTimingLookupRequest 描述查询上传目录 MCAP 采集时长缓存的具名请求
type UploadTimingLookupRequest struct {
	EpisodeID   string // 单条数据唯一标识（uuid 文件夹名）
	FileName    string // 主 FIN.mcap 文件名
	FileSize    int64  // 主 FIN.mcap 字节数
	FileMtimeNS int64  // 主 FIN.mcap 修改时间（Unix 纳秒）
}

// UploadTimingCacheEntry 描述从现有 episodes 表复用的 MCAP 采集起止时间缓存项
type UploadTimingCacheEntry struct {
	EpisodeID       string  // 单条数据唯一标识（uuid 文件夹名）
	FileName        string  // 主 FIN.mcap 文件名
	FileSize        int64   // 主 FIN.mcap 字节数
	FileMtimeNS     int64   // 主 FIN.mcap 修改时间（Unix 纳秒）
	StartTimeNs     string  // 起始时间戳（纳秒字符串）
	EndTimeNs       string  // 结束时间戳（纳秒字符串）
	StartTimeUnix   string  // 起始时间（秒.9位小数）
	EndTimeUnix     string  // 结束时间（秒.9位小数）
	DurationSeconds float64 // 采集时长（秒）
	TimingSource    string  // 时间提取来源（episodes_cache）
}

func formatTimingUnixNS(ns uint64) string {
	sec := ns / 1_000_000_000
	rem := ns % 1_000_000_000
	return fmt.Sprintf("%d.%09d", sec, rem)
}

// UploadTimingCacheIndex 保存批量预加载的上传页 MCAP 时长缓存，供目录扫描阶段无锁 O(1) 查询
type UploadTimingCacheIndex struct {
	entries map[string]uploadTimingRecord
}

type uploadTimingRecord struct {
	fileName    string
	fileSize    int64
	fileMtimeNS int64
	startNS     uint64
	endNS       uint64
}

// Lookup 按 episode_id 与主 FIN 文件特征查询内存缓存（并发只读安全）
func (idx *UploadTimingCacheIndex) Lookup(req UploadTimingLookupRequest) (UploadTimingCacheEntry, bool) {
	if idx == nil {
		return UploadTimingCacheEntry{}, false
	}
	epID := strings.TrimSpace(req.EpisodeID)
	fileName := strings.TrimSpace(req.FileName)
	if epID == "" || fileName == "" || req.FileSize <= 0 {
		return UploadTimingCacheEntry{}, false
	}
	rec, ok := idx.entries[epID]
	if !ok || rec.fileName != fileName || rec.fileSize != req.FileSize || rec.fileMtimeNS != req.FileMtimeNS {
		return UploadTimingCacheEntry{}, false
	}
	return UploadTimingCacheEntry{
		EpisodeID:       epID,
		FileName:        fileName,
		FileSize:        req.FileSize,
		FileMtimeNS:     req.FileMtimeNS,
		StartTimeNs:     strconv.FormatUint(rec.startNS, 10),
		EndTimeNs:       strconv.FormatUint(rec.endNS, 10),
		StartTimeUnix:   formatTimingUnixNS(rec.startNS),
		EndTimeUnix:     formatTimingUnixNS(rec.endNS),
		DurationSeconds: float64(rec.endNS-rec.startNS) / 1e9,
		TimingSource:    "episodes_cache",
	}, true
}

// LoadUploadTimingCacheIndex 一次性批量加载 episodes 表中全部有效采集起止时间，消除上传目录扫描中的 N+1 SQLite 查询
func (s *Store) LoadUploadTimingCacheIndex() (*UploadTimingCacheIndex, error) {
	idx := &UploadTimingCacheIndex{
		entries: make(map[string]uploadTimingRecord),
	}
	if s == nil || s.db == nil {
		return idx, nil
	}
	rows, err := s.db.Query(`
		SELECT episode_id, primary_fin_file, fin_file_size, fin_mtime_ns, global_start_ns, global_end_ns
		FROM episodes
		WHERE primary_fin_file != '' AND fin_file_size > 0 AND global_start_ns > 0 AND global_end_ns >= global_start_ns
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var epID, fileName string
		var fileSize, fileMtime, gStart, gEnd int64
		if err := rows.Scan(&epID, &fileName, &fileSize, &fileMtime, &gStart, &gEnd); err != nil {
			return nil, err
		}
		idx.entries[epID] = uploadTimingRecord{
			fileName:    fileName,
			fileSize:    fileSize,
			fileMtimeNS: fileMtime,
			startNS:     uint64(gStart),
			endNS:       uint64(gEnd),
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return idx, nil
}

// LoadUploadTimingCache 按 episode_id 与主 FIN 文件特征只读复用现有 episodes 表的全局起止时间（不新增表结构）
func (s *Store) LoadUploadTimingCache(req UploadTimingLookupRequest) (UploadTimingCacheEntry, bool) {
	if s == nil || s.db == nil || strings.TrimSpace(req.EpisodeID) == "" || strings.TrimSpace(req.FileName) == "" || req.FileSize <= 0 {
		return UploadTimingCacheEntry{}, false
	}
	epID := strings.TrimSpace(req.EpisodeID)
	fileName := strings.TrimSpace(req.FileName)

	var storedFile string
	var storedSize, storedMtime, gStart, gEnd int64
	epErr := s.db.QueryRow(`
		SELECT primary_fin_file, fin_file_size, fin_mtime_ns, global_start_ns, global_end_ns
		FROM episodes
		WHERE episode_id = ?
	`, epID).Scan(&storedFile, &storedSize, &storedMtime, &gStart, &gEnd)
	if epErr == nil &&
		storedFile == fileName &&
		storedSize == req.FileSize &&
		storedMtime == req.FileMtimeNS &&
		gStart > 0 &&
		gEnd >= gStart {
		uStart := uint64(gStart)
		uEnd := uint64(gEnd)
		return UploadTimingCacheEntry{
			EpisodeID:       epID,
			FileName:        fileName,
			FileSize:        req.FileSize,
			FileMtimeNS:     req.FileMtimeNS,
			StartTimeNs:     strconv.FormatUint(uStart, 10),
			EndTimeNs:       strconv.FormatUint(uEnd, 10),
			StartTimeUnix:   formatTimingUnixNS(uStart),
			EndTimeUnix:     formatTimingUnixNS(uEnd),
			DurationSeconds: float64(uEnd-uStart) / 1e9,
			TimingSource:    "episodes_cache",
		}, true
	}

	return UploadTimingCacheEntry{}, false
}
