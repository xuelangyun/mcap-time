package statsdb

import (
	"database/sql"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	_ "modernc.org/sqlite"

	"mcap-time/internal/mcap"
	"mcap-time/internal/qcmeta"
	"mcap-time/internal/schedule"
)

// CurrentSchemaVersion 标识当前 SQLite 数据库架构版本号（v3 将上传任务状态与质检同步状态拆分为行级表，对齐 MCAP-Inspector exe 单条更新语义）
const CurrentSchemaVersion = "3"

const schemaDDL = `
-- 数据库元信息表：记录当前 Schema 版本号与最近升级时间
CREATE TABLE IF NOT EXISTS schema_meta (
  key TEXT PRIMARY KEY,                       -- 元信息键（如 schema_version）
  value TEXT NOT NULL DEFAULT '',             -- 元信息值
  updated_at TEXT NOT NULL                    -- 最近更新时间（RFC3339）
);

-- 排班规则表：存储界面维护或导入的人员工作时间段（当磁盘根目录不存在 人员.txt 时生效）
CREATE TABLE IF NOT EXISTS schedule_rules (
  id INTEGER PRIMARY KEY AUTOINCREMENT,       -- 自增主键
  work_date TEXT NOT NULL DEFAULT '',         -- 适用日期（YYYY-MM-DD；为空表示默认排班）
  operator_code TEXT NOT NULL,                -- 采集人员编号（如 op01）
  start_minute INTEGER NOT NULL,              -- 开始分钟数（0..1439）
  end_minute INTEGER NOT NULL,                -- 结束分钟数（1..1440；小于开始时间表示跨午夜）
  start_text TEXT NOT NULL,                   -- 开始时间文本（如 08:00）
  end_text TEXT NOT NULL,                     -- 结束时间文本（如 12:00）
  source TEXT NOT NULL DEFAULT 'manual',      -- 规则来源（manual/import_text/import_file）
  note TEXT NOT NULL DEFAULT '',              -- 排班备注
  updated_at TEXT NOT NULL                    -- 最近更新时间（RFC3339）
);

CREATE INDEX IF NOT EXISTS idx_schedule_rules_date_op ON schedule_rules(work_date, operator_code);

-- 扫描批次记录表：记录每次扫描入库的相对路径、排班来源、统计条数与耗时
CREATE TABLE IF NOT EXISTS scan_runs (
  id INTEGER PRIMARY KEY AUTOINCREMENT,       -- 扫描批次自增主键
  scan_relative_path TEXT NOT NULL,           -- 扫描目录相对路径（不含盘符，正斜杠）
  schedule_source TEXT NOT NULL DEFAULT '',   -- 本次使用的排班来源说明
  total_scanned INTEGER NOT NULL DEFAULT 0,   -- 本次扫描条目总数
  inserted_count INTEGER NOT NULL DEFAULT 0,  -- 本次新增条数
  updated_count INTEGER NOT NULL DEFAULT 0,   -- 本次更新条数
  cache_hit_count INTEGER NOT NULL DEFAULT 0, -- 本次命中 MCAP 缓存条数
  error_count INTEGER NOT NULL DEFAULT 0,     -- 本次扫描异常条数
  elapsed_ms INTEGER NOT NULL DEFAULT 0,      -- 扫描总耗时（毫秒）
  created_at TEXT NOT NULL                    -- 扫描完成时间（RFC3339）
);

-- 单条采集数据主表：保留高频统计、筛选与摘要列，以文件夹名 episode_id 作为全局唯一主键
CREATE TABLE IF NOT EXISTS episodes (
  episode_id TEXT PRIMARY KEY,                -- 数据唯一标识（单条数据文件夹名，如 20261216_090552_324_uuid）
  relative_path TEXT NOT NULL DEFAULT '',     -- 不含盘符的正斜杠相对路径
  source_bucket TEXT NOT NULL DEFAULT '',     -- 数据来源桶（data_original/fail_data/upload/custom）
  task_dir TEXT NOT NULL DEFAULT '',          -- 任务目录名（如 PRT-584_site_006_op11）
  task_code TEXT NOT NULL DEFAULT '',         -- 提取的标准任务编号（如 PRT-584）
  site_code TEXT NOT NULL DEFAULT '',         -- 提取的站点编号（如 site_006）
  dir_operator_suffix TEXT NOT NULL DEFAULT '', -- 任务目录名末尾人员后缀（如 op11）
  operate_time TEXT NOT NULL DEFAULT '',      -- 本地操作时间（YYYY-MM-DD HH:MM:SS.mmm）
  operate_unix_ns INTEGER NOT NULL DEFAULT 0, -- 操作时间 Unix 纳秒时间戳
  operate_date TEXT NOT NULL DEFAULT '',      -- 操作日期（YYYY-MM-DD）
  operate_time_source TEXT NOT NULL DEFAULT '', -- 操作时间来源（folder_name/mcap_first_frame/mcap_global_start/qc_record/unknown）
  operator_code TEXT NOT NULL DEFAULT '',     -- 最终归属采集人员编号（如 op11/未分配）
  operator_source TEXT NOT NULL DEFAULT '',   -- 人员归属来源（disk_schedule/db_schedule/dir_suffix/meta_json/unassigned）
  matched_schedule_rule TEXT NOT NULL DEFAULT '', -- 命中的排班规则描述快照
  schedule_warning TEXT NOT NULL DEFAULT '',  -- 排班时间范围未覆盖告警提示
  scan_status TEXT NOT NULL DEFAULT '',       -- MCAP 扫描状态（ok/missing_fin/multi_fin/invalid_mcap/no_video_topic）
  scan_error TEXT NOT NULL DEFAULT '',        -- MCAP 扫描异常说明
  primary_fin_file TEXT NOT NULL DEFAULT '',  -- 主 FIN.mcap 文件名（用于缓存校验）
  fin_file_size INTEGER NOT NULL DEFAULT 0,   -- 主 FIN.mcap 文件字节数
  fin_mtime_ns INTEGER NOT NULL DEFAULT 0,    -- 主 FIN.mcap 修改时间（Unix 纳秒）
  primary_topic TEXT NOT NULL DEFAULT '',     -- 主视频 Topic 名称（仅上传直入库时为 upload_global）
  primary_duration_ns INTEGER NOT NULL DEFAULT 0, -- 主统计时长（纳秒，人员统计唯一汇总口径）
  primary_frame_count INTEGER NOT NULL DEFAULT 0, -- 主视频 Topic 总帧数
  global_start_ns INTEGER NOT NULL DEFAULT 0, -- MCAP 全局消息最小时间戳（纳秒）
  global_end_ns INTEGER NOT NULL DEFAULT 0,   -- MCAP 全局消息最大时间戳（纳秒）
  global_duration_ns INTEGER NOT NULL DEFAULT 0, -- MCAP 全局采集时长（纳秒）
  total_messages INTEGER NOT NULL DEFAULT 0,  -- MCAP 总消息数
  video_topic_count INTEGER NOT NULL DEFAULT 0, -- 识别到的视频 Topic 总数
  qc_status TEXT NOT NULL DEFAULT 'pending',  -- 质检状态（pass=合格/fail=不合格/pending=待质检）
  qc_status_source TEXT NOT NULL DEFAULT '',  -- 质检状态判定来源（fail_dir+.qc_fail/.qc_fail/.qc_pass/qc_record/upload_complete/default_pending）
  has_pass_marker INTEGER NOT NULL DEFAULT 0, -- 是否存在 .qc_pass（0/1）
  has_fail_marker INTEGER NOT NULL DEFAULT 0, -- 是否存在 .qc_fail（0/1）
  marker_warning TEXT NOT NULL DEFAULT '',    -- 标记文件异常告警（如非 0 字节）
  has_qc_record INTEGER NOT NULL DEFAULT 0,   -- 是否存在 qc_record.json（0/1）
  has_meta_json INTEGER NOT NULL DEFAULT 0,   -- 是否存在 meta.json（0/1）
  has_meta_before_qc INTEGER NOT NULL DEFAULT 0, -- 是否存在 meta.before-qc.json（0/1）
  has_metadata_yaml INTEGER NOT NULL DEFAULT 0, -- 是否存在 metadata.yaml（0/1）
  has_upload_receipt INTEGER NOT NULL DEFAULT 0, -- 是否存在 .qc_upload.json（0/1）
  uploaded INTEGER NOT NULL DEFAULT 0,        -- 是否已上传完成（0/1）
  inspector_id TEXT NOT NULL DEFAULT '',      -- 质检员账号 ID
  inspector_username TEXT NOT NULL DEFAULT '', -- 质检员账号名称
  inspector_supplier TEXT NOT NULL DEFAULT '', -- 质检员所属供应商
  collector_id TEXT NOT NULL DEFAULT '',      -- 元数据中记录的采集员账号 ID
  collector_username TEXT NOT NULL DEFAULT '', -- 元数据中记录的采集员账号名称
  collector_supplier TEXT NOT NULL DEFAULT '', -- 元数据中记录的采集员供应商
  inspection_started_at TEXT NOT NULL DEFAULT '', -- 质检开始时间（ISO8601）
  inspection_updated_at TEXT NOT NULL DEFAULT '', -- 质检更新时间（ISO8601）
  inspection_ended_at TEXT NOT NULL DEFAULT '', -- 质检完成时间（ISO8601）
  qc_start_time_unix TEXT NOT NULL DEFAULT '', -- qc_record 记录的采集起始 Unix 秒
  qc_end_time_unix TEXT NOT NULL DEFAULT '',  -- qc_record 记录的采集结束 Unix 秒
  qc_start_time_ns TEXT NOT NULL DEFAULT '',  -- qc_record 记录的采集起始纳秒
  qc_end_time_ns TEXT NOT NULL DEFAULT '',    -- qc_record 记录的采集结束纳秒
  qc_duration_seconds REAL NOT NULL DEFAULT 0, -- qc_record 记录的采集时长（秒）
  qc_timing_source TEXT NOT NULL DEFAULT '',  -- qc_record 时间来源（statistics/data-records 等）
  meta_task_id TEXT NOT NULL DEFAULT '',      -- meta.json 中的任务 ID
  task_name TEXT NOT NULL DEFAULT '',         -- 任务名称
  environment_id TEXT NOT NULL DEFAULT '',    -- 环境/工位编号
  scene_name TEXT NOT NULL DEFAULT '',        -- 场景名称
  meta_operator_id TEXT NOT NULL DEFAULT '',  -- meta.json 中的操作员 ID
  source_recording_id TEXT NOT NULL DEFAULT '', -- 源录制 ID
  device_sn TEXT NOT NULL DEFAULT '',         -- 采集设备序列号
  robot_id TEXT NOT NULL DEFAULT '',          -- 机器人 ID
  robot_model TEXT NOT NULL DEFAULT '',       -- 机器人型号
  device_kit_id TEXT NOT NULL DEFAULT '',     -- 设备套件 ID
  software_baseline TEXT NOT NULL DEFAULT '', -- 软件基线版本
  sop_version TEXT NOT NULL DEFAULT '',       -- SOP 版本
  task_list_version TEXT NOT NULL DEFAULT '', -- 任务清单版本
  city TEXT NOT NULL DEFAULT '',              -- 采集城市
  state_province TEXT NOT NULL DEFAULT '',    -- 采集省份
  country TEXT NOT NULL DEFAULT '',           -- 采集国家
  upload_status TEXT NOT NULL DEFAULT '',     -- 上传状态（complete 等）
  upload_id TEXT NOT NULL DEFAULT '',         -- 云端上传任务 ID
  upload_prefix TEXT NOT NULL DEFAULT '',     -- OSS 对象存储路径前缀
  upload_completed_at TEXT NOT NULL DEFAULT '', -- 上传完成时间（ISO8601）
  live_status TEXT NOT NULL DEFAULT 'idle',   -- 实时上传与处理状态（idle/queued/preparing/uploading/verifying/paused/error/completed）
  upload_progress REAL NOT NULL DEFAULT 0,    -- 当前上传进度（0..1）
  transferred_bytes INTEGER NOT NULL DEFAULT 0, -- 当前已传输字节数
  upload_total_bytes INTEGER NOT NULL DEFAULT 0, -- 待上传数据包总字节数
  upload_speed_bps REAL NOT NULL DEFAULT 0,   -- 最近记录的上传速率（B/s）
  current_upload_file TEXT NOT NULL DEFAULT '', -- 当前正在传输的相对文件名
  failure_stage TEXT NOT NULL DEFAULT '',     -- 失败所属阶段（scan/validate/review_sync/upload；正常为空）
  failure_reason TEXT NOT NULL DEFAULT '',    -- 统一失败原因（本地记录，原地修复重扫或重传成功后自动清空）
  live_updated_at TEXT NOT NULL DEFAULT '',   -- 实时状态最近更新时间（RFC3339）
  sync_seq INTEGER NOT NULL DEFAULT 1,        -- 本地变更递增序号（用于云端 PostgreSQL 增量同步水位）
  pg_synced INTEGER NOT NULL DEFAULT 0,       -- 是否已同步至云端 PostgreSQL（0=待同步/1=已同步；本地再次变更时自动重置为 0）
  pg_synced_seq INTEGER NOT NULL DEFAULT 0,   -- 已同步至云端 PostgreSQL 的本地变更序号（配合 sync_seq 防止并发回写误标）
  pg_synced_at TEXT NOT NULL DEFAULT '',      -- 最近一次成功同步至云端 PostgreSQL 的时间（RFC3339）
  last_scan_run_id INTEGER NOT NULL DEFAULT 0, -- 最近一次写入/更新的扫描批次 ID（上传入库为 0）
  first_seen_at TEXT NOT NULL,                -- 首次入库时间（RFC3339）
  last_seen_at TEXT NOT NULL                  -- 最近一次更新时间（RFC3339）
);

CREATE INDEX IF NOT EXISTS idx_episodes_operator ON episodes(operator_code);
CREATE INDEX IF NOT EXISTS idx_episodes_operate_date ON episodes(operate_date);
CREATE INDEX IF NOT EXISTS idx_episodes_qc_status ON episodes(qc_status);
CREATE INDEX IF NOT EXISTS idx_episodes_task_dir ON episodes(task_dir);
CREATE INDEX IF NOT EXISTS idx_episodes_task_code ON episodes(task_code);
CREATE INDEX IF NOT EXISTS idx_episodes_uploaded ON episodes(uploaded);
CREATE INDEX IF NOT EXISTS idx_episodes_date_op ON episodes(operate_date, operator_code);
CREATE INDEX IF NOT EXISTS idx_episodes_qc_uploaded ON episodes(qc_status, uploaded);

-- 单条数据元数据原文附属表：剥离大 JSON 与长说明文本，保持主表紧凑高效
CREATE TABLE IF NOT EXISTS episode_metadata (
  episode_id TEXT PRIMARY KEY REFERENCES episodes(episode_id) ON DELETE CASCADE, -- 关联主表唯一标识
  fin_files_json TEXT NOT NULL DEFAULT '[]',           -- 目录内 FIN.mcap 文件名列表（JSON 数组）
  qc_incomplete_fields_json TEXT NOT NULL DEFAULT '',  -- qc_record 未填完整字段列表（JSON）
  qc_selected_items_json TEXT NOT NULL DEFAULT '',     -- qc_record 选定物品列表（JSON）
  qc_record_raw TEXT NOT NULL DEFAULT '',              -- qc_record.json 原始文本
  task_instruction TEXT NOT NULL DEFAULT '',           -- 任务操作指引说明
  task_variation TEXT NOT NULL DEFAULT '',             -- 任务变体描述
  collection_items_json TEXT NOT NULL DEFAULT '',      -- meta.json 采集物品列表（JSON）
  versions_json TEXT NOT NULL DEFAULT '',              -- meta.json 采集工具版本信息（JSON）
  meta_json_raw TEXT NOT NULL DEFAULT '',              -- meta.json 原始文本
  upload_final_file TEXT NOT NULL DEFAULT '',          -- 上传回执校验的主 FIN 文件名
  upload_final_size INTEGER NOT NULL DEFAULT 0,        -- 上传回执校验的文件字节数
  upload_record_sha256 TEXT NOT NULL DEFAULT '',       -- 上传回执校验的 qc_record.json SHA256
  upload_receipt_raw TEXT NOT NULL DEFAULT '',         -- .qc_upload.json 原始文本
  metadata_parse_error TEXT NOT NULL DEFAULT '',       -- 质检或元数据 JSON 解析异常信息
  updated_at TEXT NOT NULL                             -- 最近更新时间（RFC3339）
);

-- 单条数据视频 Topic 明细表：记录每条数据内部所有视频通道的精确时长与帧数
CREATE TABLE IF NOT EXISTS episode_video_topics (
  episode_id TEXT NOT NULL REFERENCES episodes(episode_id) ON DELETE CASCADE, -- 所属数据唯一标识
  topic TEXT NOT NULL,                        -- 视频 Topic 名称
  channel_id INTEGER NOT NULL DEFAULT 0,      -- MCAP 通道 ID
  schema_name TEXT NOT NULL DEFAULT '',       -- 消息 Schema 名称
  first_frame_ns INTEGER NOT NULL DEFAULT 0,  -- 首帧纳秒时间戳
  end_frame_ns INTEGER NOT NULL DEFAULT 0,    -- 尾帧纳秒时间戳
  duration_ns INTEGER NOT NULL DEFAULT 0,     -- Topic 精确时长（纳秒）
  frame_count INTEGER NOT NULL DEFAULT 0,     -- Topic 总帧数
  is_primary INTEGER NOT NULL DEFAULT 0,      -- 是否为统计口径采用的主视频 Topic（0/1）
  PRIMARY KEY (episode_id, topic)
);

-- 状态变更静默审计表：仅当质检状态、采集人员或相对路径实际变更时追加记录
CREATE TABLE IF NOT EXISTS episode_status_logs (
  id INTEGER PRIMARY KEY AUTOINCREMENT,       -- 变更记录自增主键
  episode_id TEXT NOT NULL,                   -- 所属数据唯一标识
  old_qc_status TEXT NOT NULL DEFAULT '',     -- 变更前质检状态
  new_qc_status TEXT NOT NULL DEFAULT '',     -- 变更后质检状态
  old_operator_code TEXT NOT NULL DEFAULT '', -- 变更前采集人员编号
  new_operator_code TEXT NOT NULL DEFAULT '', -- 变更后采集人员编号
  old_relative_path TEXT NOT NULL DEFAULT '', -- 变更前相对路径（不含盘符）
  new_relative_path TEXT NOT NULL DEFAULT '', -- 变更后相对路径（不含盘符）
  changed_at TEXT NOT NULL                    -- 变更发生时间（RFC3339）
);

CREATE INDEX IF NOT EXISTS idx_episode_status_logs_ep ON episode_status_logs(episode_id);

-- 独立数据上传配置表：存储上传模块全局设置（单行表，对应 exe upload-settings.json / cloud-settings.json）
CREATE TABLE IF NOT EXISTS upload_settings (
  id INTEGER PRIMARY KEY CHECK (id = 1),      -- 固定主键 1（确保全局仅一行配置）
  api_url TEXT NOT NULL,                      -- 云端调度服务地址（如 http://8.141.26.175）
  client_version TEXT NOT NULL DEFAULT '1.2.24', -- 上报云端的兼容客户端版本号（仅作初始兜底，默认随云端策略自动更新）
  auto_follow_version INTEGER NOT NULL DEFAULT 1, -- 是否自动跟随云端策略版本号（0/1，默认开启不固定）
  use_internal_endpoint INTEGER NOT NULL DEFAULT 0, -- 是否启用阿里云北京 OSS 内网（0/1）
  concurrency INTEGER NOT NULL DEFAULT 4,     -- 同时上传的数据包并发数（1~6）
  net_wait_minutes REAL NOT NULL DEFAULT 30,  -- 断网自动等待恢复上限（分钟）
  updated_at TEXT NOT NULL                    -- 最近保存时间（RFC3339）
);

-- 上传账号会话表：按账号存储登录凭据与汇总计数（对应 exe device.json + cloud-state.json 顶层账号字段）
CREATE TABLE IF NOT EXISTS upload_accounts (
  user_id TEXT PRIMARY KEY,                   -- 云端用户唯一标识（对应 exe local.ownerId / device.user.id）
  username TEXT NOT NULL DEFAULT '',          -- 登录用户名
  supplier TEXT NOT NULL DEFAULT '',          -- 所属供应商名称
  supplier_abbr TEXT NOT NULL DEFAULT '',     -- 供应商 OSS 目录前缀（abbr）
  is_active INTEGER NOT NULL DEFAULT 0,       -- 是否为当前设备活跃登录账号（0/1；对应 exe device.json 活跃态）
  device_credential_encoded TEXT NOT NULL DEFAULT '', -- 编码后的设备 Token 与用户信息载荷（对应 exe device.json）
  review_count INTEGER NOT NULL DEFAULT 0,    -- 累计提交质检计数（对应 exe local.reviewCount）
  statistics_json TEXT NOT NULL DEFAULT '',   -- 最近一次云端统计摘要 JSON（对应 exe state.statistics）
  updated_at TEXT NOT NULL                    -- 最近更新时间（RFC3339）
);

-- 上传任务实时状态表（行级）：每条数据一行，对应 exe cloud-state.json 的 local.uploads[sourceId] 与 cloud.cjs:uploadState
CREATE TABLE IF NOT EXISTS upload_tasks (
  user_id TEXT NOT NULL,                      -- 归属云端账号 ID（关联 upload_accounts.user_id）
  source_id TEXT NOT NULL,                    -- 归一化条目两级 ID（task/uuid，对应 exe local.uploads 的 key）
  episode_id TEXT NOT NULL DEFAULT '',        -- 数据 UUID 文件夹名（对应 UploadTaskState.UUID）
  status TEXT NOT NULL DEFAULT '',            -- 任务状态（queued/preparing/uploading/verifying/completed/paused/error/cancelled）
  upload_id TEXT NOT NULL DEFAULT '',         -- 云端授权 ID（对应 uploadId）
  prefix TEXT NOT NULL DEFAULT '',            -- OSS 目标前缀（对应 prefix）
  progress REAL NOT NULL DEFAULT 0,           -- 传输进度（0..1）
  transferred_bytes INTEGER NOT NULL DEFAULT 0, -- 已传输字节数（含续传跳过）
  total_bytes INTEGER NOT NULL DEFAULT 0,     -- 数据包总字节数
  speed_bytes_per_sec REAL NOT NULL DEFAULT 0, -- 最近滑窗传输速率（B/s）
  current_file TEXT NOT NULL DEFAULT '',      -- 当前传输的相对文件路径
  part_size INTEGER NOT NULL DEFAULT 0,       -- 当前文件分片大小（字节）
  part_count INTEGER NOT NULL DEFAULT 0,      -- 当前文件分片总数
  part_parallel INTEGER NOT NULL DEFAULT 0,   -- 当前文件分片并发度
  error_message TEXT NOT NULL DEFAULT '',     -- 最近一次错误提示
  recovery_note TEXT NOT NULL DEFAULT '',     -- 云端元数据恢复提示
  retry_at_unix_ms INTEGER NOT NULL DEFAULT 0, -- 下次自动重试时间戳（毫秒）
  retry_count INTEGER NOT NULL DEFAULT 0,     -- 连续自动重试次数（30s→5min 指数退避）
  manual_retry_only INTEGER NOT NULL DEFAULT 0, -- 是否为需人工修正的确定性错误（0/1，禁止自动定时重试）
  completed_at TEXT NOT NULL DEFAULT '',      -- 上传完成时间（ISO8601）
  updated_at TEXT NOT NULL,                   -- 最近状态更新时间（RFC3339Nano）
  PRIMARY KEY (user_id, source_id),
  FOREIGN KEY (user_id) REFERENCES upload_accounts(user_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_upload_tasks_user_status ON upload_tasks(user_id, status);
CREATE INDEX IF NOT EXISTS idx_upload_tasks_episode ON upload_tasks(episode_id);

-- 质检记录同步状态表（行级）：合并对应 exe cloud-state.json 的 pendingReviews / reviews / reviewSyncFailures
CREATE TABLE IF NOT EXISTS upload_reviews (
  user_id TEXT NOT NULL,                      -- 归属云端账号 ID（关联 upload_accounts.user_id）
  source_id TEXT NOT NULL,                    -- 归一化条目 ID（task/uuid，对应 exe review key）
  episode_id TEXT NOT NULL DEFAULT '',        -- 数据 UUID 文件夹名
  sync_status TEXT NOT NULL DEFAULT 'pending', -- 同步状态：pending（待同步）| synced（已确认）| failed（400/409/422 同步异常）
  review_id TEXT NOT NULL DEFAULT '',         -- 云端确认返回的 reviewId（synced 时有效）
  review_status TEXT NOT NULL DEFAULT '',     -- 质检结论（pass/fail/pending）
  review_user_id TEXT NOT NULL DEFAULT '',    -- 云端质检员用户 ID
  resumable INTEGER NOT NULL DEFAULT 0,       -- 是否允许跨账号断点续传（0/1）
  upload_status TEXT NOT NULL DEFAULT '',     -- 云端关联上传状态
  error_code TEXT NOT NULL DEFAULT '',        -- 同步失败错误码（如 REVIEW_UPLOAD_LOCKED；failed 时有效）
  error_message TEXT NOT NULL DEFAULT '',     -- 同步失败说明（failed 时有效）
  failed_at TEXT NOT NULL DEFAULT '',         -- 同步失败时间戳（RFC3339Nano；failed 时有效）
  submission_json TEXT NOT NULL DEFAULT '',   -- 原始提交载荷 JSON（对应 exe pendingReviews / failure.record）
  review_json TEXT NOT NULL DEFAULT '',       -- 云端确认返回的完整 CloudReviewRecord JSON（对应 exe local.reviews[id]）
  seq INTEGER NOT NULL DEFAULT 0,             -- 待同步入队顺序（保证 pending 按 FIFO 顺序 flush，对应 exe pendingReviews 数组顺序）
  updated_at TEXT NOT NULL,                   -- 最近更新时间（RFC3339Nano）
  PRIMARY KEY (user_id, source_id),
  FOREIGN KEY (user_id) REFERENCES upload_accounts(user_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_upload_reviews_user_sync ON upload_reviews(user_id, sync_status, seq);
CREATE INDEX IF NOT EXISTS idx_upload_reviews_episode ON upload_reviews(episode_id);

-- OSS 授权凭据缓存表：保存当前账号最近获取的 AK/SK/SecurityToken 与授权前缀
CREATE TABLE IF NOT EXISTS upload_sts_credentials (
  user_id TEXT PRIMARY KEY,                   -- 归属云端账号 ID
  episode_id TEXT NOT NULL DEFAULT '',        -- 获取凭据对应的数据条目 ID（task/uuid）
  authorized_at TEXT NOT NULL DEFAULT '',     -- 授权时间文本（YYYY-MM-DD HH:MM:SS）
  upload_id TEXT NOT NULL DEFAULT '',         -- 授权返回的 uploadId
  prefix TEXT NOT NULL DEFAULT '',            -- 授权允许写入的 OSS 目录前缀
  bucket TEXT NOT NULL DEFAULT '',            -- 目标 OSS Bucket 名称
  region TEXT NOT NULL DEFAULT '',            -- 目标 OSS Region
  endpoint TEXT NOT NULL DEFAULT '',          -- 授权生效的 OSS Endpoint
  access_key_id TEXT NOT NULL DEFAULT '',     -- 临时或子账号 AccessKeyId
  access_key_secret TEXT NOT NULL DEFAULT '', -- 临时或子账号 AccessKeySecret
  security_token TEXT NOT NULL DEFAULT '',    -- 可选 STS SecurityToken（子账号 AK 模式可为空）
  updated_at TEXT NOT NULL                    -- 最近更新时间（RFC3339）
);

-- 上传任务与上传数据全量 JSON 表：留存每次授权与完成时的 meta/qc_record/manifest/receipt
CREATE TABLE IF NOT EXISTS upload_records (
  id INTEGER PRIMARY KEY AUTOINCREMENT,       -- 自增主键
  source_id TEXT NOT NULL DEFAULT '',         -- 归一化数据来源 ID（task/uuid）
  episode_id TEXT NOT NULL,                   -- 单条数据唯一标识（uuid 文件夹名）
  task_dir TEXT NOT NULL DEFAULT '',          -- 任务目录名
  user_id TEXT NOT NULL DEFAULT '',           -- 执行上传的云端账号 ID
  upload_id TEXT NOT NULL DEFAULT '',         -- 云端分配的 uploadId
  review_id TEXT NOT NULL DEFAULT '',         -- 关联的云端 reviewId
  bucket TEXT NOT NULL DEFAULT '',            -- 上传目标 Bucket
  region TEXT NOT NULL DEFAULT '',            -- 上传目标 Region
  endpoint TEXT NOT NULL DEFAULT '',          -- 上传实际使用的 Endpoint
  prefix TEXT NOT NULL DEFAULT '',            -- OSS 目录前缀
  status TEXT NOT NULL DEFAULT '',            -- 上传状态（authorized/uploading/completed/error）
  resumed INTEGER NOT NULL DEFAULT 0,         -- 是否命中云端断点续传授权（0/1）
  file_count INTEGER NOT NULL DEFAULT 0,      -- Manifest 包含文件总数
  total_bytes INTEGER NOT NULL DEFAULT 0,     -- 本次上传数据总字节数
  duration_seconds REAL NOT NULL DEFAULT 0,   -- 本次采集总时长（秒）
  elapsed_ms INTEGER NOT NULL DEFAULT 0,      -- 实际传输耗时（毫秒）
  meta_json TEXT NOT NULL DEFAULT '',         -- 上传校验时冻结的 meta.json 原文
  qc_record_json TEXT NOT NULL DEFAULT '',    -- 上传校验时冻结的 qc_record.json 原文
  manifest_json TEXT NOT NULL DEFAULT '',     -- 本次上传文件与 SHA-256 清单 JSON
  receipt_json TEXT NOT NULL DEFAULT '',      -- 完成后生成的 .qc_upload.json 回执原文
  error_message TEXT NOT NULL DEFAULT '',     -- 失败时的错误信息
  started_at TEXT NOT NULL DEFAULT '',        -- 上传或授权开始时间（RFC3339）
  completed_at TEXT NOT NULL DEFAULT '',      -- 上传完成时间（ISO8601）
  sync_seq INTEGER NOT NULL DEFAULT 1,        -- 本地变更递增序号（用于云端 PostgreSQL 增量同步水位）
  updated_at TEXT NOT NULL                    -- 最近更新时间（RFC3339）
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_upload_records_source_upload ON upload_records(source_id, upload_id);
CREATE INDEX IF NOT EXISTS idx_upload_records_episode ON upload_records(episode_id);
CREATE INDEX IF NOT EXISTS idx_upload_records_upload_id ON upload_records(upload_id);
CREATE INDEX IF NOT EXISTS idx_upload_records_user_started ON upload_records(user_id, started_at DESC);

-- 元数据与两阶段事务备份表：替代本地 metadata-recovery 零散 JSON 文件
CREATE TABLE IF NOT EXISTS upload_metadata_backups (
  id INTEGER PRIMARY KEY AUTOINCREMENT,       -- 自增主键
  episode_id TEXT NOT NULL DEFAULT '',        -- 数据唯一标识
  directory_hash TEXT NOT NULL,               -- 数据目录绝对路径 SHA-256
  backup_kind TEXT NOT NULL,                  -- 备份类型（pending_save/before_qc/cloud_meta_recovery/cloud_quality_recovery）
  status TEXT NOT NULL DEFAULT '',            -- 事务状态（pending/committed/rolled_back/saved）
  review_id TEXT NOT NULL DEFAULT '',         -- 关联的云端 reviewId
  before_meta_json TEXT NOT NULL DEFAULT '',  -- 修改前 meta.json 原始文本
  before_qc_json TEXT NOT NULL DEFAULT '',    -- 修改前 qc_record.json 原始文本
  after_meta_json TEXT NOT NULL DEFAULT '',   -- 修改后 meta.json 文本
  after_qc_json TEXT NOT NULL DEFAULT '',     -- 修改后 qc_record.json 文本
  audit_json TEXT NOT NULL DEFAULT '',        -- 恢复审计与变更字段说明 JSON
  created_at TEXT NOT NULL,                   -- 创建时间（RFC3339）
  updated_at TEXT NOT NULL                    -- 更新时间（RFC3339）
);

CREATE INDEX IF NOT EXISTS idx_upload_meta_backups_dir_kind ON upload_metadata_backups(directory_hash, backup_kind);

-- 多目录上传根目录表：持久化已挂载的采集数据根目录列表（按添加顺序排列）
CREATE TABLE IF NOT EXISTS upload_directories (
  id INTEGER PRIMARY KEY AUTOINCREMENT,       -- 添加顺序主键
  root_path TEXT NOT NULL UNIQUE,             -- 规范化后的采集根目录绝对路径
  added_at TEXT NOT NULL                      -- 添加时间（RFC3339）
);

-- 网盘上传键值配置表：存储网盘全局配置 JSON、AES 加密主密钥、SDK 凭据与安全退出续传点
CREATE TABLE IF NOT EXISTS netdisk_settings (
  key TEXT PRIMARY KEY,                       -- 配置键（netdisk_config/enc_key/sdk_client_id/sdk_client_secret_enc/resume_state）
  value TEXT NOT NULL DEFAULT '',             -- 配置值或密文载荷
  updated_at INTEGER NOT NULL                 -- 最近更新时间戳（Unix 秒）
);

-- 网盘保存账号表：支持多网盘账号管理，密码与 SecretKey 使用 AES-256-GCM 加密落盘
CREATE TABLE IF NOT EXISTS netdisk_accounts (
  id TEXT PRIMARY KEY,                        -- 账号唯一标识（UUID）
  name TEXT NOT NULL,                         -- 账号展示备注名
  endpoint TEXT NOT NULL,                     -- 网盘服务端地址（必须包含 /v8 前缀）
  auth_mode TEXT NOT NULL DEFAULT 'pwd',      -- 认证模式（pwd=账号密码/aksk=AccessKey+SecretKey）
  username TEXT NOT NULL DEFAULT '',          -- 登录用户名/邮箱/手机号
  password_enc TEXT NOT NULL DEFAULT '',      -- AES-256-GCM 加密后的登录密码
  tenant_code TEXT NOT NULL DEFAULT '',       -- 多租户企业码（TenantCode）
  tenant_id INTEGER NOT NULL DEFAULT 0,       -- 可选数字租户 ID（TenantId）
  account_type TEXT NOT NULL DEFAULT 'account', -- 账号类型（account/email/phone）
  country_code TEXT NOT NULL DEFAULT '+86',   -- 手机号国家区号（默认 +86）
  access_key TEXT NOT NULL DEFAULT '',        -- AK/SK 模式下的 AccessKey
  secret_key_enc TEXT NOT NULL DEFAULT '',    -- AES-256-GCM 加密后的 SecretKey
  client_uuid TEXT NOT NULL DEFAULT '',       -- 设备唯一标识（ClientUUID）
  proxy_http TEXT NOT NULL DEFAULT '',        -- 上游 HTTP 代理地址（可选）
  proxy_https TEXT NOT NULL DEFAULT '',       -- 上游 HTTPS 代理地址（可选）
  no_proxy TEXT NOT NULL DEFAULT '127.0.0.1,localhost', -- 不走代理的域名/地址列表
  is_active INTEGER NOT NULL DEFAULT 0,       -- 是否为当前活跃账号（0/1）
  last_used_at INTEGER NOT NULL DEFAULT 0,    -- 最近使用时间（Unix 秒）
  created_at INTEGER NOT NULL                 -- 创建时间（Unix 秒）
);

-- 网盘常用云端目录书签表：保存高频上传目标云端目录与 FileId
CREATE TABLE IF NOT EXISTS netdisk_bookmarks (
  id TEXT PRIMARY KEY,                        -- 书签唯一标识
  name TEXT NOT NULL,                         -- 书签显示名称
  remote_path TEXT NOT NULL DEFAULT '',       -- 云端目录路径（如 /backup）
  remote_file_id INTEGER NOT NULL DEFAULT -1, -- 云端目录 FileId（-1 表示按路径解析）
  remote_space TEXT NOT NULL DEFAULT 'all',   -- 所属空间（all/org/group/shared）
  is_library INTEGER NOT NULL DEFAULT 0,      -- 是否为资料库目录（0/1）
  note TEXT NOT NULL DEFAULT '',              -- 书签备注说明
  created_at INTEGER NOT NULL                 -- 创建时间（Unix 秒）
);

-- 网盘上传与同步历史任务表：持久化每次网盘目录同步或单次批量上传记录及进度快照
CREATE TABLE IF NOT EXISTS netdisk_task_records (
  id INTEGER PRIMARY KEY AUTOINCREMENT,       -- 任务记录自增主键
  task_type TEXT NOT NULL,                    -- 任务类型（sync_up/sync_both/sync_down/upload）
  source_path TEXT NOT NULL,                  -- 本地源目录或源文件路径
  dest_path TEXT NOT NULL,                    -- 云端目标路径（含空间与目录 ID 标签）
  remote_file_id INTEGER NOT NULL DEFAULT -1, -- 云端目标目录 FileId
  status TEXT NOT NULL DEFAULT 'created',     -- 任务状态（created/scanning/transferring/listening/completed/failed/stopped/deleted）
  progress INTEGER NOT NULL DEFAULT 0,        -- 持久化进度百分比（0..100）
  total_files INTEGER NOT NULL DEFAULT 0,     -- 总文件数
  finished_files INTEGER NOT NULL DEFAULT 0,  -- 已完成文件数
  total_bytes INTEGER NOT NULL DEFAULT 0,     -- 总字节数
  finished_bytes INTEGER NOT NULL DEFAULT 0,  -- 已完成字节数
  last_speed INTEGER NOT NULL DEFAULT 0,      -- 最近一次记录速度（B/s）
  message TEXT NOT NULL DEFAULT '',           -- 状态描述或错误提示
  created_at INTEGER NOT NULL,                -- 创建时间（Unix 秒）
  updated_at INTEGER NOT NULL,                -- 最近更新时间（Unix 秒）
  finished_at INTEGER NOT NULL DEFAULT 0      -- 完成时间（Unix 秒，未完成为 0）
);

CREATE INDEX IF NOT EXISTS idx_netdisk_task_records_updated ON netdisk_task_records(updated_at DESC);
CREATE INDEX IF NOT EXISTS idx_netdisk_task_records_source ON netdisk_task_records(source_path, task_type);

-- 网盘已上传文件哈希去重表：记录已上传到网盘的主文件 SHA-256 与 MD5，用于跨重命名/跨批次识别重复上传
CREATE TABLE IF NOT EXISTS netdisk_file_hashes (
  content_sha256 TEXT NOT NULL,               -- 主数据文件（*FIN.mcap）全量 SHA-256（小写十六进制，本地内容去重主键）
  content_md5 TEXT NOT NULL DEFAULT '',       -- 主数据文件全量 MD5（小写十六进制，与 SiMiYun v8 云端 NeedHash 对齐）
  dest_key TEXT NOT NULL DEFAULT '',          -- 目标网盘归属键（endpoint|space|dest_path_or_id）
  episode_id TEXT NOT NULL DEFAULT '',        -- 数据目录唯一标识（UUID 文件夹名）
  task_dir TEXT NOT NULL DEFAULT '',          -- 所属任务目录名
  file_name TEXT NOT NULL DEFAULT '',         -- 主 FIN.mcap 文件名
  file_size INTEGER NOT NULL DEFAULT 0,       -- 主 FIN.mcap 字节数
  file_mtime_ms REAL NOT NULL DEFAULT 0,      -- 主 FIN.mcap 修改时间（毫秒）
  remote_path TEXT NOT NULL DEFAULT '',       -- 网盘云端目标路径
  remote_file_id INTEGER NOT NULL DEFAULT 0,  -- 网盘文件或目录 FileId
  source TEXT NOT NULL DEFAULT 'local_sync',  -- 登记来源（local_sync=本机网盘上传完成 / cloud_hash=云端 NeedHash 命中）
  uploaded_at INTEGER NOT NULL,               -- 登记时间戳（Unix 秒）
  PRIMARY KEY (content_sha256, dest_key)
);

CREATE INDEX IF NOT EXISTS idx_netdisk_file_hashes_md5 ON netdisk_file_hashes(content_md5, dest_key);
CREATE INDEX IF NOT EXISTS idx_netdisk_file_hashes_episode ON netdisk_file_hashes(episode_id);
`

// Store 封装 SQLite 数据库连接及人员时长统计持久化操作
type Store struct {
	db            *sql.DB      // SQLite 数据库连接
	dbPath        string       // 数据库文件路径
	syncSeq       atomic.Int64 // 本地单调递增变更序号（用于云端 PostgreSQL 增量同步水位）
	hookMu        sync.RWMutex // 保护同步脏通知回调的读写锁
	onSyncDirty   func()       // 本地写入变更后触发的异步同步唤醒回调
	netdiskMu     sync.RWMutex // 保护网盘配置与凭据表并发读写
	netdiskEncKey []byte       // 网盘账号密文存储使用的 32 字节 AES-256-GCM 密钥
}

// SetOnSyncDirty 注册本地统计/上传数据变更后的异步唤醒回调（供云端 PostgreSQL 同步器使用）
func (s *Store) SetOnSyncDirty(fn func()) {
	if s == nil {
		return
	}
	s.hookMu.Lock()
	s.onSyncDirty = fn
	s.hookMu.Unlock()
}

// nextSyncSeq 分配下一个全局单调递增的本地变更序号
func (s *Store) nextSyncSeq() int64 {
	if s == nil {
		return 1
	}
	return s.syncSeq.Add(1)
}

// notifySyncDirty 非阻塞通知外部云端同步器拉取最新增量变更
func (s *Store) notifySyncDirty() {
	if s == nil {
		return
	}
	s.hookMu.RLock()
	fn := s.onSyncDirty
	s.hookMu.RUnlock()
	if fn != nil {
		fn()
	}
}

// CacheLookupRequest 描述查询单条数据 MCAP 缓存的具名请求
type CacheLookupRequest struct {
	EpisodeID      string // 单条数据文件夹名
	PrimaryFinFile string // 主 FIN.mcap 文件名
	FinFileSize    int64  // 主 FIN.mcap 文件字节数
	FinMtimeNS     int64  // 主 FIN.mcap 修改时间（Unix 纳秒）
}

// CachedMcapResult 描述命中的 MCAP 缓存解析结果
type CachedMcapResult struct {
	GlobalStartNS    uint64               // 全局起始纳秒时间戳
	GlobalEndNS      uint64               // 全局结束纳秒时间戳
	GlobalDurationNS uint64               // 全局时长（纳秒）
	TotalMessages    uint64               // 总消息数
	VideoTopics      []mcap.TopicDuration // 视频 Topic 列表
}

// EpisodeIngestRecord 描述单条待入库数据的完整快照
type EpisodeIngestRecord struct {
	EpisodeID           string               // 文件夹名（全局唯一主键）
	RelativePath        string               // 不含盘符的正斜杠相对路径
	SourceBucket        string               // 数据桶（data_original/fail_data/custom）
	TaskDir             string               // 任务目录名（如 PRT-544_site_001_op02）
	TaskCode            string               // 提取的标准任务号（如 PRT-544）
	SiteCode            string               // 提取的站点号（如 site_001）
	DirOperatorSuffix   string               // 目录名后缀人员编号（如 op02）
	OperateTime         string               // 操作时间字符串
	OperateUnixNS       int64                // 操作时间 Unix 纳秒
	OperateDate         string               // 操作日期（YYYY-MM-DD）
	OperateTimeSource   string               // 操作时间来源
	OperatorCode        string               // 归属采集人员编号
	OperatorSource      string               // 归属来源
	MatchedScheduleRule string               // 命中的排班规则描述
	ScheduleWarning     string               // 排班时间范围未覆盖提示
	ScanStatus          string               // MCAP 扫描状态
	ScanError           string               // 扫描异常说明
	FinFiles            []string             // FIN.mcap 文件名列表
	PrimaryFinFile      string               // 主 FIN.mcap 文件名
	FinFileSize         int64                // FIN.mcap 总字节数
	FinMtimeNS          int64                // 主 FIN.mcap 修改时间（Unix 纳秒）
	PrimaryTopic        string               // 主视频 Topic
	PrimaryDurationNS   uint64               // 主视频 Topic 精确时长（纳秒）
	PrimaryFrameCount   uint64               // 主视频 Topic 帧数
	GlobalStartNS       uint64               // MCAP 全局开始纳秒
	GlobalEndNS         uint64               // MCAP 全局结束纳秒
	GlobalDurationNS    uint64               // MCAP 全局时长（纳秒）
	TotalMessages       uint64               // MCAP 总消息数
	VideoTopics         []mcap.TopicDuration // 全部视频 Topic 明细
	CacheHit            bool                 // 本次是否命中 MCAP 缓存
	QC                  qcmeta.EpisodeQCInfo // 质检与元数据详情
}

// SaveBatchRequest 描述单次扫描批量入库的具名请求参数
type SaveBatchRequest struct {
	ScanRelativePath string                // 本次扫描目录相对路径（不含盘符）
	ScheduleSource   string                // 本次排班规则来源描述
	ElapsedMS        int64                 // 扫描耗时（毫秒）
	Episodes         []EpisodeIngestRecord // 待入库单条数据列表
}

// IngestSummary 描述单次扫描入库结果汇总
type IngestSummary struct {
	ScanRunID      int64  `json:"scanRunId"`      // 扫描批次 ID
	TotalScanned   int    `json:"totalScanned"`   // 扫描条目总数
	InsertedCount  int    `json:"insertedCount"`  // 新插入条数
	UpdatedCount   int    `json:"updatedCount"`   // 更新条数
	CacheHitCount  int    `json:"cacheHitCount"`  // 命中 MCAP 缓存条数
	ErrorCount     int    `json:"errorCount"`     // 扫描异常条数
	ScheduleSource string `json:"scheduleSource"` // 排班来源说明
}

// StatsFilter 描述人员时长统计与明细查询的通用筛选参数
type StatsFilter struct {
	DateFrom      string // 起始操作日期（YYYY-MM-DD）
	DateTo        string // 结束操作日期（YYYY-MM-DD）
	OperatorCode  string // 采集人员编号
	TaskCode      string // 标准任务号或任务目录关键字
	QCStatus      string // 质检状态（pass/fail/pending）
	ScanStatus    string // MCAP 数据状态（ok/error）
	Uploaded      string // 上传与实时状态（all/yes/no/uploading/queued/failed/offline）
	PGSync        string // 云端 PostgreSQL 同步状态（all/synced/pending，本地统计有效）
	ClientFilter  string // 按客户端 client_id 或上传账号筛选（云端汇总有效）
	Keyword       string // 关键字（匹配 episode_id / task_dir / task_name / inspector_username / device_sn / failure_reason）
	OnlyUncovered bool   // 仅筛选未落入排班时间段的数据
}

// EpisodeListFilter 描述分页查询单条数据明细的具名参数
type EpisodeListFilter struct {
	StatsFilter        // 继承通用筛选条件
	SortBy      string // 排序字段
	SortOrder   string // 排序方向（asc/desc）
	Page        int    // 页码（从 1 开始）
	PageSize    int    // 每页条数
}

// OverviewKPI 描述人员统计看板总览指标（严格按主视频 Topic 精确时长汇总）
type OverviewKPI struct {
	TotalCount         int     `json:"totalCount"`         // 总数据条数
	TotalDurationNS    int64   `json:"totalDurationNs"`    // 总主视频时长（纳秒）
	PassCount          int     `json:"passCount"`          // 合格条数
	PassDurationNS     int64   `json:"passDurationNs"`     // 合格主视频时长（纳秒）
	FailCount          int     `json:"failCount"`          // 不合格条数
	FailDurationNS     int64   `json:"failDurationNs"`     // 不合格主视频时长（纳秒）
	PendingCount       int     `json:"pendingCount"`       // 待质检条数
	PendingDurationNS  int64   `json:"pendingDurationNs"`  // 待质检主视频时长（纳秒）
	UploadedCount      int     `json:"uploadedCount"`      // 已上传条数
	UploadedDurationNS int64   `json:"uploadedDurationNs"` // 已上传主视频时长（纳秒）
	InspectedPassRate      float64 `json:"inspectedPassRate"`      // 已质检合格率（pass/(pass+fail)，0~100）
	TotalPassRatio         float64 `json:"totalPassRatio"`         // 总条目合格占比（pass/total，0~100）
	OperatorCount          int     `json:"operatorCount"`          // 涉及采集人员数量
	TaskCount              int     `json:"taskCount"`              // 涉及任务数量
	ScheduleUncoveredCount int     `json:"scheduleUncoveredCount"` // 操作时间未落入排班范围的数据条数
	UploadingCount         int     `json:"uploadingCount"`         // 当前在途上传条数（preparing/uploading/verifying）
	QueuedCount            int     `json:"queuedCount"`            // 当前排队等待上传条数
	FailedCount            int     `json:"failedCount"`            // 当前存在未解决失败原因或异常状态的数据条数
	OfflineCount           int     `json:"offlineCount"`           // 当前超过 30 秒无心跳的连接中断条数（云端汇总有效）
	GlobalSpeedBPS         float64 `json:"globalSpeedBps"`         // 当前全局实时总上传速率（B/s，云端汇总有效）
	OnlineClientCount      int     `json:"onlineClientCount"`      // 当前在线活跃客户端数量（云端汇总有效）
	PGSyncedCount          int     `json:"pgSyncedCount"`          // 已同步至云端 PostgreSQL 的记录条数
	PGPendingCount         int     `json:"pgPendingCount"`         // 尚未同步至云端 PostgreSQL 的记录条数
}

// DailyOperatorRow 描述按采集人员与日期二维聚合的统计行
type DailyOperatorRow struct {
	OperatorCode      string  `json:"operatorCode"`      // 采集人员编号
	OperateDate       string  `json:"operateDate"`       // 操作日期（YYYY-MM-DD）
	TotalCount        int     `json:"totalCount"`        // 当日总条数
	TotalDurationNS   int64   `json:"totalDurationNs"`   // 当日总主视频时长（纳秒）
	PassCount         int     `json:"passCount"`         // 当日合格条数
	PassDurationNS    int64   `json:"passDurationNs"`    // 当日合格主视频时长（纳秒）
	FailCount         int     `json:"failCount"`         // 当日不合格条数
	FailDurationNS    int64   `json:"failDurationNs"`    // 当日不合格主视频时长（纳秒）
	PendingCount      int     `json:"pendingCount"`      // 当日待质检条数
	PendingDurationNS int64   `json:"pendingDurationNs"` // 当日待质检主视频时长（纳秒）
	InspectedPassRate float64 `json:"inspectedPassRate"` // 当日已质检合格率（0~100）
}

// OperatorSummaryRow 描述按采集人员聚合的统计行（仅按主视频 Topic 精确时长）
type OperatorSummaryRow struct {
	OperatorCode       string  `json:"operatorCode"`       // 采集人员编号
	TotalCount         int     `json:"totalCount"`         // 总条数
	TotalDurationNS    int64   `json:"totalDurationNs"`    // 总主视频时长（纳秒）
	PassCount          int     `json:"passCount"`          // 合格条数
	PassDurationNS     int64   `json:"passDurationNs"`     // 合格主视频时长（纳秒）
	FailCount          int     `json:"failCount"`          // 不合格条数
	FailDurationNS     int64   `json:"failDurationNs"`     // 不合格主视频时长（纳秒）
	PendingCount       int     `json:"pendingCount"`       // 待质检条数
	PendingDurationNS  int64   `json:"pendingDurationNs"`  // 待质检主视频时长（纳秒）
	UploadedCount      int     `json:"uploadedCount"`      // 已上传条数
	UploadedDurationNS int64   `json:"uploadedDurationNs"` // 已上传主视频时长（纳秒）
	InspectedPassRate  float64 `json:"inspectedPassRate"`  // 已质检合格率（0~100）
	TotalPassRatio     float64 `json:"totalPassRatio"`     // 全部数据合格占比（0~100）
	WorkDays           int     `json:"workDays"`           // 覆盖工作天数
	TaskCount          int     `json:"taskCount"`          // 参与任务数
}

// ClientFilterOption 描述云端统计页客户端/上传账号筛选下拉项
type ClientFilterOption struct {
	Value string `json:"value"` // 筛选提交值（client_id 或 upload_username）
	Label string `json:"label"` // 展示标签（如 主机名 (10.20.x.x · 账号)）
}

// FilterOptions 描述人员统计页各筛选下拉框的可选项
type FilterOptions struct {
	Operators []string             `json:"operators"`         // 已有人员编号列表
	Tasks     []string             `json:"tasks"`             // 已有任务号列表
	Clients   []ClientFilterOption `json:"clients,omitempty"` // 已有客户端/上传账号列表（云端汇总返回）
}

// StatsSummaryResponse 描述 /api/stats/summary 接口返回结构
type StatsSummaryResponse struct {
	KPI       OverviewKPI          `json:"kpi"`       // 汇总 KPI
	Operators []OperatorSummaryRow `json:"operators"` // 按人员汇总列表
	Options   FilterOptions        `json:"options"`   // 筛选项集合
}

// EpisodeListItem 描述明细分页表中的单条记录摘要
type EpisodeListItem struct {
	EpisodeID         string `json:"episodeId"`         // 文件夹名（唯一 ID）
	RelativePath      string `json:"relativePath"`      // 不含盘符相对路径
	SourceBucket      string `json:"sourceBucket"`      // 数据桶
	TaskDir           string `json:"taskDir"`           // 任务目录名
	TaskCode          string `json:"taskCode"`          // 标准任务编号
	TaskName          string `json:"taskName"`          // 任务名称
	OperateTime       string `json:"operateTime"`       // 操作时间
	OperateDate       string `json:"operateDate"`       // 操作日期
	OperatorCode      string `json:"operatorCode"`      // 采集人员编号
	OperatorSource    string `json:"operatorSource"`    // 归属来源
	ScanStatus        string `json:"scanStatus"`        // MCAP 扫描状态
	QCStatus          string `json:"qcStatus"`          // 质检状态
	Uploaded          bool   `json:"uploaded"`          // 是否已上传
	UploadCompletedAt string `json:"uploadCompletedAt"` // 上传完成时间（ISO8601）
	PrimaryTopic      string `json:"primaryTopic"`      // 主视频 Topic
	PrimaryDurationNS int64  `json:"primaryDurationNs"` // 主视频时长（纳秒）
	PrimaryFrameCount int64  `json:"primaryFrameCount"` // 主视频帧数
	FinFileSize       int64  `json:"finFileSize"`       // FIN.mcap 大小
	InspectorUsername    string  `json:"inspectorUsername"`              // 质检员账号
	ScheduleWarning      string  `json:"scheduleWarning"`                // 排班时间范围未覆盖告警
	LastSeenAt           string  `json:"lastSeenAt"`                     // 最近入库时间
	LiveStatus           string  `json:"liveStatus"`                     // 实时上传与处理状态（idle/queued/preparing/uploading/verifying/paused/error/completed/offline）
	UploadProgress       float64 `json:"uploadProgress"`                 // 当前上传进度（0..1）
	TransferredBytes     int64   `json:"transferredBytes"`               // 当前已传输字节数
	UploadTotalBytes     int64   `json:"uploadTotalBytes"`               // 待上传数据包总字节数
	UploadSpeedBPS       float64 `json:"uploadSpeedBps"`                 // 实时上传速度（B/s）
	CurrentUploadFile    string  `json:"currentUploadFile"`              // 当前正在传输的文件名
	FailureStage         string  `json:"failureStage"`                   // 失败阶段（scan/validate/review_sync/upload）
	FailureReason        string  `json:"failureReason"`                  // 统一失败原因（修复或重传成功后清空）
	LiveUpdatedAt        string  `json:"liveUpdatedAt"`                  // 实时状态最近更新时间
	PGSynced             bool    `json:"pgSynced"`                       // 是否已同步至云端 PostgreSQL（本地行级同步标记，云端视图恒为 true）
	PGSyncedAt           string  `json:"pgSyncedAt,omitempty"`           // 最近一次同步至云端 PostgreSQL 的时间（RFC3339）
	SourceClientID       string  `json:"sourceClientId,omitempty"`       // 来源客户端机器 ID（云端汇总返回）
	SourceHostname       string  `json:"sourceHostname,omitempty"`       // 来源客户端主机名（云端汇总返回）
	SourceLocalIP        string  `json:"sourceLocalIp,omitempty"`        // 来源客户端局域网 IP（云端汇总返回）
	SourceUploadUsername string  `json:"sourceUploadUsername,omitempty"` // 来源客户端上传账号（云端汇总返回）
}

// EpisodeListResponse 描述 /api/stats/episodes 分页查询结果
type EpisodeListResponse struct {
	Total    int               `json:"total"`    // 符合筛选条件的总条数
	Page     int               `json:"page"`     // 当前页码
	PageSize int               `json:"pageSize"` // 每页条数
	Items    []EpisodeListItem `json:"items"`    // 当前页明细列表
}

// VideoTopicDetail 描述单条数据详情中的单个视频 Topic 信息
type VideoTopicDetail struct {
	Topic        string `json:"topic"`        // Topic 名称
	ChannelID    uint16 `json:"channelId"`    // 通道 ID
	SchemaName   string `json:"schemaName"`   // Schema 名称
	FirstFrameNS uint64 `json:"firstFrameNs"` // 首帧纳秒
	EndFrameNS   uint64 `json:"endFrameNs"`   // 尾帧纳秒
	DurationNS   uint64 `json:"durationNs"`   // 时长（纳秒）
	FrameCount   uint64 `json:"frameCount"`   // 帧数
	IsPrimary    bool   `json:"isPrimary"`    // 是否为主视频 Topic
}

// EpisodeDetailResponse 描述单条数据的全量详情信息
type EpisodeDetailResponse struct {
	EpisodeListItem                                // 基础列表字段
	SiteCode               string                  `json:"siteCode"`               // 站点编号
	DirOperatorSuffix      string                  `json:"dirOperatorSuffix"`      // 目录后缀人员编号
	OperateUnixNS          int64                   `json:"operateUnixNs"`          // 操作时间 Unix 纳秒
	OperateTimeSource      string                  `json:"operateTimeSource"`      // 操作时间来源
	MatchedScheduleRule    string                  `json:"matchedScheduleRule"`    // 命中的排班规则
	ScanError              string                  `json:"scanError"`              // 扫描异常信息
	FinFilesJSON           string                  `json:"finFilesJson"`           // FIN.mcap 列表 JSON
	PrimaryFinFile         string                  `json:"primaryFinFile"`         // 主 FIN.mcap 文件名
	FinMtimeNS             int64                   `json:"finMtimeNs"`             // 主 FIN.mcap 修改时间纳秒
	GlobalStartNS          int64                   `json:"globalStartNs"`          // MCAP 全局起始纳秒
	GlobalEndNS            int64                   `json:"globalEndNs"`            // MCAP 全局结束纳秒
	GlobalDurationNS       int64                   `json:"globalDurationNs"`       // MCAP 全局时长纳秒
	TotalMessages          int64                   `json:"totalMessages"`          // MCAP 总消息数
	VideoTopicCount        int                     `json:"videoTopicCount"`        // 视频 Topic 个数
	QCStatusSource         string                  `json:"qcStatusSource"`         // 质检状态来源
	HasPassMarker          bool                    `json:"hasPassMarker"`          // 存在 .qc_pass
	HasFailMarker          bool                    `json:"hasFailMarker"`          // 存在 .qc_fail
	MarkerWarning          string                  `json:"markerWarning"`          // 标记告警
	HasQCRecord            bool                    `json:"hasQcRecord"`            // 存在 qc_record.json
	HasMetaJSON            bool                    `json:"hasMetaJson"`            // 存在 meta.json
	HasMetaBeforeQC        bool                    `json:"hasMetaBeforeQc"`        // 存在 meta.before-qc.json
	HasMetadataYAML        bool                    `json:"hasMetadataYaml"`        // 存在 metadata.yaml
	HasUploadReceipt       bool                    `json:"hasUploadReceipt"`       // 存在 .qc_upload.json
	InspectorID            string                  `json:"inspectorId"`            // 质检员 ID
	InspectorSupplier      string                  `json:"inspectorSupplier"`      // 质检员供应商
	CollectorID            string                  `json:"collectorId"`            // 采集员账号 ID
	CollectorUsername      string                  `json:"collectorUsername"`      // 采集员账号名
	CollectorSupplier      string                  `json:"collectorSupplier"`      // 采集员供应商
	InspectionStartedAt    string                  `json:"inspectionStartedAt"`    // 质检开始时间
	InspectionUpdatedAt    string                  `json:"inspectionUpdatedAt"`    // 质检更新时间
	InspectionEndedAt      string                  `json:"inspectionEndedAt"`      // 质检结束时间
	QCStartTimeUnix        string                  `json:"qcStartTimeUnix"`        // qc_record Unix 起点
	QCEndTimeUnix          string                  `json:"qcEndTimeUnix"`          // qc_record Unix 终点
	QCStartTimeNS          string                  `json:"qcStartTimeNs"`          // qc_record 纳秒起点
	QCEndTimeNS            string                  `json:"qcEndTimeNs"`            // qc_record 纳秒终点
	QCDurationSeconds      float64                 `json:"qcDurationSeconds"`      // qc_record 采集秒数
	QCTimingSource         string                  `json:"qcTimingSource"`         // qc_record 时间来源
	QCIncompleteFieldsJSON string                  `json:"qcIncompleteFieldsJson"` // 缺失字段 JSON
	QCSelectedItemsJSON    string                  `json:"qcSelectedItemsJson"`    // 质检选定物品 JSON
	MetaTaskID             string                  `json:"metaTaskId"`             // meta.json 任务 ID
	TaskInstruction        string                  `json:"taskInstruction"`        // 任务说明
	TaskVariation          string                  `json:"taskVariation"`          // 任务变体
	EnvironmentID          string                  `json:"environmentId"`          // 环境 ID
	SceneName              string                  `json:"sceneName"`              // 场景名称
	MetaOperatorID         string                  `json:"metaOperatorId"`         // meta.json 操作员 ID
	SourceRecordingID      string                  `json:"sourceRecordingId"`      // 源录制 ID
	DeviceSN               string                  `json:"deviceSn"`               // 设备 SN
	RobotID                string                  `json:"robotId"`                // 机器人 ID
	RobotModel             string                  `json:"robotModel"`             // 机器人型号
	DeviceKitID            string                  `json:"deviceKitId"`            // 设备套件 ID
	SoftwareBaseline       string                  `json:"softwareBaseline"`       // 软件基线
	SOPVersion             string                  `json:"sopVersion"`             // SOP 版本
	TaskListVersion        string                  `json:"taskListVersion"`        // 任务清单版本
	City                   string                  `json:"city"`                   // 城市
	StateProvince          string                  `json:"stateProvince"`          // 省份
	Country                string                  `json:"country"`                // 国家
	CollectionItemsJSON    string                  `json:"collectionItemsJson"`    // 采集物品 JSON
	VersionsJSON           string                  `json:"versionsJson"`           // 版本信息 JSON
	UploadStatus           string                  `json:"uploadStatus"`           // 上传状态
	UploadID               string                  `json:"uploadId"`               // uploadId
	UploadPrefix           string                  `json:"uploadPrefix"`           // OSS 前缀
	UploadFinalFile        string                  `json:"uploadFinalFile"`        // 回执 FIN 文件名
	UploadFinalSize        int64                   `json:"uploadFinalSize"`        // 回执文件大小
	UploadRecordSHA256     string                  `json:"uploadRecordSha256"`     // 回执记录 SHA256
	MetadataParseError     string                  `json:"metadataParseError"`     // 元数据解析错误
	FirstSeenAt            string                  `json:"firstSeenAt"`            // 首次入库时间
	QCRecordRaw            string                  `json:"qcRecordRaw"`            // qc_record 原始 JSON
	MetaJSONRaw            string                  `json:"metaJsonRaw"`            // meta.json 原始 JSON
	UploadReceiptRaw       string                  `json:"uploadReceiptRaw"`       // .qc_upload.json 原始 JSON
	VideoTopics            []VideoTopicDetail      `json:"videoTopics"`            // 全部视频 Topic 明细
}

// Open 打开或创建 SQLite 数据库；若发现旧版非 v2 表结构则自动备份为 .bak.<timestamp> 后按 v2 重建
func Open(dbPath string) (*Store, error) {
	trimmed := strings.TrimSpace(dbPath)
	if trimmed == "" || trimmed == "." {
		return nil, fmt.Errorf("数据库路径不能为空")
	}
	cleanPath := trimmed
	if trimmed != ":memory:" && !strings.HasPrefix(trimmed, "file:") {
		cleanPath = filepath.Clean(trimmed)
		if dir := filepath.Dir(cleanPath); dir != "" && dir != "." {
			if err := os.MkdirAll(dir, 0o755); err != nil {
				return nil, fmt.Errorf("创建数据库目录失败: %w", err)
			}
		}
		if err := backupLegacyDatabaseIfNeeded(cleanPath); err != nil {
			return nil, err
		}
	}

	db, err := sql.Open("sqlite", cleanPath)
	if err != nil {
		return nil, fmt.Errorf("打开 SQLite 数据库失败: %w", err)
	}
	// 单连接串行写避免 SQLITE_BUSY，兼顾本地工具简洁稳定
	db.SetMaxOpenConns(1)

	pragmas := []string{
		"PRAGMA journal_mode=WAL;",
		"PRAGMA synchronous=NORMAL;",
		"PRAGMA foreign_keys=ON;",
		"PRAGMA busy_timeout=5000;",
	}
	for _, stmt := range pragmas {
		if _, err := db.Exec(stmt); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("初始化 SQLite PRAGMA 失败: %w", err)
		}
	}
	if _, err := db.Exec(schemaDDL); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("初始化数据库表结构失败: %w", err)
	}
	if err := ensureUploadSettingsColumns(db); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("补齐 upload_settings 新增列失败: %w", err)
	}
	if err := ensureCloudSyncColumns(db); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("补齐云端同步新增列失败: %w", err)
	}
	now := time.Now().Format(time.RFC3339)
	if _, err := db.Exec(`
		INSERT INTO schema_meta (key, value, updated_at)
		VALUES ('schema_version', ?, ?)
		ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at
	`, CurrentSchemaVersion, now); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("写入数据库 Schema 版本失败: %w", err)
	}

	store := &Store{db: db, dbPath: cleanPath}
	if err := store.initSyncSeq(); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("初始化本地增量同步序号失败: %w", err)
	}
	if err := store.ensureNetdiskDefaults(); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("初始化网盘上传默认配置失败: %w", err)
	}
	return store, nil
}

// columnPatchSpec 描述 SQLite 无损补列迁移的单项定义
type columnPatchSpec struct {
	name string // 列名
	ddl  string // ALTER TABLE ADD COLUMN 语句
}

// ensureCloudSyncColumns 为既有 v3 数据库无损补齐实时状态、失败原因与增量同步序号列及索引
func ensureCloudSyncColumns(db *sql.DB) error {
	episodeCols := []columnPatchSpec{
		{name: "live_status", ddl: `ALTER TABLE episodes ADD COLUMN live_status TEXT NOT NULL DEFAULT 'idle'`},
		{name: "upload_progress", ddl: `ALTER TABLE episodes ADD COLUMN upload_progress REAL NOT NULL DEFAULT 0`},
		{name: "transferred_bytes", ddl: `ALTER TABLE episodes ADD COLUMN transferred_bytes INTEGER NOT NULL DEFAULT 0`},
		{name: "upload_total_bytes", ddl: `ALTER TABLE episodes ADD COLUMN upload_total_bytes INTEGER NOT NULL DEFAULT 0`},
		{name: "upload_speed_bps", ddl: `ALTER TABLE episodes ADD COLUMN upload_speed_bps REAL NOT NULL DEFAULT 0`},
		{name: "current_upload_file", ddl: `ALTER TABLE episodes ADD COLUMN current_upload_file TEXT NOT NULL DEFAULT ''`},
		{name: "failure_stage", ddl: `ALTER TABLE episodes ADD COLUMN failure_stage TEXT NOT NULL DEFAULT ''`},
		{name: "failure_reason", ddl: `ALTER TABLE episodes ADD COLUMN failure_reason TEXT NOT NULL DEFAULT ''`},
		{name: "live_updated_at", ddl: `ALTER TABLE episodes ADD COLUMN live_updated_at TEXT NOT NULL DEFAULT ''`},
		{name: "sync_seq", ddl: `ALTER TABLE episodes ADD COLUMN sync_seq INTEGER NOT NULL DEFAULT 1`},
		{name: "pg_synced", ddl: `ALTER TABLE episodes ADD COLUMN pg_synced INTEGER NOT NULL DEFAULT 0`},
		{name: "pg_synced_seq", ddl: `ALTER TABLE episodes ADD COLUMN pg_synced_seq INTEGER NOT NULL DEFAULT 0`},
		{name: "pg_synced_at", ddl: `ALTER TABLE episodes ADD COLUMN pg_synced_at TEXT NOT NULL DEFAULT ''`},
	}
	if err := applyColumnPatches(db, "episodes", episodeCols); err != nil {
		return err
	}

	uploadRecCols := []columnPatchSpec{
		{name: "sync_seq", ddl: `ALTER TABLE upload_records ADD COLUMN sync_seq INTEGER NOT NULL DEFAULT 1`},
	}
	if err := applyColumnPatches(db, "upload_records", uploadRecCols); err != nil {
		return err
	}

	indexDDLs := []string{
		`CREATE INDEX IF NOT EXISTS idx_episodes_live_status ON episodes(live_status)`,
		`CREATE INDEX IF NOT EXISTS idx_episodes_sync_seq ON episodes(sync_seq)`,
		`CREATE INDEX IF NOT EXISTS idx_episodes_pg_synced ON episodes(pg_synced)`,
		`CREATE INDEX IF NOT EXISTS idx_upload_records_sync_seq ON upload_records(sync_seq)`,
	}
	for _, stmt := range indexDDLs {
		if _, err := db.Exec(stmt); err != nil {
			return err
		}
	}

	// 一次性初始化既有老库记录的唯一递增 sync_seq，确保后台同步器从水位 0 分批扫描不漏行不死循环
	var initialized string
	err := db.QueryRow(`SELECT value FROM schema_meta WHERE key = 'pg_sync_seq_initialized'`).Scan(&initialized)
	if err == sql.ErrNoRows || initialized != "1" {
		tx, txErr := db.Begin()
		if txErr != nil {
			return txErr
		}
		defer func() { _ = tx.Rollback() }()

		if _, execErr := tx.Exec(`
			UPDATE episodes
			SET live_status = CASE WHEN uploaded = 1 THEN 'completed' WHEN scan_status <> 'ok' AND scan_status <> '' THEN 'error' ELSE live_status END,
			    upload_progress = CASE WHEN uploaded = 1 THEN 1 ELSE upload_progress END,
			    failure_stage = CASE WHEN uploaded = 1 THEN '' WHEN scan_status <> 'ok' AND scan_status <> '' AND failure_stage = '' THEN 'scan' ELSE failure_stage END,
			    failure_reason = CASE WHEN uploaded = 1 THEN '' WHEN scan_status <> 'ok' AND scan_status <> '' AND failure_reason = '' THEN COALESCE(NULLIF(scan_error, ''), scan_status) ELSE failure_reason END,
			    sync_seq = rowid
		`); execErr != nil {
			return execErr
		}
		if _, execErr := tx.Exec(`
			UPDATE upload_records
			SET sync_seq = (SELECT COALESCE(MAX(sync_seq), 0) FROM episodes) + rowid
		`); execErr != nil {
			return execErr
		}
		now := time.Now().Format(time.RFC3339)
		if _, execErr := tx.Exec(`
			INSERT INTO schema_meta (key, value, updated_at)
			VALUES ('pg_sync_seq_initialized', '1', ?)
			ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at
		`, now); execErr != nil {
			return execErr
		}
		if commitErr := tx.Commit(); commitErr != nil {
			return commitErr
		}
	} else if err != nil {
		return err
	}

	// 一次性按已有 pg_synced_episode_seq 水位初始化历史记录的 pg_synced/pg_synced_seq，避免升级后误标为待同步
	var syncedColInit string
	err = db.QueryRow(`SELECT value FROM schema_meta WHERE key = 'pg_episode_synced_col_initialized'`).Scan(&syncedColInit)
	if err == sql.ErrNoRows || syncedColInit != "1" {
		var wmRaw string
		var wmUpdatedAt string
		_ = db.QueryRow(`SELECT value, updated_at FROM schema_meta WHERE key = 'pg_synced_episode_seq'`).Scan(&wmRaw, &wmUpdatedAt)
		wm, _ := strconv.ParseInt(strings.TrimSpace(wmRaw), 10, 64)
		now := time.Now().Format(time.RFC3339)
		if strings.TrimSpace(wmUpdatedAt) == "" {
			wmUpdatedAt = now
		}

		tx, txErr := db.Begin()
		if txErr != nil {
			return txErr
		}
		defer func() { _ = tx.Rollback() }()

		if wm > 0 {
			if _, execErr := tx.Exec(`
				UPDATE episodes
				SET pg_synced_seq = CASE WHEN sync_seq <= ? AND pg_synced_seq < sync_seq THEN sync_seq ELSE pg_synced_seq END,
				    pg_synced = CASE WHEN sync_seq <= ? AND sync_seq > 0 THEN 1 ELSE 0 END,
				    pg_synced_at = CASE WHEN sync_seq <= ? AND sync_seq > 0 AND pg_synced_at = '' THEN ? ELSE pg_synced_at END
			`, wm, wm, wm, wmUpdatedAt); execErr != nil {
				return execErr
			}
		}
		if _, execErr := tx.Exec(`
			INSERT INTO schema_meta (key, value, updated_at)
			VALUES ('pg_episode_synced_col_initialized', '1', ?)
			ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at
		`, now); execErr != nil {
			return execErr
		}
		if commitErr := tx.Commit(); commitErr != nil {
			return commitErr
		}
	} else if err != nil {
		return err
	}
	return nil
}

// applyColumnPatches 通过 PRAGMA table_info 检查目标表并无损补齐缺失列
func applyColumnPatches(db *sql.DB, tableName string, specs []columnPatchSpec) error {
	rows, err := db.Query("PRAGMA table_info(" + tableName + ")")
	if err != nil {
		return err
	}
	existing := make(map[string]bool)
	for rows.Next() {
		var (
			cid       int
			name      string
			colType   string
			notNull   int
			dfltValue sql.NullString
			pk        int
		)
		if scanErr := rows.Scan(&cid, &name, &colType, &notNull, &dfltValue, &pk); scanErr != nil {
			_ = rows.Close()
			return scanErr
		}
		existing[name] = true
	}
	if err := rows.Close(); err != nil {
		return err
	}
	for _, spec := range specs {
		if existing[spec.name] {
			continue
		}
		if _, err := db.Exec(spec.ddl); err != nil {
			return err
		}
	}
	return nil
}

// initSyncSeq 读取本地表当前最大 sync_seq 初始化内存原子计数器
func (s *Store) initSyncSeq() error {
	var epMax, recMax int64
	if err := s.db.QueryRow(`SELECT COALESCE(MAX(sync_seq), 0) FROM episodes`).Scan(&epMax); err != nil {
		return err
	}
	if err := s.db.QueryRow(`SELECT COALESCE(MAX(sync_seq), 0) FROM upload_records`).Scan(&recMax); err != nil {
		return err
	}
	s.syncSeq.Store(max(epMax, recMax))
	return nil
}

// ensureUploadSettingsColumns 为既有 v2 数据库无损补齐 upload_settings 新增列
func ensureUploadSettingsColumns(db *sql.DB) error {
	rows, err := db.Query(`PRAGMA table_info(upload_settings)`)
	if err != nil {
		return err
	}
	hasAutoFollow := false
	for rows.Next() {
		var (
			cid       int
			name      string
			colType   string
			notNull   int
			dfltValue sql.NullString
			pk        int
		)
		if scanErr := rows.Scan(&cid, &name, &colType, &notNull, &dfltValue, &pk); scanErr != nil {
			_ = rows.Close()
			return scanErr
		}
		if name == "auto_follow_version" {
			hasAutoFollow = true
		}
	}
	if err := rows.Close(); err != nil {
		return err
	}
	if !hasAutoFollow {
		if _, err := db.Exec(`ALTER TABLE upload_settings ADD COLUMN auto_follow_version INTEGER NOT NULL DEFAULT 0`); err != nil {
			return err
		}
	}
	return nil
}

// backupLegacyDatabaseIfNeeded 检查已有数据库文件是否为当前 v2 Schema；若为旧版且含历史表则备份后重建
func backupLegacyDatabaseIfNeeded(cleanPath string) error {
	info, err := os.Stat(cleanPath)
	if err != nil || info.Size() == 0 {
		return nil
	}

	probeDB, err := sql.Open("sqlite", cleanPath)
	if err != nil {
		return fmt.Errorf("探查已有数据库失败: %w", err)
	}
	var existingTables int
	_ = probeDB.QueryRow(`SELECT COUNT(1) FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'`).Scan(&existingTables)
	var ver string
	verErr := probeDB.QueryRow(`SELECT value FROM schema_meta WHERE key = 'schema_version'`).Scan(&ver)
	_ = probeDB.Close()

	if existingTables == 0 || (verErr == nil && ver == CurrentSchemaVersion) {
		return nil
	}

	bakPath := fmt.Sprintf("%s.bak.%s", cleanPath, time.Now().Format("20060102_150405"))
	if _, err := os.Stat(bakPath); err == nil {
		bakPath = fmt.Sprintf("%s.bak.%s_%d", cleanPath, time.Now().Format("20060102_150405"), time.Now().Nanosecond())
	}
	if err := os.Rename(cleanPath, bakPath); err != nil {
		return fmt.Errorf("备份旧版数据库失败（%s -> %s）: %w", cleanPath, bakPath, err)
	}
	_ = os.Remove(cleanPath + "-wal")
	_ = os.Remove(cleanPath + "-shm")
	log.Printf("检测到旧版 SQLite 表结构，已自动备份至 %s 并按 v%s Schema 重建", bakPath, CurrentSchemaVersion)
	return nil
}

// DB 返回底层只读/测试用 SQLite 连接句柄
func (s *Store) DB() *sql.DB {
	if s == nil {
		return nil
	}
	return s.db
}

// Close 关闭底层 SQLite 连接
func (s *Store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

// Path 返回数据库文件路径
func (s *Store) Path() string {
	if s == nil {
		return ""
	}
	return s.dbPath
}

// CountEpisodes 返回库内已记录的总单条数据条数
func (s *Store) CountEpisodes() (int, error) {
	if s == nil || s.db == nil {
		return 0, nil
	}
	var count int
	err := s.db.QueryRow("SELECT COUNT(1) FROM episodes").Scan(&count)
	return count, err
}

// ListSchedules 查询库内保存的所有排班规则
func (s *Store) ListSchedules() ([]schedule.Rule, error) {
	rows, err := s.db.Query(`
		SELECT id, work_date, operator_code, start_minute, end_minute, start_text, end_text, source, note, updated_at
		FROM schedule_rules
		ORDER BY CASE WHEN work_date = '' THEN 1 ELSE 0 END, work_date DESC, start_minute ASC, operator_code ASC
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var rules []schedule.Rule
	for rows.Next() {
		var r schedule.Rule
		if err := rows.Scan(
			&r.ID, &r.WorkDate, &r.OperatorCode, &r.StartMinute, &r.EndMinute,
			&r.StartText, &r.EndText, &r.Source, &r.Note, &r.UpdatedAt,
		); err != nil {
			return nil, err
		}
		rules = append(rules, r)
	}
	return rules, rows.Err()
}

// ReplaceSchedules 全量替换数据库内保存的排班规则列表
func (s *Store) ReplaceSchedules(rules []schedule.Rule) error {
	now := time.Now().Format(time.RFC3339)
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.Exec("DELETE FROM schedule_rules"); err != nil {
		return err
	}

	stmt, err := tx.Prepare(`
		INSERT INTO schedule_rules (work_date, operator_code, start_minute, end_minute, start_text, end_text, source, note, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
	`)
	if err != nil {
		return err
	}
	defer stmt.Close()

	for _, r := range rules {
		src := strings.TrimSpace(r.Source)
		if src == "" {
			src = "manual"
		}
		if _, err := stmt.Exec(
			strings.TrimSpace(r.WorkDate),
			strings.TrimSpace(r.OperatorCode),
			r.StartMinute,
			r.EndMinute,
			strings.TrimSpace(r.StartText),
			strings.TrimSpace(r.EndText),
			src,
			strings.TrimSpace(r.Note),
			now,
		); err != nil {
			return err
		}
	}

	return tx.Commit()
}

func boolToInt(v bool) int {
	if v {
		return 1
	}
	return 0
}
