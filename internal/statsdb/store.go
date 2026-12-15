package statsdb

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "modernc.org/sqlite"

	"mcap-time/internal/mcap"
	"mcap-time/internal/qcmeta"
	"mcap-time/internal/schedule"
)

const schemaDDL = `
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

-- 单条采集数据主表：以文件夹名 episode_id 作为全局唯一主键，多盘持续增量 Upsert
CREATE TABLE IF NOT EXISTS episodes (
  episode_id TEXT PRIMARY KEY,                -- 数据唯一标识（单条数据文件夹名，如 20261209_095538_942_uuid）
  relative_path TEXT NOT NULL DEFAULT '',     -- 不含盘符的正斜杠相对路径
  source_bucket TEXT NOT NULL DEFAULT '',     -- 数据来源桶（data_original/fail_data/custom）
  task_dir TEXT NOT NULL DEFAULT '',          -- 任务目录名（如 PRT-544_site_001_op02）
  task_code TEXT NOT NULL DEFAULT '',         -- 提取的标准任务编号（如 PRT-544）
  site_code TEXT NOT NULL DEFAULT '',         -- 提取的站点编号（如 site_001）
  dir_operator_suffix TEXT NOT NULL DEFAULT '', -- 任务目录名末尾人员后缀（如 op02）
  operate_time TEXT NOT NULL DEFAULT '',      -- 本地操作时间（YYYY-MM-DD HH:MM:SS.mmm）
  operate_unix_ns INTEGER NOT NULL DEFAULT 0, -- 操作时间 Unix 纳秒时间戳
  operate_date TEXT NOT NULL DEFAULT '',      -- 操作日期（YYYY-MM-DD）
  operate_time_source TEXT NOT NULL DEFAULT '', -- 操作时间来源（folder_name/mcap_first_frame/mcap_global_start/qc_record/unknown）
  operator_code TEXT NOT NULL DEFAULT '',     -- 最终归属采集人员编号（如 op01/未分配）
  operator_source TEXT NOT NULL DEFAULT '',   -- 人员归属来源（disk_schedule/db_schedule/dir_suffix/unassigned）
  matched_schedule_rule TEXT NOT NULL DEFAULT '', -- 命中的排班规则描述快照
  schedule_warning TEXT NOT NULL DEFAULT '',  -- 排班时间范围未覆盖告警提示
  scan_status TEXT NOT NULL DEFAULT '',       -- MCAP 扫描状态（ok/missing_fin/multi_fin/invalid_mcap/no_video_topic）
  scan_error TEXT NOT NULL DEFAULT '',        -- MCAP 扫描异常说明
  fin_files_json TEXT NOT NULL DEFAULT '[]',  -- 目录内 FIN.mcap 文件名列表（JSON 数组）
  primary_fin_file TEXT NOT NULL DEFAULT '',  -- 主 FIN.mcap 文件名（用于缓存校验）
  fin_file_size INTEGER NOT NULL DEFAULT 0,   -- FIN.mcap 文件总大小（字节）
  fin_mtime_ns INTEGER NOT NULL DEFAULT 0,    -- 主 FIN.mcap 修改时间（Unix 纳秒）
  primary_topic TEXT NOT NULL DEFAULT '',     -- 主视频 Topic 名称
  primary_duration_ns INTEGER NOT NULL DEFAULT 0, -- 主视频 Topic 精确时长（纳秒，人员统计唯一汇总口径）
  primary_frame_count INTEGER NOT NULL DEFAULT 0, -- 主视频 Topic 总帧数
  global_start_ns INTEGER NOT NULL DEFAULT 0, -- MCAP 全局消息最小时间戳（纳秒）
  global_end_ns INTEGER NOT NULL DEFAULT 0,   -- MCAP 全局消息最大时间戳（纳秒）
  global_duration_ns INTEGER NOT NULL DEFAULT 0, -- MCAP 全局采集时长（纳秒）
  total_messages INTEGER NOT NULL DEFAULT 0,  -- MCAP 总消息数
  video_topic_count INTEGER NOT NULL DEFAULT 0, -- 识别到的视频 Topic 总数
  qc_status TEXT NOT NULL DEFAULT 'pending',  -- 质检状态（pass=合格/fail=不合格/pending=待质检）
  qc_status_source TEXT NOT NULL DEFAULT '',  -- 质检状态判定来源（fail_dir+.qc_fail/.qc_fail/.qc_pass/qc_record/default_pending）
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
  qc_incomplete_fields_json TEXT NOT NULL DEFAULT '', -- qc_record 未填完整字段列表（JSON）
  qc_selected_items_json TEXT NOT NULL DEFAULT '', -- qc_record 选定物品列表（JSON）
  qc_record_raw TEXT NOT NULL DEFAULT '',     -- qc_record.json 原始文本
  meta_task_id TEXT NOT NULL DEFAULT '',      -- meta.json 中的任务 ID
  task_name TEXT NOT NULL DEFAULT '',         -- 任务名称
  task_instruction TEXT NOT NULL DEFAULT '',  -- 任务操作指引说明
  task_variation TEXT NOT NULL DEFAULT '',    -- 任务变体描述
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
  collection_items_json TEXT NOT NULL DEFAULT '', -- meta.json 采集物品列表（JSON）
  versions_json TEXT NOT NULL DEFAULT '',     -- meta.json 采集工具版本信息（JSON）
  meta_json_raw TEXT NOT NULL DEFAULT '',     -- meta.json 原始文本
  upload_status TEXT NOT NULL DEFAULT '',     -- .qc_upload.json 上传状态
  upload_id TEXT NOT NULL DEFAULT '',         -- 云端上传任务 ID
  upload_prefix TEXT NOT NULL DEFAULT '',     -- OSS 对象存储路径前缀
  upload_completed_at TEXT NOT NULL DEFAULT '', -- 上传完成时间（ISO8601）
  upload_final_file TEXT NOT NULL DEFAULT '', -- 上传回执校验的主 FIN 文件名
  upload_final_size INTEGER NOT NULL DEFAULT 0, -- 上传回执校验的文件字节数
  upload_record_sha256 TEXT NOT NULL DEFAULT '', -- 上传回执校验的 qc_record.json SHA256
  upload_receipt_raw TEXT NOT NULL DEFAULT '', -- .qc_upload.json 原始文本
  metadata_parse_error TEXT NOT NULL DEFAULT '', -- 质检或元数据 JSON 解析异常信息
  last_scan_run_id INTEGER NOT NULL DEFAULT 0, -- 最近一次写入/更新的扫描批次 ID
  first_seen_at TEXT NOT NULL,                -- 首次扫描入库时间（RFC3339）
  last_seen_at TEXT NOT NULL                  -- 最近一次扫描更新时间（RFC3339）
);

CREATE INDEX IF NOT EXISTS idx_episodes_operator ON episodes(operator_code);
CREATE INDEX IF NOT EXISTS idx_episodes_operate_date ON episodes(operate_date);
CREATE INDEX IF NOT EXISTS idx_episodes_qc_status ON episodes(qc_status);
CREATE INDEX IF NOT EXISTS idx_episodes_task_dir ON episodes(task_dir);
CREATE INDEX IF NOT EXISTS idx_episodes_task_code ON episodes(task_code);
CREATE INDEX IF NOT EXISTS idx_episodes_uploaded ON episodes(uploaded);

-- 单条数据视频 Topic 明细表：记录每条数据内部所有视频通道的精确时长与帧数
CREATE TABLE IF NOT EXISTS episode_video_topics (
  episode_id TEXT NOT NULL,                   -- 所属数据唯一标识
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
`

// Store 封装 SQLite 数据库连接及人员时长统计持久化操作
type Store struct {
	db     *sql.DB // SQLite 数据库连接
	dbPath string  // 数据库文件路径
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
	Uploaded      string // 上传状态（all/yes/no）
	Keyword       string // 关键字（匹配 episode_id / task_dir / task_name / inspector_username）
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

// FilterOptions 描述人员统计页各筛选下拉框的可选项
type FilterOptions struct {
	Operators []string `json:"operators"` // 已有人员编号列表
	Tasks     []string `json:"tasks"`     // 已有任务号列表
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
	PrimaryTopic      string `json:"primaryTopic"`      // 主视频 Topic
	PrimaryDurationNS int64  `json:"primaryDurationNs"` // 主视频时长（纳秒）
	PrimaryFrameCount int64  `json:"primaryFrameCount"` // 主视频帧数
	FinFileSize       int64  `json:"finFileSize"`       // FIN.mcap 大小
	InspectorUsername string `json:"inspectorUsername"` // 质检员账号
	ScheduleWarning   string `json:"scheduleWarning"`   // 排班时间范围未覆盖告警
	LastSeenAt        string `json:"lastSeenAt"`        // 最近入库时间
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
	UploadCompletedAt      string                  `json:"uploadCompletedAt"`      // 上传完成时间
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

// Open 打开或创建 SQLite 数据库并初始化全部表结构与索引
func Open(dbPath string) (*Store, error) {
	cleanPath := filepath.Clean(strings.TrimSpace(dbPath))
	if cleanPath == "" || cleanPath == "." {
		return nil, fmt.Errorf("数据库路径不能为空")
	}
	if dir := filepath.Dir(cleanPath); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("创建数据库目录失败: %w", err)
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
	if err := ensureEpisodeColumns(db); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("升级数据库表结构失败: %w", err)
	}

	return &Store{db: db, dbPath: cleanPath}, nil
}

// ensureEpisodeColumns 幂等补齐已有数据库中可能缺失的新列
func ensureEpisodeColumns(db *sql.DB) error {
	rows, err := db.Query("PRAGMA table_info(episodes)")
	if err != nil {
		return err
	}
	defer rows.Close()

	hasScheduleWarning := false
	for rows.Next() {
		var cid, notNull, pk int
		var name, colType string
		var dflt sql.NullString
		if scanErr := rows.Scan(&cid, &name, &colType, &notNull, &dflt, &pk); scanErr != nil {
			return scanErr
		}
		if name == "schedule_warning" {
			hasScheduleWarning = true
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if !hasScheduleWarning {
		if _, execErr := db.Exec(`ALTER TABLE episodes ADD COLUMN schedule_warning TEXT NOT NULL DEFAULT ''`); execErr != nil {
			return execErr
		}
	}
	return nil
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
