package uploader

import (
	"encoding/json"
	"time"
)

const (
	// DefaultCloudAPIURL 默认云端服务地址
	DefaultCloudAPIURL = "http://8.141.26.175"
	// ClientVersion 上报给云端的默认兼容客户端版本号
	ClientVersion = "1.2.24"

	// PublicOSSEndpoint 阿里云北京 OSS 公网端点
	PublicOSSEndpoint = "oss-cn-beijing.aliyuncs.com"
	// InternalOSSEndpoint 阿里云北京 OSS 内网端点
	InternalOSSEndpoint = "oss-cn-beijing-internal.aliyuncs.com"
	// InternalProbeTTL OSS 内网端点可达性探测缓存时长（对齐 1.2.18）
	InternalProbeTTL = 60 * time.Second
	// InternalRetryDelay OSS 内网端点探测或传输失败后的回退冷却时长（对齐 1.2.18）
	InternalRetryDelay = 10 * time.Minute

	// AllowedBucket 云端授权允许的目标 OSS Bucket
	AllowedBucket = "prt-embodied-data"
	// AllowedRegion 云端授权允许的目标 OSS Region
	AllowedRegion = "cn-beijing"

	// DefaultUploadConcurrency 默认同时上传的数据包数量
	DefaultUploadConcurrency = 4
	// MaxUploadConcurrency 允许配置的最大同时上传数据包数量
	MaxUploadConcurrency = 6
	// MaxPartParallel 单文件分片并发硬上限（单包最高 12 路，多包按总流数预算自动平摊）
	MaxPartParallel = 12
	// TargetTotalPartStreams 多包并发时的总分片流预算上限（避免连接过度膨胀引发拥塞与尾片拖慢）
	TargetTotalPartStreams = 32
	// DefaultPartSize 标准分片大小（8 MiB，仅超大文件逼近 OSS 10000 分片上限时自动抬升）
	DefaultPartSize int64 = 8 * 1024 * 1024
	// MultipartThreshold 触发分片上传的文件大小阈值（16 MiB）
	MultipartThreshold int64 = 16 * 1024 * 1024
	// OSSReadWriteTimeout OSS SDK 客户端层与响应头读写超时（90s，对齐原版 --read-timeout 90）
	OSSReadWriteTimeout = 90 * time.Second
	// SocketReadTimeout 单条 OSS 连接空闲读超时（与 OSSReadWriteTimeout 保持 90s 一致，大于 IdleConnTimeout 60s 避免池内复用连接误断）
	SocketReadTimeout = OSSReadWriteTimeout
	// SocketWriteTimeout 单条 OSS 连接空闲写超时（防单分片写卡死拖慢整包）
	SocketWriteTimeout = 30 * time.Second
	// StallTimeout 单文件无真实字节进展看门狗超时（接入流式进度后可快速识别真卡死）
	StallTimeout = 60 * time.Second
	// ProgressReportInterval 业务云端 /api/uploads/progress 同状态静默上报节流间隔
	ProgressReportInterval = 15 * time.Second
	// LeaseNetworkGrace 仅因控制面网络超时触发租约过期时，允许在途 OSS 传输不断流的宽限时长
	LeaseNetworkGrace = 120 * time.Second
)

// UploadSettings 描述上传模块的持久化设置
type UploadSettings struct {
	APIURL              string  `json:"apiUrl"`                  // 云端接口根地址
	ClientVersion       string  `json:"clientVersion,omitempty"` // 上报云端的兼容客户端版本号（默认 1.2.24）
	AutoFollowVersion   bool    `json:"autoFollowVersion"`       // 是否自动跟随云端策略版本号（小版本更新免手动改）
	UseInternalEndpoint bool    `json:"useInternalEndpoint"`     // 是否使用 OSS 内网端点
	Concurrency         int     `json:"concurrency"`             // 同时上传的数据包数（1..6）
	NetWaitMinutes      float64 `json:"netWaitMinutes"`          // 断网等待恢复上限（分钟，0 表示不等待）
}

// ActualUploadCompletedInfo 描述单条数据实际上传经 /complete 确认后的统计直入库信息
type ActualUploadCompletedInfo struct {
	EpisodeID        string        // 数据文件夹名（uuid）
	SourceID         string        // 归一化来源 ID（task/uuid）
	Directory        string        // 数据目录绝对路径
	TaskDir          string        // 任务目录名
	PrimaryFinFile   string        // 主 FIN.mcap 文件名
	FinFileSize      int64         // 主 FIN.mcap 大小（字节）
	FinMtimeNS       int64         // 主 FIN.mcap 修改时间（Unix 纳秒）
	GlobalStartNS    uint64        // FIN.mcap 起始时间戳（纳秒）
	GlobalEndNS      uint64        // FIN.mcap 结束时间戳（纳秒）
	GlobalDurationNS uint64        // FIN.mcap 全局时长（纳秒）
	MetaJSONRaw      string        // meta.json 原文
	QCRecordRaw      string        // qc_record.json 原文
	FinFiles         []string      // FIN.mcap 文件名列表
	Receipt          UploadReceipt // .qc_upload.json 回执详情
}

// BatchCompletedTaskDir 描述本批次 OSS 上传完成的单个任务子目录及同目录下尚未上传的排除条目
type BatchCompletedTaskDir struct {
	TaskDirPath    string   // 任务目录绝对路径（如 E:\data_original\PRT-584_site_006_op11）
	TaskDirName    string   // 任务目录名称
	UploadedCount  int      // 本批次该任务目录下完成 OSS 上传的条目数
	ExcludeSubdirs []string // 该任务目录下仍未完成 OSS 上传的条目子目录名（待质检/不合格/失败）
}

// BatchCompletedInfo 描述当前一批 OSS 上传队列全部结束后的汇总回调载荷
type BatchCompletedInfo struct {
	CompletedEpisodes int                     // 本批次实际上传完成的条目总数
	FailedEpisodes    int                     // 本批次终态失败条目总数
	TaskDirs          []BatchCompletedTaskDir // 已完成上传的任务子目录列表（已按路径去重排序）
}

// ManualReviewedInfo 描述单条数据手动质检（合格/不合格/撤销）后的统计同步信息
type ManualReviewedInfo struct {
	EpisodeID        string   // 数据文件夹名（uuid）
	SourceID         string   // 归一化来源 ID（task/uuid）
	Directory        string   // 变更后的数据目录绝对路径（不合格时已位于 fail_data）
	TaskDir          string   // 任务目录名
	QCStatus         string   // 变更后的质检状态（pass / fail / pending）
	PrimaryFinFile   string   // 主 FIN.mcap 文件名
	FinFileSize      int64    // 主 FIN.mcap 大小（字节）
	FinMtimeNS       int64    // 主 FIN.mcap 修改时间（Unix 纳秒）
	GlobalStartNS    uint64   // FIN.mcap 起始时间戳（纳秒）
	GlobalEndNS      uint64   // FIN.mcap 结束时间戳（纳秒）
	GlobalDurationNS uint64   // FIN.mcap 全局时长（纳秒）
	MetaJSONRaw      string   // meta.json 原文
	QCRecordRaw      string   // qc_record.json 原文
	FinFiles         []string // FIN.mcap 文件名列表
}

// CloudAccountBrief 描述当前客户端登录的云端上传账号摘要（供云端 PG 节点心跳使用）
type CloudAccountBrief struct {
	UserID       string // 云端用户 ID
	Username     string // 登录用户名
	Supplier     string // 所属供应商全称
	SupplierAbbr string // 所属供应商缩写
}

// LiveTransferItem 描述单条正在传输数据包的实时进度与速度（供云端 PG 刷新在途状态使用）
type LiveTransferItem struct {
	EpisodeID           string  // 数据文件夹名（uuid）
	Status              string  // preparing|uploading|verifying
	Progress            float64 // 0..1 进度
	TransferredBytes    int64   // 已传输字节数
	TotalBytes          int64   // 总字节数
	SpeedBytesPerSecond float64 // 单包实时速率（B/s）
	CurrentFile         string  // 当前传输文件相对路径
}

// LiveTransferReport 描述上传管理器当前账号、总速率与在途数据包快照
type LiveTransferReport struct {
	Account       CloudAccountBrief  // 当前登录账号摘要
	ActiveUploads int                // 在途活跃包数
	QueuedUploads int                // 排队等待包数
	TotalSpeedBPS float64            // 全局 5 秒滑窗总速率（B/s）
	Items         []LiveTransferItem // 在途数据包明细
}

// CloudSupplier 描述云端供应商选项
type CloudSupplier struct {
	Name string `json:"name"` // 供应商全称
	Abbr string `json:"abbr"` // 供应商简称/目录前缀
}

// CloudUser 描述云端账号信息
type CloudUser struct {
	ID                       string  `json:"id"`                                 // 用户唯一 ID
	Username                 string  `json:"username"`                           // 登录账号名
	Supplier                 string  `json:"supplier"`                           // 所属供应商名称
	SupplierAbbr             string  `json:"supplierAbbr,omitempty"`             // 供应商缩写
	PasswordSet              bool    `json:"passwordSet,omitempty"`              // 是否已设置密码
	TotalPassDurationSeconds float64 `json:"totalPassDurationSeconds,omitempty"` // 云端累计合格时长（秒）
}

// CloudTask 描述云端标准采集任务条目
type CloudTask struct {
	ID                 string `json:"id"`                           // 标准任务 ID（如 PRT-544）
	TaskID             string `json:"taskId,omitempty"`             // 兼容字段 taskId
	Name               string `json:"name,omitempty"`               // 任务名称
	TaskName           string `json:"taskName,omitempty"`           // 兼容字段 taskName
	Instruction        string `json:"instruction,omitempty"`        // 任务操作指引
	TaskInstruction    string `json:"taskInstruction,omitempty"`    // 兼容字段 taskInstruction
	TaskInstructionAlt string `json:"task_instruction,omitempty"`   // 兼容蛇形字段 task_instruction
	Description        string `json:"description,omitempty"`        // 兼容字段 description
	SceneName          string `json:"sceneName,omitempty"`          // 场景名称
	SceneNameAlt       string `json:"scene_name,omitempty"`         // 兼容蛇形字段 scene_name
	SuggestedDuration  string `json:"suggestedDuration,omitempty"`  // 建议时长
	ReviewStatus       string `json:"reviewStatus,omitempty"`       // 审核状态
	ReviewNotes        string `json:"reviewNotes,omitempty"`        // 审核意见
	TaskListVersion    string `json:"taskListVersion,omitempty"`    // 任务清单版本
}

// CloudTaskStandard 描述向质检前端展示的云端任务标准提示（对齐 exe 头部「云端任务清单」）
type CloudTaskStandard struct {
	ID                string `json:"id"`
	Name              string `json:"name,omitempty"`
	Instruction       string `json:"instruction,omitempty"`
	SceneName         string `json:"sceneName,omitempty"`
	SuggestedDuration string `json:"suggestedDuration,omitempty"`
	ReviewStatus      string `json:"reviewStatus,omitempty"`
	ReviewNotes       string `json:"reviewNotes,omitempty"`
}

// CloudTaskHintsResponse 描述 GET /api/upload/tasks 返回的当前目录云端任务标准映射及可选的任务编号查询结果
type CloudTaskHintsResponse struct {
	LoggedIn   bool                         `json:"loggedIn"`
	TasksCount int                          `json:"tasksCount"`
	ByTaskDir  map[string]CloudTaskStandard `json:"byTaskDir"`
	Query      string                       `json:"query,omitempty"`
	Tasks      []CloudTaskStandard          `json:"tasks,omitempty"`
}

// TaskDirNameIssue 描述不符合严格命名规范（PRT-数字_site_数字_op数字）的任务目录提示
type TaskDirNameIssue struct {
	TaskDir       string `json:"taskDir"`                 // 原始任务目录名
	Root          string `json:"root,omitempty"`          // 所属采集根目录绝对路径
	Directory     string `json:"directory,omitempty"`     // 任务目录绝对路径（便于一键打开目录改名）
	Reason        string `json:"reason"`                  // 不符合严格规范的具体原因
	Suggested     string `json:"suggested,omitempty"`     // 建议修改后的标准目录名
	TotalCount    int    `json:"totalCount"`              // 该任务目录下总数据条数
	PendingCount  int    `json:"pendingCount"`            // 该任务目录下待质检条数
	UploadedCount int    `json:"uploadedCount,omitempty"` // 该任务目录下已上传条数
}

// CloudItem 描述云端已登记采集物品
type CloudItem struct {
	ID            string `json:"id"`                      // 物品 ID
	Code          string `json:"code"`                    // 物品编号
	Name          string `json:"name"`                    // 物品名称
	Specification string `json:"specification,omitempty"` // 规格描述
}

// CloudStatistics 描述云端返回的统计摘要
type CloudStatistics struct {
	TotalPassDurationSeconds float64 `json:"totalPassDurationSeconds"` // 云端累计合格时长（秒）
	TotalUploadedCount       int     `json:"totalUploadedCount,omitempty"`
}

// CloudRelease 描述云端版本发布信息
type CloudRelease struct {
	Version string `json:"version"` // 最新版本号
	URL     string `json:"url,omitempty"`
}

// CloudPolicy 描述 /api/policy 返回的客户端准入与运行策略
type CloudPolicy struct {
	Locked              bool             `json:"locked"`                        // 是否锁定客户端
	Reason              string           `json:"reason,omitempty"`              // 锁定原因代码
	RequiredVersion     string           `json:"requiredVersion,omitempty"`     // 最低要求版本
	MinimumVersion      string           `json:"minimumVersion,omitempty"`      // 兼容旧字段最低版本
	LatestVersion       string           `json:"latestVersion,omitempty"`       // 最新版本号
	LeaseSeconds        float64          `json:"leaseSeconds,omitempty"`        // 租约有效期（秒）
	AutomaticAcceptance bool             `json:"automaticAcceptance,omitempty"` // 是否开启自动验收
	Suppliers           []CloudSupplier  `json:"suppliers,omitempty"`           // 可选供应商列表
	Release             *CloudRelease    `json:"release,omitempty"`             // 发布信息
	Statistics          *CloudStatistics `json:"statistics,omitempty"`          // 累计统计
}

// CloudStateSnapshot 描述向前端展示的云端连接与账号状态快照
type CloudStateSnapshot struct {
	Configured        bool             `json:"configured"`                  // 是否配置云端地址
	APIURL            string           `json:"apiUrl"`                      // 云端地址
	Online            bool             `json:"online"`                      // 云端是否连通
	LoggedIn          bool             `json:"loggedIn"`                    // 是否已登录
	Locked            bool             `json:"locked"`                      // 是否处于锁定状态
	HardLocked        bool             `json:"hardLocked,omitempty"`        // 是否为硬锁定（401/426/设备停用/登出或宽限期届满，需立即中止在途传输）
	LeaseGraceExpired bool             `json:"leaseGraceExpired,omitempty"` // 是否因网络抖动租约软锁超出宽限期而升级为硬锁定
	LockReason        string           `json:"lockReason"`                  // 锁定原因说明
	ConnectionWarning string           `json:"connectionWarning,omitempty"` // 连接告警
	SyncError         string           `json:"syncError,omitempty"`         // 质检同步异常汇总
	AppVersion        string           `json:"appVersion"`                  // 客户端兼容版本
	Session           *CloudUser       `json:"session"`                     // 当前登录用户信息
	Policy            *CloudPolicy     `json:"policy"`                      // 最新策略
	Statistics        *CloudStatistics `json:"statistics"`                  // 云端累计统计
	TasksCount        int              `json:"tasksCount"`                  // 云端任务数
	ItemsCount        int              `json:"itemsCount"`                  // 云端物品数
	PendingReviews    int              `json:"pendingReviews"`              // 待同步质检记录数
	ReviewFailures    int              `json:"reviewFailures"`              // 质检同步失败数
}

// RecordingIdentity 描述用于校验上传一致性的录制指纹（对齐 .qc_upload.json）
type RecordingIdentity struct {
	FinalFile    string  `json:"finalFile"`    // 相对数据目录的主 FIN 文件路径
	Size         int64   `json:"size"`         // 主 FIN 文件字节数
	MtimeMs      float64 `json:"mtimeMs"`      // 主 FIN 修改时间毫秒值
	RecordSHA256 *string `json:"recordSha256"` // qc_record.json 的 SHA-256（不存在时为 null）
}

// UploadReceipt 描述写入数据目录的 .qc_upload.json 上传完成回执
type UploadReceipt struct {
	Status      string            `json:"status"`      // 固定为 complete
	UploadID    string            `json:"uploadId"`    // 云端上传任务 ID
	Prefix      string            `json:"prefix"`      // OSS 目标前缀
	CompletedAt string            `json:"completedAt"` // 完成时间 ISO8601
	Identity    RecordingIdentity `json:"identity"`    // 录制文件身份指纹
}

// UploadConfirmation 描述上传完成确认所需的字段
type UploadConfirmation struct {
	UploadID    string `json:"uploadId"`    // 云端上传任务 ID
	Prefix      string `json:"prefix"`      // OSS 目标前缀
	CompletedAt string `json:"completedAt"` // 完成时间 ISO8601
	Persisted   bool   `json:"persisted"`   // 是否已由本地写入过回执
}

// ManifestEntry 描述上传清单中的单个文件信息
type ManifestEntry struct {
	Path   string `json:"path"`   // 相对数据目录的正斜杠路径
	Size   int64  `json:"size"`   // 文件字节数
	SHA256 string `json:"sha256"` // 文件内容 SHA-256 十六进制小写
}

// RecordingTiming 描述从 MCAP 或 qc_record 提取的采集时间范围
type RecordingTiming struct {
	StartTimeNs     string  `json:"startTimeNs"`     // 开始时间戳（纳秒字符串）
	EndTimeNs       string  `json:"endTimeNs"`       // 结束时间戳（纳秒字符串）
	StartTimeUnix   string  `json:"startTimeUnix"`   // 开始时间秒字符串（秒.9位纳秒）
	EndTimeUnix     string  `json:"endTimeUnix"`     // 结束时间秒字符串（秒.9位纳秒）
	DurationSeconds float64 `json:"durationSeconds"` // 采集时长（秒）
	Source          string  `json:"source"`          // 时间来源（statistics/chunk-index/data-records/mcap）
}

// EpisodeRow 描述上传列表中的单条采集数据目录（仅序列化前端展示与操作所需字段）
type EpisodeRow struct {
	ID                string  `json:"id"`                        // 两级相对标识 task/uuid（正斜杠）
	Root              string  `json:"root,omitempty"`            // 所属上传采集根目录绝对路径
	Task              string  `json:"-"`                         // 任务目录名（后端内部使用）
	UUID              string  `json:"-"`                         // 单条数据目录名（后端内部使用）
	RelativeDirectory string  `json:"-"`                         // 相对扫描根目录路径（后端内部使用）
	Directory         string  `json:"directory"`                 // 数据目录绝对路径
	FileName          string  `json:"fileName"`                  // 主 FIN 文件名
	RelativeFile      string  `json:"-"`                         // 相对根目录的 FIN 路径（后端内部使用）
	File              string  `json:"-"`                         // 主 FIN 绝对路径（后端内部使用）
	Size              int64   `json:"size"`                      // 数据包待上传文件总字节数（含 FIN.mcap 等有效文件，排除 SYNC.mcap 等非 FIN 文件）
	MtimeMs           float64 `json:"-"`                         // 主 FIN 修改时间毫秒值（后端内部使用）
	Status            string  `json:"status"`                    // 质检状态（pass/fail/pending）
	Uploaded            bool    `json:"uploaded,omitempty"`            // 是否已存在有效上传回执
	PGSynced            bool    `json:"pgSynced,omitempty"`            // 是否已同步至云端 PostgreSQL（来自本地 SQLite episodes.pg_synced）
	PGSyncedAt          string  `json:"pgSyncedAt,omitempty"`          // 最近一次同步至云端 PostgreSQL 的时间（RFC3339）
	DurationSeconds     float64 `json:"durationSeconds,omitempty"`     // 采集时长（秒）
	InspectionStartedAt string  `json:"inspectionStartedAt,omitempty"` // 质检开始时间（ISO8601，来自 qc_record.json）
	InspectionEndedAt   string  `json:"inspectionEndedAt,omitempty"`   // 质检结束时间（ISO8601，来自 qc_record.json）
	StartTimeUnix       string  `json:"-"`                             // 开始时间字符串（后端内部使用）
	EndTimeUnix         string  `json:"-"`                             // 结束时间字符串（后端内部使用）
	Error               string  `json:"error,omitempty"`               // 目录/文件错误提示
}

// UploadTaskState 描述单条数据当前的上传任务状态
type UploadTaskState struct {
	ID                  string  `json:"id"`                            // 条目两级 ID（task/uuid）
	UUID                string  `json:"uuid,omitempty"`                // 数据 UUID（兼容 cloud-state.json 迁移）
	Status              string  `json:"status"`                        // queued|preparing|uploading|verifying|completed|paused|error|cancelled
	UploadID            string  `json:"uploadId,omitempty"`            // 云端授权 ID
	Prefix              string  `json:"prefix,omitempty"`              // OSS 目标前缀
	Progress            float64 `json:"progress,omitempty"`            // 0..1 实时进度
	TransferredBytes    int64   `json:"transferredBytes,omitempty"`    // 已传输（含续传跳过）字节数
	TotalBytes          int64   `json:"totalBytes,omitempty"`          // 数据包总字节数
	SpeedBytesPerSecond float64 `json:"speedBytesPerSecond,omitempty"` // 单包滑窗速率（B/s）
	CurrentFile         string  `json:"currentFile,omitempty"`         // 当前正在传输的相对文件
	PartSize            int64   `json:"partSize,omitempty"`            // 当前文件分片大小
	PartCount           int     `json:"partCount,omitempty"`           // 当前文件分片数
	PartParallel        int     `json:"partParallel,omitempty"`        // 当前文件分片并发
	Error               string  `json:"error,omitempty"`               // 最近错误信息
	RecoveryNote        string  `json:"recoveryNote,omitempty"`        // 云端恢复提示
	RetryAtUnixMs       int64   `json:"retryAtUnixMs,omitempty"`       // 下次自动重试时间戳（毫秒）
	RetryCount          int     `json:"retryCount,omitempty"`          // 连续自动重试次数（用于 30s→5min 指数退避）
	ManualRetryOnly     bool    `json:"manualRetryOnly,omitempty"`     // 是否为需人工修正的确定性错误（禁止自动定时重试）
	CompletedAt         string  `json:"completedAt,omitempty"`         // 完成时间
	UpdatedAt           string  `json:"updatedAt,omitempty"`           // 最近状态更新时间
}

// ActiveTaskProgress 描述单条活跃上传任务的轻量实时进度（用于高频 SSE event: progress）
type ActiveTaskProgress struct {
	ID                  string  `json:"id"`                            // 条目两级 ID（task/uuid）
	Status              string  `json:"status"`                        // preparing|uploading|verifying
	Progress            float64 `json:"progress,omitempty"`            // 0..1 实时进度
	TransferredBytes    int64   `json:"transferredBytes,omitempty"`    // 已传输字节数
	TotalBytes          int64   `json:"totalBytes,omitempty"`          // 数据包总字节数
	SpeedBytesPerSecond float64 `json:"speedBytesPerSecond,omitempty"` // 单包滑窗速率（B/s）
	CurrentFile         string  `json:"currentFile,omitempty"`         // 当前正在传输的相对文件
}

// 上传暂停模式常量
const (
	PauseModeImmediate   = "immediate"    // 立即中止在途上传并保留续传断点
	PauseModeAfterActive = "after_active" // 停止派发新任务，等待当前正在上传中的任务结束后自动暂停
)

// EjectDiskResult 描述已挂载目录一键安全退出（卸载物理磁盘）的结果
type EjectDiskResult struct {
	State        LiveStateSnapshot `json:"state"`                  // 最新实时状态快照
	DiskLabel    string            `json:"diskLabel,omitempty"`    // 被安全退出的磁盘标签（如 E: / DISK1）
	EjectedDisks []string          `json:"ejectedDisks,omitempty"` // 本次安全退出的磁盘标签列表
	EjectedRoots []string          `json:"ejectedRoots,omitempty"` // 本次一并移除的已挂载目录列表
	Offline      bool              `json:"offline,omitempty"`      // 磁盘在退出前是否已处于离线状态
	Message      string            `json:"message,omitempty"`      // 人类可读的结果提示
}

// LiveProgressSnapshot 描述高频 SSE（event: progress）推送的轻量进度快照
type LiveProgressSnapshot struct {
	Summary       UploadSummaryStats   `json:"summary"`                 // KPI 与总进度汇总
	ActiveTasks   []ActiveTaskProgress `json:"activeTasks,omitempty"`   // 仅当前活跃任务进度
	Paused        bool                 `json:"paused"`                  // 是否手动全局暂停
	PauseDraining bool                 `json:"pauseDraining,omitempty"` // 是否正等待在途上传结束后自动暂停
	ScanProgress  *UploadScanProgress  `json:"scanProgress,omitempty"`  // 目录扫描实时进度
}

// LivePatchSnapshot 描述单条状态跃迁（event: patch）推送的轻量增量补丁
type LivePatchSnapshot struct {
	Summary        UploadSummaryStats `json:"summary"`                  // 最新 KPI 与总进度汇总
	Episodes       []EpisodeRow       `json:"episodes,omitempty"`       // 本轮发生原地变更的完整条目列表
	Tasks          []UploadTaskState  `json:"tasks,omitempty"`          // 本轮发生持久状态跃迁的完整任务列表
	RemovedTaskIDs []string           `json:"removedTaskIds,omitempty"` // 本轮被清理/移除的上传任务 ID 列表
	Paused         bool               `json:"paused"`                   // 是否手动全局暂停
	PauseDraining  bool               `json:"pauseDraining,omitempty"`  // 是否正等待在途上传结束后自动暂停
}

// UploadSummaryStats 描述上传面板顶部 KPI 汇总与总进度
type UploadSummaryStats struct {
	TotalCount              int     `json:"totalCount"`              // 扫描到的总条目数
	PassCount               int     `json:"passCount"`               // 合格条目数
	FailCount               int     `json:"failCount"`               // 不合格条目数
	PendingCount            int     `json:"pendingCount"`            // 待质检条目数
	UploadedCount           int     `json:"uploadedCount"`           // 已完成上传条目数
	QueuedCount             int     `json:"queuedCount"`             // 等待中条目数
	ActiveCount             int     `json:"activeCount"`             // 正在处理/上传条目数
	RetryingCount           int     `json:"retryingCount"`           // 暂停或失败重试中条目数
	ActiveFileSlots         int     `json:"activeFileSlots"`         // 当前正在并发上传的文件槽数
	FileSlotLimit           int     `json:"fileSlotLimit"`           // 当前全局文件并发槽上限
	PassDurationSeconds     float64 `json:"passDurationSeconds"`     // 磁盘合格总时长（秒）
	UploadedDurationSeconds float64 `json:"uploadedDurationSeconds"` // 磁盘已上传合格时长（秒）
	PendingUploadDuration   float64 `json:"pendingUploadDuration"`   // 磁盘待上传合格时长（秒）
	LiveProgress            float64 `json:"liveProgress"`            // 实时传输总进度（0..1）
	TransferredBytes        int64   `json:"transferredBytes"`        // 当前批次已传输字节（含正在传和已完成）
	TotalBatchBytes         int64   `json:"totalBatchBytes"`         // 当前批次估算总字节
	RemainingBytes          int64   `json:"remainingBytes"`          // 当前待上传剩余总字节
	SpeedBytesPerSecond     float64 `json:"speedBytesPerSecond"`     // 全局实测上传速率（B/s）
	SpeedMbps               float64 `json:"speedMbps"`               // 全局实测上传速率（Mbps）
	ETASeconds              float64 `json:"etaSeconds"`              // 预估总剩余秒数（<=0 表示未知）
	ETAFinishUnixMs         int64   `json:"etaFinishUnixMs,omitempty"` // 预估全部完成时间戳（Unix 毫秒，<=0 表示未知）
	PartSummary             string  `json:"partSummary"`             // 活跃分片参数摘要
	NetworkWaitNotice       string  `json:"networkWaitNotice"`       // 断网等待恢复提示
}

// UploadDirectorySummary 描述已挂载的单个上传采集根目录状态与跨盘去重统计
type UploadDirectorySummary struct {
	Path       string `json:"path"`                 // 规范化后的采集根目录绝对路径
	Name       string `json:"name"`                 // 区分展示名称（多盘同名时自动附加盘符或上级目录）
	DiskKey    string `json:"diskKey,omitempty"`    // 所属挂载磁盘归一化分组键（Windows 盘符 / Unix 设备号）
	DiskLabel  string `json:"diskLabel,omitempty"`  // 所属挂载磁盘展示标签（如 E: / disk1）
	Scanning   bool   `json:"scanning,omitempty"`   // 该目录是否仍在扫描中
	Error      string `json:"error,omitempty"`      // 目录不可用或读取异常原因
	Count      int    `json:"count"`                // 本目录计入列表的有效条目数
	Duplicates int    `json:"duplicates"`           // 与先前目录因 task/uuid 重复而跳过的条目数
}

// LibrarySnapshot 描述当前打开的上传根目录扫描结果（支持多目录挂载）
type LibrarySnapshot struct {
	Version         uint64                   `json:"version,omitempty"`         // 目录列表版本号（变更时才重新下发 episodes）
	EpisodesOmitted bool                     `json:"episodesOmitted,omitempty"` // true 表示本次 SSE 省略未变更的 episodes，前端沿用缓存
	Root            string                   `json:"root"`                      // 首个已挂载的采集根目录（兼容字段）
	FailRoot        string                   `json:"failRoot,omitempty"`        // 首个目录对应的同级 fail_data 目录
	Directories     []UploadDirectorySummary `json:"directories,omitempty"`     // 已挂载的上传目录列表与状态汇总
	Warnings        []string                 `json:"warnings,omitempty"`        // 扫描警告列表
	TaskDirIssues   []TaskDirNameIssue       `json:"taskDirIssues,omitempty"`   // 不符合严格命名规范的任务目录提示列表
	Episodes        []EpisodeRow             `json:"episodes,omitempty"`        // 跨盘去重后的全量条目列表
}

// OSSConfigSnapshot 描述向前端展示的已登录 OSS 上传配置与最近一次完整 STS 授权凭据
type OSSConfigSnapshot struct {
	LoggedIn                bool    `json:"loggedIn"`                      // 是否已登录云端账号
	CloudAPIURL             string  `json:"cloudApiUrl"`                   // 云端调度服务地址
	Bucket                  string  `json:"bucket"`                        // 目标 OSS Bucket
	Region                  string  `json:"region"`                        // 目标 OSS Region
	EffectiveEndpoint       string  `json:"effectiveEndpoint"`             // 当前实际使用的 OSS Endpoint
	PublicEndpoint          string  `json:"publicEndpoint"`                // 公网 OSS Endpoint
	InternalEndpoint        string  `json:"internalEndpoint"`              // 内网 OSS Endpoint
	UseInternalEndpoint     bool    `json:"useInternalEndpoint"`           // 是否启用 OSS 内网上传
	Supplier                string  `json:"supplier"`                      // 当前登录账号所属供应商
	SupplierAbbr            string  `json:"supplierAbbr"`                  // 供应商 OSS 目录前缀
	AuthMode                string  `json:"authMode"`                      // 授权方式说明
	AutomaticAcceptance     bool    `json:"automaticAcceptance"`           // 是否开启自动验收
	Concurrency             int     `json:"concurrency"`                   // 同时上传的数据包数
	MultipartThresholdBytes int64   `json:"multipartThresholdBytes"`       // 触发分片上传的文件阈值（字节）
	PartAllocationRule      string  `json:"partAllocationRule"`            // 自适应分片与并发分配规则说明
	NetWaitMinutes      float64 `json:"netWaitMinutes"`                // 断网自动等待恢复上限（分钟）
	LastAuthorizedAt    string  `json:"lastAuthorizedAt,omitempty"`    // 最近一次获取 STS 授权时间
	LastEpisodeID       string  `json:"lastEpisodeId,omitempty"`       // 最近一次获取 STS 凭据对应的数据条目 ID
	LastUploadID        string  `json:"lastUploadId,omitempty"`        // 最近一次授权 uploadId
	LastPrefix          string  `json:"lastPrefix,omitempty"`          // 最近一次授权 OSS 目录前缀
	LastAccessKeyID     string  `json:"lastAccessKeyId,omitempty"`     // 最近一次 STS 临时 AccessKeyId
	LastAccessKeySecret string  `json:"lastAccessKeySecret,omitempty"` // 最近一次 STS 临时 AccessKeySecret
	LastSecurityToken   string  `json:"lastSecurityToken,omitempty"`   // 最近一次 STS 临时 SecurityToken
}

// ReconcileOptions 描述对账与入队控制的具名参数
type ReconcileOptions struct {
	Retry           bool // 是否重试处于退避冷却期内的失败条目
	Enqueue         bool // 是否将待上传合格条目加入上传队列（false 表示仅核对云端状态，不自动上传）
	IncludeUploaded bool // 是否同时复核本地已标“已上传”（存在 .qc_upload.json）的条目
}

// UploadDiskScanProgress 描述单个挂载磁盘当前的单线程顺序扫描进度
type UploadDiskScanProgress struct {
	DiskKey      string `json:"diskKey"`                 // 挂载磁盘归一化分组键
	DiskLabel    string `json:"diskLabel"`               // 挂载磁盘展示标签（如 E: / F: / disk1）
	Root         string `json:"root,omitempty"`          // 该盘当前正在扫描的根目录路径
	Phase        string `json:"phase"`                   // "discovering" / "reading" / "done" / "error"
	ScannedCount int    `json:"scannedCount"`            // 该盘已读取完成条数
	TotalCount   int    `json:"totalCount"`              // 该盘已发现总条数
	CurrentTask  string `json:"currentTask,omitempty"`   // 该盘当前处理的任务目录名
	Done         bool   `json:"done,omitempty"`          // 该盘本次扫描是否已完成
}

// UploadScanProgress 描述上传目录扫描与元数据读取的实时进度（按挂载磁盘拆分并汇总）
type UploadScanProgress struct {
	Active         bool                     `json:"active"`
	Action         string                   `json:"action"`                   // "add" / "open" / "refresh"
	Root           string                   `json:"root,omitempty"`           // 当前正在扫描的根目录或目录汇总描述
	Phase          string                   `json:"phase"`                    // "discovering" / "reading"
	ScannedCount   int                      `json:"scannedCount"`             // 所有磁盘合计已读取完成条数
	TotalCount     int                      `json:"totalCount"`               // 所有磁盘合计已发现总条数
	CurrentTask    string                   `json:"currentTask,omitempty"`    // 当前处理的任务目录名
	CompletedRoots int                      `json:"completedRoots,omitempty"` // 已完成扫描的目录数
	TotalRoots     int                      `json:"totalRoots,omitempty"`     // 本次需扫描的目录总数
	Disks          []UploadDiskScanProgress `json:"disks,omitempty"`          // 按挂载磁盘分组的实时扫描进度列表
}

// LiveStateSnapshot 描述推送给前端的完整实时状态快照
type LiveStateSnapshot struct {
	Cloud        CloudStateSnapshot  `json:"cloud"`                  // 云端账号与租约状态
	Settings     UploadSettings      `json:"settings"`               // 上传设置
	OSSConfig    OSSConfigSnapshot   `json:"ossConfig"`              // OSS 上传配置与授权摘要
	Library      LibrarySnapshot     `json:"library"`                // 目录扫描状态
	Summary      UploadSummaryStats  `json:"summary"`                // KPI 与总进度汇总
	TasksVersion uint64              `json:"tasksVersion,omitempty"` // 上传任务全量结构版本号（登录/退出/重置时递增）
	TasksOmitted bool                `json:"tasksOmitted,omitempty"` // true 表示本次 SSE 省略全量 tasks，前端沿用缓存
	Tasks         []UploadTaskState   `json:"tasks,omitempty"`         // 上传队列与状态明细
	Paused        bool                `json:"paused"`                  // 是否手动全局暂停
	PauseDraining bool                `json:"pauseDraining,omitempty"` // 是否正等待在途上传结束后自动暂停
	BatchQCActive bool                `json:"batchQcActive,omitempty"` // 是否正处于批量质检单条自动上传模式
	ScanProgress  *UploadScanProgress `json:"scanProgress,omitempty"` // 目录扫描实时进度
	Reconcile    *ReconcileResult    `json:"reconcile,omitempty"`    // 最近一次对账结果
	LogSeq       uint64              `json:"logSeq"`                 // 日志单调递增序号
	Logs         []string            `json:"logs,omitempty"`         // 日志内容（按需增量）
	LogsReset    bool                `json:"logsReset,omitempty"`    // 是否需要重置客户端日志缓冲区
}

// ReconcileError 描述对账或入队阶段的单条错误
type ReconcileError struct {
	ID    string `json:"id"`    // 条目 ID
	Error string `json:"error"` // 错误描述
}

// ReconcileResult 描述一次对账/恢复上传统计结果
type ReconcileResult struct {
	Checked        int              `json:"checked"`        // 已向云端核对条数
	Confirmed      int              `json:"confirmed"`      // 本地原未标已上传、经云端确认补写回执条数
	Verified       int              `json:"verified"`       // 本地已标已上传、经云端复核确认一致条数
	MissingOnCloud int              `json:"missingOnCloud"` // 本地已标已上传、但云端未查到完成记录的异常条数
	Queued         int              `json:"queued"`         // 新加入上传队列条数
	Errors         []ReconcileError `json:"errors"`         // 异常条目列表
}

// CloudAPIError 描述云端接口返回的业务错误（含状态码与恢复详情）
type CloudAPIError struct {
	Status  int             // HTTP 状态码
	Code    string          // 云端错误码
	Message string          // 错误描述
	Details json.RawMessage // 附加详情原始 JSON（如 RESUME_METADATA_MISMATCH）
}

// Error 实现 error 接口
func (e *CloudAPIError) Error() string {
	if e == nil {
		return ""
	}
	return e.Message
}

// LoginRequest 描述登录请求参数
type LoginRequest struct {
	Username string `json:"username"` // 登录账号
	Password string `json:"password"` // 登录密码
}

// RegisterRequest 描述注册请求参数
type RegisterRequest struct {
	Username string `json:"username"` // 注册账号
	Password string `json:"password"` // 注册密码
	Supplier string `json:"supplier"` // 所属供应商名称
}

// DeviceCredential 描述本地持久化的设备凭据明文载荷
type DeviceCredential struct {
	Token string    `json:"token"` // Bearer Token
	User  CloudUser `json:"user"`  // 账号信息
}

// UploadStatusSource 描述 /api/uploads/status 单条查询参数
type UploadStatusSource struct {
	SourceID string            `json:"sourceId"` // task/uuid
	Identity RecordingIdentity `json:"identity"` // 录制身份指纹
}

// UploadStatusRequest 描述 /api/uploads/status 批量请求
type UploadStatusRequest struct {
	Sources []UploadStatusSource `json:"sources"` // 待查询条目列表
}

// UploadStatusConfirmed 描述云端返回已上传完成的回执
type UploadStatusConfirmed struct {
	SourceID    string            `json:"sourceId"`    // task/uuid
	UploadID    string            `json:"uploadId"`    // 上传任务 ID
	Prefix      string            `json:"prefix"`      // OSS 前缀
	CompletedAt string            `json:"completedAt"` // 完成时间
	Identity    RecordingIdentity `json:"identity"`    // 录制指纹
}

// CloudReviewRecord 描述云端保存的质检记录
type CloudReviewRecord struct {
	ID           string `json:"id"`                     // 云端 review ID
	SourceID     string `json:"sourceId,omitempty"`     // task/uuid
	EpisodeID    string `json:"episodeId,omitempty"`    // uuid
	Status       string `json:"status"`                 // pass|fail|pending
	UserID       string `json:"userId,omitempty"`       // 质检员用户 ID
	Resumable    bool   `json:"resumable,omitempty"`    // 是否允许其他账号恢复上传
	UploadStatus string `json:"uploadStatus,omitempty"` // 关联上传状态
}

// UploadStatusResponse 描述 /api/uploads/status 响应
type UploadStatusResponse struct {
	Uploads []UploadStatusConfirmed `json:"uploads"` // 已确认上传完成的条目
	Reviews []CloudReviewRecord     `json:"reviews"` // 云端关联的质检记录
}

// UploadAuthorizeRequest 描述 /api/uploads/authorize 请求体
type UploadAuthorizeRequest struct {
	ReviewID          string          `json:"reviewId"`          // 云端 review ID
	RelativeDirectory string          `json:"relativeDirectory"` // task/uuid
	Manifest          []ManifestEntry `json:"manifest"`          // 本地清单
	Resume            bool            `json:"resume"`            // 是否允许断点续传
	Meta              json.RawMessage `json:"meta"`              // meta.json 原始对象
	MetadataPolicy    string          `json:"metadataPolicy"`    // 固定为 cloud-original
}

// STSCredentials 描述云端下发的阿里云 OSS 临时凭据
type STSCredentials struct {
	AccessKeyID     string `json:"accessKeyId"`             // 临时 AK
	AccessKeySecret string `json:"accessKeySecret"`         // 临时 SK
	SecurityToken   string `json:"securityToken,omitempty"` // STS Token
}

// UploadAuthorizeResponse 描述 /api/uploads/authorize 响应体
type UploadAuthorizeResponse struct {
	Status      string          `json:"status"`                // authorized | complete 等
	UploadID    string          `json:"uploadId"`              // 云端上传任务 ID
	Bucket      string          `json:"bucket"`                // 目标 OSS 桶
	Region      string          `json:"region"`                // 目标 OSS 区域
	Endpoint    string          `json:"endpoint"`              // 云端下发的 OSS 端点
	Prefix      string          `json:"prefix"`                // 目标 OSS 对象前缀
	Resumed     bool            `json:"resumed,omitempty"`     // 是否为续传会话
	CompletedAt string          `json:"completedAt,omitempty"` // 若已完成则携带完成时间
	Credentials *STSCredentials `json:"credentials,omitempty"` // 临时上传凭据
}

// UploadCompleteResponse 描述 /api/uploads/{id}/complete 响应体
type UploadCompleteResponse struct {
	OK     bool `json:"ok,omitempty"`
	Upload *struct {
		UploadID    string `json:"uploadId,omitempty"`
		CompletedAt string `json:"completedAt,omitempty"`
	} `json:"upload,omitempty"`
}

// UploadProgressReport 描述 /api/uploads/progress 上报请求
type UploadProgressReport struct {
	SourceID         string  `json:"sourceId"`         // task/uuid
	UploadID         string  `json:"uploadId"`         // 云端 uploadId
	Status           string  `json:"status"`           // 状态
	Progress         float64 `json:"progress"`         // 0..1
	TransferredBytes int64   `json:"transferredBytes"` // 已传输字节
	TotalBytes       int64   `json:"totalBytes"`       // 总字节
	Error            *string `json:"error"`            // 错误摘要或 null
}

// SyncPackageItem 描述 /api/packages 单条磁盘包摘要
type SyncPackageItem struct {
	SourceID                  string  `json:"sourceId"`                            // task/uuid
	FileName                  string  `json:"fileName"`                            // 主 FIN 文件名
	Status                    string  `json:"status"`                              // pass|fail|pending
	CollectionDurationSeconds float64 `json:"collectionDurationSeconds,omitempty"` // 采集时长
	CollectionStartUnix       string  `json:"collectionStartUnix,omitempty"`       // 开始时间
	CollectionEndUnix         string  `json:"collectionEndUnix,omitempty"`         // 结束时间
}

// SyncPackagesRequest 描述 /api/packages 请求体
type SyncPackagesRequest struct {
	DiskID   string            `json:"diskId"`   // 磁盘根目录 SHA-256
	Packages []SyncPackageItem `json:"packages"` // 包清单切片（最多 500 条）
}

// RecoverTiming 描述 /api/uploads/recover-record 中的采集时间参数
type RecoverTiming struct {
	CollectionStartUnix string `json:"collectionStartUnix,omitempty"` // 开始 Unix 秒字符串
	CollectionEndUnix   string `json:"collectionEndUnix,omitempty"`   // 结束 Unix 秒字符串
}

// RecoverRecordRequest 描述 /api/uploads/recover-record 请求体
type RecoverRecordRequest struct {
	SourceID string          `json:"sourceId"` // task/uuid
	Manifest []ManifestEntry `json:"manifest"` // 文件清单
	Timing   RecoverTiming   `json:"timing"`   // 采集起止时间
}

// CloudQualityReference 描述云端返回的质检恢复参考信息
type CloudQualityReference struct {
	Kind       string            `json:"kind"`       // 固定为 cloud-quality-record
	Meta       json.RawMessage   `json:"meta"`       // 原始 meta.json 对象
	Inspection json.RawMessage   `json:"inspection"` // 原始 qc_record.json 对象
	Review     CloudReviewRecord `json:"review"`     // 云端 review 记录
}

// RecoverRecordResponse 描述 /api/uploads/recover-record 响应体
type RecoverRecordResponse struct {
	Reference CloudQualityReference `json:"reference"` // 恢复参考快照
}

// ResumeMetadataRecovery 描述 RESUME_METADATA_MISMATCH 错误详情中的恢复元数据
type ResumeMetadataRecovery struct {
	Kind   string          `json:"kind"`   // original-pass-metadata
	Meta   json.RawMessage `json:"meta"`   // 云端原始 meta.json 对象
	Fields []string        `json:"fields"` // 差异字段列表
}

// ReviewTimingPayload 描述 /api/reviews 请求中的 timing 字段
type ReviewTimingPayload struct {
	StartTimeNs               string  `json:"startTimeNs,omitempty"`
	EndTimeNs                 string  `json:"endTimeNs,omitempty"`
	StartTimeUnix             string  `json:"startTimeUnix,omitempty"`
	EndTimeUnix               string  `json:"endTimeUnix,omitempty"`
	DurationSeconds           float64 `json:"durationSeconds,omitempty"`
	Source                    string  `json:"source,omitempty"`
	FileName                  string  `json:"fileName,omitempty"`
	CollectionStartUnix       string  `json:"collectionStartUnix,omitempty"`
	CollectionEndUnix         string  `json:"collectionEndUnix,omitempty"`
	CollectionDurationSeconds float64 `json:"collectionDurationSeconds,omitempty"`
	ReviewStartedAt           string  `json:"reviewStartedAt,omitempty"`
	ReviewEndedAt             string  `json:"reviewEndedAt,omitempty"`
}

// ReviewSubmission 描述 /api/reviews 请求体
type ReviewSubmission struct {
	EpisodeID string              `json:"episodeId"`        // 数据 UUID
	SourceID  string              `json:"sourceId"`         // task/uuid
	Status    string              `json:"status"`           // pass|fail|pending
	TaskID    string              `json:"taskId"`           // 任务 ID
	Method    string              `json:"method,omitempty"` // automatic（自动验收时）
	Meta      json.RawMessage     `json:"meta"`             // meta.json 原始对象
	Timing    ReviewTimingPayload `json:"timing"`           // 采集与质检时间
}

// ReviewSubmitResponse 描述 /api/reviews 响应体
type ReviewSubmitResponse struct {
	Review     CloudReviewRecord `json:"review"`
	Statistics *CloudStatistics  `json:"statistics,omitempty"`
}

// PendingReviewFailure 描述本地保留的质检同步失败项
type PendingReviewFailure struct {
	Record   ReviewSubmission `json:"record"`
	Code     string           `json:"code"`
	Error    string           `json:"error"`
	FailedAt string           `json:"failedAt"`
}
