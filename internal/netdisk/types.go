package netdisk

import (
	"bytes"
	"encoding/json"
)

// BaseResponse 对应 file-sync 守护进程通用响应信封
type BaseResponse struct {
	Code    int             `json:"Code"`
	Message string          `json:"Message"`
	Data    json.RawMessage `json:"Data"`
}

// NetworkProxy 对应 file-sync 的出站代理配置
type NetworkProxy struct {
	HTTP     string `json:"Http"`
	HTTPS    string `json:"Https"`
	NoProxy  string `json:"NoProxy"`
	Username string `json:"Username"`
	Password string `json:"Password"`
}

// SpeedLimit 对应 /api/speedLimit 请求体（单位 Byte/s，0 表示不限速）
type SpeedLimit struct {
	UploadLimit   uint64 `json:"UploadLimit"`
	DownloadLimit uint64 `json:"DownloadLimit"`
}

// TransferConcurrentLimit 对应 /api/file/setTransferTaskLimit 请求体
type TransferConcurrentLimit struct {
	UploadConcurrentLimit   int `json:"UploadConcurrentLimit"`
	DownloadConcurrentLimit int `json:"DownloadConcurrentLimit"`
}

// InitAPIConfig 对应 initInput.Api 配置项
type InitAPIConfig struct {
	ListV2             bool `json:"ListV2"`
	AeProjectWhiteList bool `json:"AeProjectWhiteList"`
	BatchList          bool `json:"BatchList"`
	BatchUpload        bool `json:"BatchUpload"`
	Websocket          bool `json:"Websocket"`
	SyncPoll           bool `json:"SyncPoll"`
}

// InitFeatureConfig 对应 initInput.Feature 配置项
type InitFeatureConfig struct {
	ClearLocalEditCache         bool   `json:"ClearLocalEditCache"`
	AutoLockFileForLocalEdit    bool   `json:"AutoLockFileForLocalEdit"`
	TransferNameConflict        bool   `json:"TransferNameConflict"`
	SetLastModifyTime           bool   `json:"SetLastModifyTime"`
	IconSet                     string `json:"IconSet"`
	FileSyncNotice              bool   `json:"FileSyncNotice"`
	EnableDiscoveryFakeProgress bool   `json:"EnableDiscoveryFakeProgress"`
	ForbidZeroByteUpload        bool   `json:"ForbidZeroByteUpload"`
	KeepModifyTimeSame          bool   `json:"KeepModifyTimeSame"`
	ReportListeningHasErr       bool   `json:"ReportListeningHasErr"`
}

// InitInput 对应 POST /api/init 请求体
type InitInput struct {
	Endpoint                string                  `json:"Endpoint"`
	ClientUUID              string                  `json:"ClientUUID"`
	Username                string                  `json:"Username"`
	Password                string                  `json:"Password"`
	TenantCode              string                  `json:"TenantCode"`
	TenantID                int                     `json:"TenantId"`
	AccountType             string                  `json:"AccountType"`
	CountryCode             string                  `json:"CountryCode"`
	AccessKey               string                  `json:"AccessKey"`
	SecretKey               string                  `json:"SecretKey"`
	Lang                    string                  `json:"Lang"`
	AppVersion              string                  `json:"AppVersion"`
	ProjectName             string                  `json:"ProjectName"`
	SpeedLimit              SpeedLimit              `json:"SpeedLimit"`
	TransferConcurrentLimit TransferConcurrentLimit `json:"TransferConcurrentLimit"`
	API                     InitAPIConfig           `json:"Api"`
	NetworkProxy            NetworkProxy            `json:"NetworkProxy"`
	Feature                 InitFeatureConfig       `json:"Feature"`
}

// CreateFolderInput 对应 POST /api/folder/create 请求体
type CreateFolderInput struct {
	SyncMode         int      `json:"SyncMode"`
	FolderDbDir      string   `json:"FolderDbDir,omitempty"`
	LocalRootPath    string   `json:"LocalRootPath"`
	RemoteRootPath   string   `json:"RemoteRootPath"`
	RemoteRootPathID int64    `json:"RemoteRootPathID"`
	ExcludePaths     []string `json:"ExcludePaths"`
	Scheduler        string   `json:"Scheduler,omitempty"`
	FirstRun         int64    `json:"FirstRun,omitempty"`
	AutoBackup       bool     `json:"AutoBackup"`
	AutoCreatePath   bool     `json:"AutoCreatePath"`
	IgnoreExistError bool     `json:"IgnoreExistError,omitempty"`
	ExtraData        string   `json:"ExtraData,omitempty"`
	NeedEncrypt      bool     `json:"NeedEncrypt,omitempty"`
	FilterByNames    []string `json:"FilterByNames,omitempty"`
	FilterBySize     int64    `json:"FilterBySize,omitempty"`
}

// FolderSummaryInfo 对应同步目录静态汇总信息
type FolderSummaryInfo struct {
	FolderCount   int64 `json:"FolderCount"`
	FileCount     int64 `json:"FileCount"`
	TotalSize     int64 `json:"TotalSize"`
	FailTaskCount int64 `json:"FailTaskCount"`
}

// RunningInfo 对应同步目录当前扫描/传输统计
type RunningInfo struct {
	TotalFileCount    int64 `json:"TotalFileCount"`
	TotalSize         int64 `json:"TotalSize"`
	FinishedFileCount int64 `json:"FinishedFileCount"`
	FinishedFileSize  int64 `json:"FinishedFileSize"`
	FailFileCount     int64 `json:"FailFileCount"`
}

// FolderInfo 对应 /api/folder/* 返回的同步目录状态
type FolderInfo struct {
	SyncMode          int               `json:"SyncMode"`
	StoppedBy         string            `json:"StoppedBy"`
	FolderID          uint64            `json:"FolderId"`
	LocalRootPath     string            `json:"LocalRootPath"`
	RemoteRootPath    string            `json:"RemoteRootPath"`
	RemoteRootPathID  int64             `json:"RemoteRootPathID"`
	FolderStatus      string            `json:"FolderStatus"`
	FolderMsg         string            `json:"FolderMsg"`
	ExcludePaths      []string          `json:"ExcludePaths"`
	ExtraData         string            `json:"ExtraData"`
	FirstRun          int64             `json:"FirstRun"`
	Scheduler         string            `json:"Scheduler"`
	AutoBackup        bool              `json:"AutoBackup"`
	CreateTime        int64             `json:"CreateTime"`
	LastSyncTime      int64             `json:"LastSyncTime"`
	LastModifiedTime  int64             `json:"LastModifiedTime"`
	LastRun           int64             `json:"LastRun"`
	IsTransferring    bool              `json:"IsTransferring"`
	Progress          int               `json:"Progress"`
	FolderSummaryInfo FolderSummaryInfo `json:"FolderSummaryInfo"`
	RunningInfo       RunningInfo       `json:"RunningInfo"`
}

// SyncSetting 对应 /api/folder/setting 的目录同步设置
type SyncSetting struct {
	Scheduler     string   `json:"Scheduler"`
	AutoBackup    bool     `json:"AutoBackup"`
	FirstRun      int64    `json:"FirstRun"`
	FilterByNames []string `json:"FilterByNames"`
	FilterBySize  int64    `json:"FilterBySize"`
}

// TransferFileSource 对应单次传输源条目
type TransferFileSource struct {
	Path          string `json:"Path,omitempty"`
	RemoteFileID  int64  `json:"RemoteFileId,omitempty"`
	IsLibraryFile bool   `json:"IsLibraryFile,omitempty"`
	VersionID     int64  `json:"VersionId,omitempty"`
}

// TransferFileDest 对应单次传输目的条目
type TransferFileDest struct {
	Path          string `json:"Path,omitempty"`
	RemoteFileID  int64  `json:"RemoteFileId,omitempty"`
	IsLibraryFile bool   `json:"IsLibraryFile,omitempty"`
}

// TransferEncrypt 对应 ETF 传输加密选项
type TransferEncrypt struct {
	Scheme   string `json:"Scheme"`
	Password string `json:"Password"`
}

// FileTransferRequest 对应 /api/file/upload 与 /api/file/download 请求体
type FileTransferRequest struct {
	Src               []TransferFileSource `json:"Src"`
	Dest              TransferFileDest     `json:"Dest"`
	ApplyID           int64                `json:"ApplyId,omitempty"`
	NameExistDecision string               `json:"NameExistDecision,omitempty"`
	Encrypt           TransferEncrypt      `json:"Encrypt"`
	Vault             string               `json:"Vault,omitempty"`
}

// TaskScanning 对应单次传输扫描状态
type TaskScanning struct {
	TaskCount int64  `json:"TaskCount"`
	Msg       string `json:"Msg"`
	IsError   bool   `json:"IsError"`
}

// FlexString 兼容字符串与数字/布尔枚举值（避免不同 SDK 版本返回数字枚举导致反序列化失败）
type FlexString string

// UnmarshalJSON 将 JSON 字符串或原始标量统一解析为字符串
func (f *FlexString) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		*f = ""
		return nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return err
		}
		*f = FlexString(s)
		return nil
	}
	*f = FlexString(string(trimmed))
	return nil
}

// TransferDetail 对应 /api/file/list 的总队列进度摘要
type TransferDetail struct {
	Direction        FlexString   `json:"Direction"`
	TransferState    FlexString   `json:"TransferState"`
	AllFileAndFolder int64        `json:"AllFileAndFolder"`
	TotalSize        int64        `json:"TotalSize"`
	FinishedSize     int64        `json:"FinishedSize"`
	RemainFiles      int64        `json:"RemainFiles"`
	RemainFolders    int64        `json:"RemainFolders"`
	StartTime        int64        `json:"StartTime"`
	FinishTime       int64        `json:"FinishTime"`
	Progress         float64      `json:"Progress"`
	Speed            int64        `json:"Speed"`
	Msg              string       `json:"Msg"`
	TaskScanning     TaskScanning `json:"TaskScanning"`
}

// ConflictInfo 对应同名冲突详情
type ConflictInfo struct {
	Kind           string   `json:"Kind"`
	OriginalName   string   `json:"OriginalName"`
	ExistingType   int      `json:"ExistingType"`
	SuggestedName  string   `json:"SuggestedName"`
	AllowedActions []string `json:"AllowedActions"`
}

// TransferTask 对应 /api/file/list 中的单条传输任务
type TransferTask struct {
	TaskID             uint64        `json:"TaskId"`
	Direction          FlexString    `json:"Direction"`
	LocalPath          string        `json:"LocalPath"`
	RemotePath         string        `json:"RemotePath"`
	RemoteFileID       FlexString    `json:"RemoteFileId"`
	RemoteVersionID    FlexString    `json:"RemoteVersionId"`
	RemoteParentFileID FlexString    `json:"RemoteParentFileId"`
	TaskState          FlexString    `json:"TaskState"`
	FileSize           int64         `json:"FileSize"`
	FileType           int           `json:"FileType"`
	Msg                string        `json:"Msg"`
	Progress           float64       `json:"Progress"`
	Speed              int64         `json:"Speed"`
	CreateTime         int64         `json:"CreateTime"`
	FinishTime         int64         `json:"FinishTime"`
	TransferBatchID    string        `json:"TransferBatchId"`
	Conflict           *ConflictInfo `json:"Conflict,omitempty"`
}

// FileListData 对应 /api/file/list 响应体 Data
type FileListData struct {
	TransferDetail TransferDetail `json:"TransferDetail"`
	TaskList       []TransferTask `json:"TaskList"`
}

// EditLocalLogoutResult 对应 /api/edit-local/logout 响应体
type EditLocalLogoutResult struct {
	Ready       bool     `json:"Ready"`
	Outstanding []string `json:"Outstanding"`
}

// WSEvent 描述从守护进程 /ws 收到的单条实时事件帧
type WSEvent struct {
	ReceivedAt int64  `json:"receivedAt"`
	Payload    string `json:"payload"`
}

// IOOptions 控制托管 file-sync 守护进程的本地磁盘 I/O 与纯上传调优参数
type IOOptions struct {
	LowDiskWrite   bool `json:"lowDiskWrite"`
	UploadOnlyMode bool `json:"uploadOnlyMode"`
	TotalWorkers   int  `json:"totalWorkers"`
	SQLiteCacheKB  int  `json:"sqliteCacheKb"`
}

// ProcessStatus 描述托管 file-sync 守护进程运行状态
type ProcessStatus struct {
	Managed        bool   `json:"managed"`
	BinaryPath     string `json:"binaryPath"`
	LogDir         string `json:"logDir"`
	LowDiskWrite   bool   `json:"lowDiskWrite"`
	UploadOnlyMode bool   `json:"uploadOnlyMode"`
	TotalWorkers   int    `json:"totalWorkers"`
	SQLiteCacheKB  int    `json:"sqliteCacheKb"`
	PID            int    `json:"pid"`
	Running        bool   `json:"running"`
	Port           int    `json:"port"`
	LastError      string `json:"lastError,omitempty"`
}

// StopResult 记录守护进程优雅退出的执行明细
type StopResult struct {
	WasManaged  bool  `json:"wasManaged"`
	StopAPISent bool  `json:"stopApiSent"`
	Stopped     bool  `json:"stopped"`
	Graceful    bool  `json:"graceful"`
	ForcedKill  bool  `json:"forcedKill"`
	ElapsedMs   int64 `json:"elapsedMs"`
}

// ActiveFileItem 表示同步目录内当前正在上传/下载/校验的单个文件实时进度
type ActiveFileItem struct {
	Filename   string `json:"filename"`
	Speed      int64  `json:"speed"`
	SpeedType  string `json:"speedType"` // upload | download | hash
	Progress   int    `json:"progress"`
	TaskStatus string `json:"taskStatus"`
	UpdatedAt  int64  `json:"updatedAt"`
}

// FolderProgress 在 FolderInfo 基础上补充实时速率、剩余字节、ETA 与活跃文件明细（纯内存计算）
type FolderProgress struct {
	FolderInfo
	UploadSpeed     int64            `json:"UploadSpeed"`
	DownloadSpeed   int64            `json:"DownloadSpeed"`
	EstimatedSpeed  int64            `json:"EstimatedSpeed"`
	RemainBytes     int64            `json:"RemainBytes"`
	RemainFiles     int64            `json:"RemainFiles"`
	ProgressPercent float64          `json:"ProgressPercent"`
	ETASeconds      int64            `json:"ETASeconds"`
	LiveMessage     string           `json:"LiveMessage,omitempty"`
	ActiveFiles     []ActiveFileItem `json:"ActiveFiles,omitempty"`
}

// SpeedPoint 记录实时速率曲线上的单个时间点
type SpeedPoint struct {
	Timestamp int64 `json:"ts"`
	UpSpeed   int64 `json:"upSpeed"`
	DownSpeed int64 `json:"downSpeed"`
}

// SummaryMetrics 汇总所有网盘同步目录与单次传输队列的实时指标
type SummaryMetrics struct {
	TotalFolders        int     `json:"totalFolders"`
	ActiveFolders       int     `json:"activeFolders"`
	TransferringCount   int     `json:"transferringCount"`
	TotalUploadSpeed    int64   `json:"totalUploadSpeed"`
	TotalDownloadSpeed  int64   `json:"totalDownloadSpeed"`
	UploadRemainFiles   int64   `json:"uploadRemainFiles"`
	DownloadRemainFiles int64   `json:"downloadRemainFiles"`
	TotalFinishedBytes  int64   `json:"totalFinishedBytes"`
	TotalBytes          int64   `json:"totalBytes"`
	RemainBytes         int64   `json:"remainBytes"`
	OverallPercent      float64 `json:"overallPercent"`
	ETASeconds          float64 `json:"etaSeconds,omitempty"`      // 预估总剩余传输秒数（30 秒平滑速率，<=0 表示未知）
	ETAFinishUnixMs     int64   `json:"etaFinishUnixMs,omitempty"` // 预估全部完成时间戳（Unix 毫秒，<=0 表示未知）
}

// IntranetLeaseStatus 描述通过 PostgreSQL 协调的网盘内网线路独占租约实时状态
type IntranetLeaseStatus struct {
	Enabled        bool   `json:"enabled"`                  // 是否启用了基于 PostgreSQL 的内网独占互斥锁
	PGOnline       bool   `json:"pgOnline"`                 // PostgreSQL 当前是否在线
	HeldBySelf     bool   `json:"heldBySelf"`               // 当前是否由本机独占内网线路
	HolderClientID string `json:"holderClientId,omitempty"` // 当前占用者客户端 ID
	HolderHostname string `json:"holderHostname,omitempty"` // 当前占用者主机名
	HolderLocalIP  string `json:"holderLocalIp,omitempty"`  // 当前占用者局域网 IP
	ExpiresAtUnix  int64  `json:"expiresAtUnix,omitempty"`  // 租约过期时间戳（Unix 秒）
	FallbackPublic bool   `json:"fallbackPublic,omitempty"` // 配置为内网但因被占用或 PG 离线已自动回落公网上传
	Message        string `json:"message,omitempty"`        // 面向前端展示的状态说明
}

// NetdiskLogPayload 为 SSE event: log 的网盘诊断日志推送载荷（与「数据上传」实时日志协议一致）
type NetdiskLogPayload struct {
	Seq   int64    `json:"seq"`
	Logs  []string `json:"logs"`
	Reset bool     `json:"reset,omitempty"`
}

// Snapshot 为推送给前端 SSE 与 /api/netdisk/snapshot 的完整实时状态快照
type Snapshot struct {
	Timestamp          int64                 `json:"timestamp"`
	DaemonReachable    bool                  `json:"daemonReachable"`
	DaemonInit         bool                  `json:"daemonInitialized"`
	DaemonStatus       string                `json:"daemonStatus"`
	DaemonAddr         string                `json:"daemonAddr"`
	WSConnected        bool                  `json:"wsConnected"`
	StallWarning       string                `json:"stallWarning,omitempty"`
	UploadRouteMode    string                `json:"uploadRouteMode"`
	EffectiveRouteMode string                `json:"effectiveRouteMode,omitempty"`
	IntranetLease      IntranetLeaseStatus   `json:"intranetLease"`
	ActiveAccount      string                `json:"activeAccount,omitempty"`
	ActiveEndpoint     string                `json:"activeEndpoint,omitempty"`
	AutoDestLabel      string                `json:"autoDestLabel,omitempty"`
	AutoUploadAfterOSS bool                  `json:"autoUploadAfterOss"`
	HashDedupEnabled   bool                  `json:"hashDedupEnabled"`
	HashCacheCount     int64                 `json:"hashCacheCount"`
	Process            ProcessStatus         `json:"process"`
	Summary            SummaryMetrics        `json:"summary"`
	AssignedSummary    AssignedSummary       `json:"assignedSummary"`
	AssignedItems      []AssignedEpisodeItem `json:"assignedItems"`
	Folders            []FolderProgress      `json:"folders"`
	UploadRunning      FileListData          `json:"uploadRunning"`
	UploadSuccess      FileListData          `json:"uploadSuccess"`
	DownloadRunning    FileListData          `json:"downloadRunning"`
	DownloadSuccess    FileListData          `json:"downloadSuccess"`
	SpeedHistory       []SpeedPoint          `json:"speedHistory"`
	RecentEvents       []WSEvent             `json:"recentEvents"`
}

// AssignedEpisodeInput 描述由「数据上传」扫描识别并自动分配到网盘的单条已上传数据
type AssignedEpisodeInput struct {
	ID          string  `json:"id"`
	EpisodeID   string  `json:"episodeId"`
	TaskDir     string  `json:"taskDir"`
	TaskDirPath string  `json:"taskDirPath"`
	Directory   string  `json:"directory"`
	FileName    string  `json:"fileName"`
	FilePath    string  `json:"filePath"`
	FileSize    int64   `json:"fileSize"`
	MtimeMs     float64 `json:"mtimeMs"`
	Source      string  `json:"source"` // scan | oss_batch
}

// AssignedEpisodeItem 描述网盘自动队列中的单条数据及其哈希去重/实时上传状态
type AssignedEpisodeItem struct {
	ID                  string  `json:"id"`
	EpisodeID           string  `json:"episodeId"`
	TaskDir             string  `json:"taskDir"`
	TaskDirPath         string  `json:"taskDirPath"`
	Directory           string  `json:"directory"`
	FileName            string  `json:"fileName"`
	FilePath            string  `json:"filePath"`
	FileSize            int64   `json:"fileSize"`
	FileMtimeMs         float64 `json:"fileMtimeMs"`
	Status              string  `json:"status"`                        // pending | hashing | uploading | uploaded | duplicate | error
	TransferStage       string  `json:"transferStage,omitempty"`       // uploading | hashing | scanning | queued | paused | completed
	Progress            float64 `json:"progress,omitempty"`            // 0..100 单条实时上传/校验进度
	SpeedBytesPerSecond int64   `json:"speedBytesPerSecond,omitempty"` // 单条实时上传/校验速率（B/s）
	CurrentFile         string  `json:"currentFile,omitempty"`         // 当前正在传输或校验的相对文件名
	Source              string  `json:"source"`                        // scan | oss_batch
	ContentSHA256       string  `json:"contentSha256,omitempty"`
	ContentMD5          string  `json:"contentMd5,omitempty"`
	DedupReason         string  `json:"dedupReason,omitempty"`
	Message             string  `json:"message,omitempty"`
	UpdatedAt           int64   `json:"updatedAt"`
	destKey             string
}

// AssignedSummary 汇总网盘自动分配队列的各类状态统计
type AssignedSummary struct {
	Total          int   `json:"total"`
	Pending        int   `json:"pending"`
	Hashing        int   `json:"hashing"`
	Uploading      int   `json:"uploading"`
	Uploaded       int   `json:"uploaded"`
	Duplicate      int   `json:"duplicate"`
	Error          int   `json:"error"`
	TotalBytes     int64 `json:"totalBytes"`
	DuplicateBytes int64 `json:"duplicateBytes"`
}

// SafeExitOptions 配置网盘 SDK 安全退出行为
type SafeExitOptions struct {
	LogoutSDK        bool `json:"logoutSdk"`        // 退出前是否调用 SDK /api/logout 刷新会话
	DiscardLocalEdit bool `json:"discardLocalEdit"` // 是否丢弃未关闭的本地编辑锁
}

// SafeExitStep 描述安全退出中的单个步骤结果
type SafeExitStep struct {
	Name   string `json:"name"`
	OK     bool   `json:"ok"`
	Detail string `json:"detail"`
}

// SafeExitSummary 描述网盘安全退出的完整执行汇总
type SafeExitSummary struct {
	Blocked         bool           `json:"blocked,omitempty"`
	OutstandingEdit []string       `json:"outstandingEdit,omitempty"`
	PausedFolders   []string       `json:"pausedFolders"`
	PausedUpload    bool           `json:"pausedUpload"`
	PausedDownload  bool           `json:"pausedDownload"`
	PausedSessionUp bool           `json:"pausedSessionUp"`
	PausedSessionDn bool           `json:"pausedSessionDown"`
	SDKLoggedOut    bool           `json:"sdkLoggedOut"`
	DaemonStopped   bool           `json:"daemonStopped"`
	GracefulStop    bool           `json:"gracefulStop"`
	WALCheckpointed bool           `json:"walCheckpointed"`
	Steps           []SafeExitStep `json:"steps"`
	Message         string         `json:"message"`
}

// OSSBatchTaskDir 描述 OSS 本批次已完成上传的单个任务子目录及同目录下需排除的未上传子项
type OSSBatchTaskDir struct {
	TaskDirPath    string   `json:"taskDirPath"`    // 任务目录绝对路径（如 E:\data_original\PRT-584_site_006_op11）
	TaskDirName    string   `json:"taskDirName"`    // 任务目录名称
	UploadedCount  int      `json:"uploadedCount"`  // 本批次该任务目录下完成 OSS 上传的条数
	ExcludeSubdirs []string `json:"excludeSubdirs"` // 同任务目录下尚未完成 OSS 上传的条目子目录名（待质检/不合格/失败）
}

// OSSBatchCompletedInput 描述 OSS 整批队列完成后传递给网盘引擎的触发输入
type OSSBatchCompletedInput struct {
	CompletedEpisodes int               `json:"completedEpisodes"` // 本批次完成 OSS 上传的总条数
	FailedEpisodes    int               `json:"failedEpisodes"`    // 本批次终态失败的条数
	TaskDirs          []OSSBatchTaskDir `json:"taskDirs"`          // 已完成上传的任务子目录列表
}

// OSSAutoHandoffResult 描述 OSS 完成后自动接力网盘上传的执行结果（通过 SSE 通知前端）
type OSSAutoHandoffResult struct {
	Status           string   `json:"status"`                     // started | skipped_disabled | skipped_failures | skipped_empty | need_config | need_login | error
	TriggeredAt      int64    `json:"triggeredAt"`                // 触发时间戳（Unix 毫秒）
	Message          string   `json:"message"`                    // 人类可读提示文本
	AutoSwitch       bool     `json:"autoSwitch"`                 // 前端是否自动切到「网盘上传 → 实时进度监控」
	TargetView       string   `json:"targetView,omitempty"`       // 目标子视图（progress）
	CompletedCount   int      `json:"completedCount"`             // 本批待上传网盘条数
	DuplicateCount   int      `json:"duplicateCount,omitempty"`   // 命中哈希去重自动跳过的重复条数
	FailedCount      int      `json:"failedCount"`                // 本批 OSS 失败条数
	StartedDirs      int      `json:"startedDirs"`                // 成功启动/恢复网盘同步的任务目录数
	ReusedDirs       int      `json:"reusedDirs"`                 // 命中已有同步规则直接更新排除并补传的目录数
	FailedDirs       int      `json:"failedDirs"`                 // 提交网盘失败的目录数
	TaskDirNames     []string `json:"taskDirNames,omitempty"`     // 已触发网盘上传的任务目录名列表
	DestLabel        string   `json:"destLabel,omitempty"`        // 网盘云端目标目录展示名
	AutoLoggedIn     bool     `json:"autoLoggedIn,omitempty"`     // 本次接力是否自动拉起并登录了网盘账号
	NeedOpenSettings bool     `json:"needOpenSettings,omitempty"` // 前端提示中是否建议引导用户打开「网盘设置」
}
