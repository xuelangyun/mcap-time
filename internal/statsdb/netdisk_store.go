package statsdb

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"runtime"
	"strings"
	"time"
)

// NetdiskHostMapping 描述一条可选的内网域名到 IP 的自定义 Hosts 映射
type NetdiskHostMapping struct {
	IP   string `json:"ip"`   // 内网目标 IP（如 10.200.100.61）
	Host string `json:"host"` // 域名（如 disk.simiyun.cn）
}

// NetdiskBookmark 描述保存在 SQLite 中的常用云端目标目录书签
type NetdiskBookmark struct {
	ID           string `json:"id"`           // 书签唯一 ID
	Name         string `json:"name"`         // 书签名称
	RemotePath   string `json:"remotePath"`   // 云端路径（如 /backup）
	RemoteFileID int64  `json:"remoteFileId"` // 云端目录 FileId（-1 表示按路径解析）
	RemoteSpace  string `json:"remoteSpace"`  // 空间标识（all/org/group/shared）
	IsLibrary    bool   `json:"isLibrary"`    // 是否为资料库目录
	Note         string `json:"note"`         // 备注说明
	CreatedAt    int64  `json:"createdAt"`    // 创建时间（Unix 秒）
}

// NetdiskConfig 描述网盘上传模块的持久化全局配置
type NetdiskConfig struct {
	ClientUUID          string               `json:"clientUuid"`          // 本机设备唯一标识（UUID）
	DaemonHost          string               `json:"daemonHost"`          // file-sync 守护进程监听主机（默认 127.0.0.1）
	DaemonPort          int                  `json:"daemonPort"`          // file-sync 守护进程监听端口（Windows 默认 23998，Linux 默认 63998）
	AuthToken           string               `json:"authToken"`           // 本地守护进程访问令牌（可选）
	AutoManage          bool                 `json:"autoManage"`          // 是否自动托管启动本地 file-sync 守护进程
	AutoLogin           bool                 `json:"autoLogin"`           // 启动后是否自动登录活跃网盘账号并续传任务
	LowDiskWrite        bool                 `json:"lowDiskWrite"`        // 低本地盘写入模式（SDK 日志仅驻留内存并限制遍历并发）
	UploadOnlyMode      bool                 `json:"uploadOnlyMode"`      // 纯上传低 I/O 模式（关闭云端拉取轮询与下载队列查询）
	SDKTotalWorkers     int                  `json:"sdkTotalWorkers"`     // SDK 并发上传/校验工作线程数（1~16，默认 4）
	SDKSQLiteCacheKB    int                  `json:"sdkSqliteCacheKb"`    // SDK 内置 SQLite 内存缓存大小（KB，默认 32768）
	UploadConcLimit     int                  `json:"uploadConcLimit"`     // 单次批量上传并发任务数上限（1~16，默认 2）
	UploadSpeedLimitMB  float64              `json:"uploadSpeedLimitMb"`  // 上次设置的上传限速（MB/s，0 表示不限速）
	HostsMappingEnabled bool                 `json:"hostsMappingEnabled"` // 云端目录直连浏览是否启用内网 Hosts 映射覆盖
	UploadRouteMode     string               `json:"uploadRouteMode"`     // 上传守护进程路由模式：public（公网 DNS）| hosts（内网 Hosts）
	HostsMappings       []NetdiskHostMapping `json:"hostsMappings"`       // 内网 Hosts 映射列表
	SDKClientID         string               `json:"sdkClientId"`         // 可选自定义网盘 SDK ClientID
	HasSDKClientSecret  bool                 `json:"hasSdkClientSecret"`  // 是否已保存自定义 SDK ClientSecret
	Endpoint            string               `json:"endpoint"`            // 最近使用的网盘服务端地址（需带 /v8）
	Username            string               `json:"username"`            // 最近登录的用户名
	TenantCode          string               `json:"tenantCode"`          // 最近登录的多租户企业码
	TenantID            int                  `json:"tenantId"`            // 最近登录的租户 ID
	AccountType         string               `json:"accountType"`         // 账号类型（account/email/phone）
	CountryCode         string               `json:"countryCode"`         // 手机号国家区号
	ProxyHTTP           string               `json:"proxyHttp"`           // 上游 HTTP 代理
	ProxyHTTPS          string               `json:"proxyHttps"`          // 上游 HTTPS 代理
	NoProxy                 string               `json:"noProxy"`                 // 不走代理的域名列表
	DefaultScheduler        string               `json:"defaultScheduler"`        // 目录同步默认调度表达式
	AutoUploadAfterOSS      bool                 `json:"autoUploadAfterOss"`      // OSS 整批上传完成后是否自动接力上传网盘
	AutoUploadAllowFailures bool                 `json:"autoUploadAllowFailures"` // 本批 OSS 存在失败项时是否仍对已完成任务目录触发网盘上传
	AutoSwitchToNetdisk     bool                 `json:"autoSwitchToNetdisk"`     // 自动接力开始网盘上传后是否自动切到「网盘上传 → 实时进度监控」页签
	AutoStartAndLoginOnOSS  bool                 `json:"autoStartAndLoginOnOss"`  // 接力时若守护进程未启动或未登录，是否自动拉起并登录已保存活跃账号
	HashDedupEnabled        bool                 `json:"hashDedupEnabled"`        // 是否通过 SHA-256 / MD5 哈希计算识别并跳过重复上传到网盘的数据
	AutoDestSpace           string               `json:"autoDestSpace"`           // 自动接力默认云端目标空间（all/org/group/shared）
	AutoDestPath            string               `json:"autoDestPath"`            // 自动接力默认云端目标目录路径
	AutoDestFileID          int64                `json:"autoDestFileId"`          // 自动接力默认云端目标目录 FileId（<=0 时按路径解析）
	Bookmarks               []NetdiskBookmark    `json:"bookmarks"`               // 已保存的云端常用目录书签
}

// NetdiskFileHash 描述持久化在 SQLite 中的单条网盘已上传文件哈希去重记录
type NetdiskFileHash struct {
	ContentSHA256 string  `json:"contentSha256"` // 主文件全量 SHA-256（小写十六进制）
	ContentMD5    string  `json:"contentMd5"`    // 主文件全量 MD5（小写十六进制，对齐 SiMiYun 云端 NeedHash）
	DestKey       string  `json:"destKey"`       // 目标网盘归属键（endpoint|space|dest）
	EpisodeID     string  `json:"episodeId"`     // 数据 UUID 文件夹名
	TaskDir       string  `json:"taskDir"`       // 任务目录名
	FileName      string  `json:"fileName"`      // 主文件名
	FileSize      int64   `json:"fileSize"`      // 主文件字节数
	FileMtimeMs   float64 `json:"fileMtimeMs"`   // 主文件修改时间（毫秒）
	RemotePath    string  `json:"remotePath"`    // 网盘目标路径
	RemoteFileID  int64   `json:"remoteFileId"`  // 网盘文件或目录 FileId
	Source        string  `json:"source"`        // local_sync | cloud_hash
	UploadedAt    int64   `json:"uploadedAt"`    // 登记时间戳（Unix 秒）
}

// NetdiskAccount 描述已保存的网盘账号配置（密码与 SecretKey 落盘时加密，列表接口不返回明文）
type NetdiskAccount struct {
	ID           string `json:"id"`                  // 账号唯一 ID
	Name         string `json:"name"`                // 展示备注名
	Endpoint     string `json:"endpoint"`            // 网盘地址（含 /v8）
	AuthMode     string `json:"authMode"`            // pwd | aksk
	Username     string `json:"username"`            // 用户名/邮箱/手机号
	Password     string `json:"password,omitempty"`  // 明文密码（仅入参/内部解密使用，列表接口恒为空）
	HasPassword  bool   `json:"hasPassword"`         // 是否已保存密码
	TenantCode   string `json:"tenantCode"`          // 企业码
	TenantID     int    `json:"tenantId"`            // 数字租户 ID
	AccountType  string `json:"accountType"`         // account | email | phone
	CountryCode  string `json:"countryCode"`         // 手机号区号
	AccessKey    string `json:"accessKey"`           // AK/SK 模式 AccessKey
	SecretKey    string `json:"secretKey,omitempty"` // 明文 SecretKey（仅入参/内部解密使用）
	HasSecretKey bool   `json:"hasSecretKey"`        // 是否已保存 SecretKey
	ClientUUID   string `json:"clientUuid"`          // 设备唯一标识
	ProxyHTTP    string `json:"proxyHttp"`           // HTTP 代理
	ProxyHTTPS   string `json:"proxyHttps"`          // HTTPS 代理
	NoProxy      string `json:"noProxy"`             // NoProxy 列表
	IsActive     bool   `json:"isActive"`            // 是否为当前活跃账号
	LastUsedAt   int64  `json:"lastUsedAt"`          // 最近使用时间（Unix 秒）
	CreatedAt    int64  `json:"createdAt"`           // 创建时间（Unix 秒）
}

// NetdiskTaskRecord 描述 SQLite 中持久化的单条网盘上传/同步历史记录
type NetdiskTaskRecord struct {
	ID            int64  `json:"id"`            // 记录 ID
	TaskType      string `json:"taskType"`      // sync_up | sync_both | sync_down | upload
	SourcePath    string `json:"sourcePath"`    // 本地源路径
	DestPath      string `json:"destPath"`      // 云端目的路径
	RemoteFileID  int64  `json:"remoteFileId"`  // 云端目录 ID
	Status        string `json:"status"`        // created | scanning | transferring | listening | completed | failed | stopped | deleted
	Progress      int    `json:"progress"`      // 进度百分比（0..100）
	TotalFiles    int64  `json:"totalFiles"`    // 总文件数
	FinishedFiles int64  `json:"finishedFiles"` // 已完成文件数
	TotalBytes    int64  `json:"totalBytes"`    // 总字节数
	FinishedBytes int64  `json:"finishedBytes"` // 已完成字节数
	LastSpeed     int64  `json:"lastSpeed"`     // 最近记录速度（B/s）
	Message       string `json:"message"`       // 状态消息或错误原因
	CreatedAt     int64  `json:"createdAt"`     // 创建时间（Unix 秒）
	UpdatedAt     int64  `json:"updatedAt"`     // 更新时间（Unix 秒）
	FinishedAt    int64  `json:"finishedAt"`    // 完成时间（Unix 秒）
}

// NetdiskFolderProgressUpdate 描述同步目录进度回写历史表的具名参数
type NetdiskFolderProgressUpdate struct {
	TaskType      string // 任务类型（sync_up/sync_both/sync_down）
	LocalPath     string // 本地根目录路径
	RemotePath    string // 云端根目录路径
	RemoteFileID  int64  // 云端目录 ID
	Status        string // 当前状态
	Progress      int    // 进度百分比
	TotalFiles    int64  // 总文件数
	FinishedFiles int64  // 已完成文件数
	TotalBytes    int64  // 总字节数
	FinishedBytes int64  // 已完成字节数
	Speed         int64  // 当前速度（B/s）
	Message       string // 状态说明
}

// NetdiskTaskRecordFilter 描述网盘历史任务分页查询筛选条件
type NetdiskTaskRecordFilter struct {
	TaskType string // 任务类型（空或 all 表示不限）
	Status   string // 状态（空或 all 表示不限）
	Keyword  string // 路径/消息关键字
	Limit    int    // 每页条数（默认 100，最大 500）
	Offset   int    // 偏移量
}

// NetdiskRecordStats 描述网盘历史任务与账号汇总统计
type NetdiskRecordStats struct {
	TotalTasks         int64  `json:"totalTasks"`         // 历史任务总数
	CompletedTasks     int64  `json:"completedTasks"`     // 已完成/监听中任务数
	FailedTasks        int64  `json:"failedTasks"`        // 失败任务数
	TotalFinishedBytes int64  `json:"totalFinishedBytes"` // 累计已完成同步字节数
	SavedAccountCount  int64  `json:"savedAccountCount"`  // 已保存网盘账号数
	DatabasePath       string `json:"databasePath"`       // 当前 SQLite 数据库路径
}

// NetdiskResumeState 描述安全退出前保存的网盘活跃目录与传输队列续传点
type NetdiskResumeState struct {
	SavedAt           int64    `json:"savedAt"`           // 保存时间戳（Unix 秒）
	ActiveFolders     []string `json:"activeFolders"`     // 退出前处于活跃状态的本地根目录列表
	ResumeUpload      bool     `json:"resumeUpload"`      // 下次启动是否恢复单次上传队列
	ResumeDownload    bool     `json:"resumeDownload"`    // 下次启动是否恢复单次下载队列
	ResumeSessionUp   bool     `json:"resumeSessionUp"`   // 下次启动是否恢复批次上传会话
	ResumeSessionDown bool     `json:"resumeSessionDown"` // 下次启动是否恢复批次下载会话
	CleanExit         bool     `json:"cleanExit"`         // 是否为正常安全退出保存
}

// DefaultNetdiskDaemonPort 返回各操作系统默认的 file-sync 守护进程安全端口（规避 Windows Hyper-V 保留段）
func DefaultNetdiskDaemonPort() int {
	if runtime.GOOS == "windows" {
		return 23998
	}
	return 63998
}

// DefaultNetdiskHostMappings 返回内置的 SiMiYun 内网 Hosts 映射表
func DefaultNetdiskHostMappings() []NetdiskHostMapping {
	return []NetdiskHostMapping{
		{IP: "10.200.100.61", Host: "disk.simiyun.cn"},
		{IP: "10.200.100.200", Host: "oss.simiyun.cn"},
	}
}

func defaultNetdiskConfig() NetdiskConfig {
	return NetdiskConfig{
		DaemonHost:       "127.0.0.1",
		DaemonPort:       DefaultNetdiskDaemonPort(),
		AutoManage:       true,
		AutoLogin:        true,
		LowDiskWrite:     true,
		UploadOnlyMode:   true,
		SDKTotalWorkers:  4,
		SDKSQLiteCacheKB: 32768,
		UploadConcLimit:     2,
		HostsMappingEnabled: true,
		UploadRouteMode:     "auto",
		HostsMappings:    DefaultNetdiskHostMappings(),
		AccountType:             "account",
		CountryCode:             "+86",
		NoProxy:                 "127.0.0.1,localhost",
		DefaultScheduler:        "@scheduler 00:00-23:59 60m",
		AutoUploadAfterOSS:      true,
		AutoUploadAllowFailures: true,
		AutoSwitchToNetdisk:     true,
		AutoStartAndLoginOnOSS:  true,
		HashDedupEnabled:        true,
		AutoDestSpace:           "all",
		AutoDestPath:            "",
		AutoDestFileID:          -1,
	}
}

func (s *Store) ensureNetdiskDefaults() error {
	s.netdiskMu.Lock()
	defer s.netdiskMu.Unlock()

	if err := s.ensureNetdiskEncKeyLocked(); err != nil {
		return err
	}
	if _, err := s.getNetdiskSettingLocked("netdisk_config"); err == sql.ErrNoRows {
		cfg := defaultNetdiskConfig()
		cfg.ClientUUID = generateNetdiskUUID()
		raw, err := json.Marshal(cfg)
		if err != nil {
			return err
		}
		if err := s.setNetdiskSettingLocked("netdisk_config", string(raw)); err != nil {
			return err
		}
	} else if err != nil {
		return err
	}

	var bmCount int
	if err := s.db.QueryRow(`SELECT COUNT(*) FROM netdisk_bookmarks`).Scan(&bmCount); err == nil && bmCount == 0 {
		_, _ = s.db.Exec(
			`INSERT OR IGNORE INTO netdisk_bookmarks(id, name, remote_path, remote_file_id, remote_space, is_library, note, created_at)
			 VALUES('default-backup', '默认备份目录 (/backup)', '/backup', -1, 'all', 0, '推荐本地→云端单向备份使用', ?)`,
			time.Now().Unix(),
		)
	}
	return nil
}

func (s *Store) ensureNetdiskEncKeyLocked() error {
	val, err := s.getNetdiskSettingLocked("enc_key")
	if err == nil && len(val) == 64 {
		if raw, dErr := hex.DecodeString(val); dErr == nil && len(raw) == 32 {
			s.netdiskEncKey = raw
			return nil
		}
	}
	newHex := randomNetdiskHex(32)
	raw, err := hex.DecodeString(newHex)
	if err != nil || len(raw) != 32 {
		return fmt.Errorf("生成网盘凭据加密密钥失败")
	}
	s.netdiskEncKey = raw
	return s.setNetdiskSettingLocked("enc_key", newHex)
}

func (s *Store) getNetdiskSettingLocked(key string) (string, error) {
	var val string
	err := s.db.QueryRow(`SELECT value FROM netdisk_settings WHERE key = ?`, key).Scan(&val)
	return val, err
}

func (s *Store) setNetdiskSettingLocked(key, val string) error {
	_, err := s.db.Exec(
		`INSERT INTO netdisk_settings(key, value, updated_at) VALUES(?, ?, ?)
		 ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at`,
		key, val, time.Now().Unix(),
	)
	return err
}

// GetNetdiskConfig 读取当前网盘全局配置与书签列表
func (s *Store) GetNetdiskConfig() NetdiskConfig {
	if s == nil || s.db == nil {
		return defaultNetdiskConfig()
	}
	s.netdiskMu.RLock()
	defer s.netdiskMu.RUnlock()

	cfg := defaultNetdiskConfig()
	if raw, err := s.getNetdiskSettingLocked("netdisk_config"); err == nil && raw != "" {
		_ = json.Unmarshal([]byte(raw), &cfg)
	}
	if strings.TrimSpace(cfg.ClientUUID) == "" {
		cfg.ClientUUID = generateNetdiskUUID()
	}
	if strings.TrimSpace(cfg.DaemonHost) == "" {
		cfg.DaemonHost = "127.0.0.1"
	}
	if cfg.DaemonPort <= 0 || cfg.DaemonPort > 65535 {
		cfg.DaemonPort = DefaultNetdiskDaemonPort()
	}
	if cfg.SDKTotalWorkers <= 0 {
		cfg.SDKTotalWorkers = 4
	}
	if cfg.SDKSQLiteCacheKB <= 0 {
		cfg.SDKSQLiteCacheKB = 32768
	}
	if cfg.UploadConcLimit <= 0 {
		cfg.UploadConcLimit = 2
	}
	if cfg.HostsMappings == nil {
		cfg.HostsMappings = DefaultNetdiskHostMappings()
	}
	if cfg.UploadRouteMode != "hosts" && cfg.UploadRouteMode != "public" && cfg.UploadRouteMode != "auto" {
		cfg.UploadRouteMode = "auto"
	}
	if strings.TrimSpace(cfg.DefaultScheduler) == "" {
		cfg.DefaultScheduler = "@scheduler 00:00-23:59 60m"
	}
	if strings.TrimSpace(cfg.AutoDestSpace) == "" {
		cfg.AutoDestSpace = "all"
	}
	if cfg.AutoDestFileID == 0 {
		cfg.AutoDestFileID = -1
	}
	cid, _ := s.getNetdiskSettingLocked("sdk_client_id")
	secEnc, _ := s.getNetdiskSettingLocked("sdk_client_secret_enc")
	cfg.SDKClientID = strings.TrimSpace(cid)
	cfg.HasSDKClientSecret = strings.TrimSpace(secEnc) != ""
	cfg.Bookmarks = s.listNetdiskBookmarksLocked()
	return cfg
}

// UpdateNetdiskConfig 原子修改并持久化网盘全局配置
func (s *Store) UpdateNetdiskConfig(fn func(*NetdiskConfig)) (NetdiskConfig, error) {
	s.netdiskMu.Lock()
	defer s.netdiskMu.Unlock()

	cfg := defaultNetdiskConfig()
	if raw, err := s.getNetdiskSettingLocked("netdisk_config"); err == nil && raw != "" {
		_ = json.Unmarshal([]byte(raw), &cfg)
	}
	if fn != nil {
		fn(&cfg)
	}
	if strings.TrimSpace(cfg.ClientUUID) == "" {
		cfg.ClientUUID = generateNetdiskUUID()
	}
	if strings.TrimSpace(cfg.DaemonHost) == "" {
		cfg.DaemonHost = "127.0.0.1"
	}
	if cfg.DaemonPort <= 0 || cfg.DaemonPort > 65535 {
		cfg.DaemonPort = DefaultNetdiskDaemonPort()
	}
	if cfg.UploadRouteMode != "hosts" && cfg.UploadRouteMode != "public" && cfg.UploadRouteMode != "auto" {
		cfg.UploadRouteMode = "auto"
	}
	if strings.TrimSpace(cfg.AutoDestSpace) == "" {
		cfg.AutoDestSpace = "all"
	}
	if cfg.AutoDestFileID == 0 {
		cfg.AutoDestFileID = -1
	}
	cfg.Bookmarks = nil
	raw, err := json.Marshal(cfg)
	if err != nil {
		return cfg, err
	}
	if err := s.setNetdiskSettingLocked("netdisk_config", string(raw)); err != nil {
		return cfg, err
	}
	cid, _ := s.getNetdiskSettingLocked("sdk_client_id")
	secEnc, _ := s.getNetdiskSettingLocked("sdk_client_secret_enc")
	cfg.SDKClientID = strings.TrimSpace(cid)
	cfg.HasSDKClientSecret = strings.TrimSpace(secEnc) != ""
	cfg.Bookmarks = s.listNetdiskBookmarksLocked()
	return cfg, nil
}

// SaveNetdiskSDKClientCredentials 保存可选的厂商网盘 SDK ClientID 与加密 ClientSecret（Secret 留空不覆盖原值）
func (s *Store) SaveNetdiskSDKClientCredentials(clientID, clientSecret string) error {
	s.netdiskMu.Lock()
	defer s.netdiskMu.Unlock()

	if err := s.setNetdiskSettingLocked("sdk_client_id", strings.TrimSpace(clientID)); err != nil {
		return err
	}
	if strings.TrimSpace(clientSecret) != "" {
		enc, err := encryptNetdiskSecret(s.netdiskEncKey, strings.TrimSpace(clientSecret))
		if err != nil {
			return err
		}
		if err := s.setNetdiskSettingLocked("sdk_client_secret_enc", enc); err != nil {
			return err
		}
	}
	return nil
}

// ClearNetdiskSDKClientSecret 清除已保存的自定义 SDK ClientSecret
func (s *Store) ClearNetdiskSDKClientSecret() error {
	s.netdiskMu.Lock()
	defer s.netdiskMu.Unlock()
	_, err := s.db.Exec(`DELETE FROM netdisk_settings WHERE key = 'sdk_client_secret_enc'`)
	return err
}

// GetNetdiskSDKClientCredentials 读取已保存的 SDK ClientID 与解密后的 ClientSecret
func (s *Store) GetNetdiskSDKClientCredentials() (string, string) {
	s.netdiskMu.RLock()
	defer s.netdiskMu.RUnlock()

	cid, _ := s.getNetdiskSettingLocked("sdk_client_id")
	secEnc, _ := s.getNetdiskSettingLocked("sdk_client_secret_enc")
	if strings.TrimSpace(secEnc) == "" {
		return strings.TrimSpace(cid), ""
	}
	sec, err := decryptNetdiskSecret(s.netdiskEncKey, secEnc)
	if err != nil {
		return strings.TrimSpace(cid), ""
	}
	return strings.TrimSpace(cid), sec
}

// SaveNetdiskAccount 新增或更新加密保存的网盘账号（密码或 SecretKey 留空时保留原有密文）
func (s *Store) SaveNetdiskAccount(acc NetdiskAccount) (*NetdiskAccount, error) {
	s.netdiskMu.Lock()
	defer s.netdiskMu.Unlock()

	acc.Endpoint = strings.TrimSpace(acc.Endpoint)
	acc.Username = strings.TrimSpace(acc.Username)
	acc.AccessKey = strings.TrimSpace(acc.AccessKey)
	acc.Name = strings.TrimSpace(acc.Name)
	acc.TenantCode = strings.TrimSpace(acc.TenantCode)
	if acc.Endpoint == "" {
		return nil, fmt.Errorf("网盘地址 Endpoint 不能为空")
	}
	if acc.AuthMode != "aksk" {
		acc.AuthMode = "pwd"
	}
	if acc.Name == "" {
		if acc.Username != "" {
			acc.Name = acc.Username
			if acc.TenantCode != "" {
				acc.Name += " @" + acc.TenantCode
			}
		} else if acc.AccessKey != "" {
			acc.Name = "AK:" + acc.AccessKey
		} else {
			acc.Name = acc.Endpoint
		}
	}
	if strings.TrimSpace(acc.ClientUUID) == "" {
		acc.ClientUUID = generateNetdiskUUID()
	}
	if strings.TrimSpace(acc.AccountType) == "" {
		acc.AccountType = "account"
	}
	if strings.TrimSpace(acc.CountryCode) == "" {
		acc.CountryCode = "+86"
	}
	if strings.TrimSpace(acc.NoProxy) == "" {
		acc.NoProxy = "127.0.0.1,localhost"
	}

	now := time.Now().Unix()
	if acc.ID == "" {
		var existingID string
		if acc.AuthMode == "pwd" && acc.Username != "" {
			_ = s.db.QueryRow(
				`SELECT id FROM netdisk_accounts WHERE endpoint = ? AND username = ? AND tenant_code = ? AND auth_mode = 'pwd'`,
				acc.Endpoint, acc.Username, acc.TenantCode,
			).Scan(&existingID)
		} else if acc.AuthMode == "aksk" && acc.AccessKey != "" {
			_ = s.db.QueryRow(
				`SELECT id FROM netdisk_accounts WHERE endpoint = ? AND access_key = ? AND auth_mode = 'aksk'`,
				acc.Endpoint, acc.AccessKey,
			).Scan(&existingID)
		}
		if existingID != "" {
			acc.ID = existingID
		} else {
			acc.ID = generateNetdiskUUID()
		}
	}
	if acc.CreatedAt == 0 {
		acc.CreatedAt = now
	}

	var prevPassEnc, prevSkEnc string
	_ = s.db.QueryRow(`SELECT password_enc, secret_key_enc FROM netdisk_accounts WHERE id = ?`, acc.ID).Scan(&prevPassEnc, &prevSkEnc)

	passEnc := prevPassEnc
	if acc.Password != "" {
		var err error
		passEnc, err = encryptNetdiskSecret(s.netdiskEncKey, acc.Password)
		if err != nil {
			return nil, err
		}
	}
	skEnc := prevSkEnc
	if acc.SecretKey != "" {
		var err error
		skEnc, err = encryptNetdiskSecret(s.netdiskEncKey, acc.SecretKey)
		if err != nil {
			return nil, err
		}
	}

	if acc.IsActive {
		_, _ = s.db.Exec(`UPDATE netdisk_accounts SET is_active = 0`)
	}
	isActiveInt := 0
	if acc.IsActive {
		isActiveInt = 1
	}

	_, err := s.db.Exec(
		`INSERT INTO netdisk_accounts(
			id, name, endpoint, auth_mode, username, password_enc, tenant_code, tenant_id,
			account_type, country_code, access_key, secret_key_enc, client_uuid,
			proxy_http, proxy_https, no_proxy, is_active, last_used_at, created_at
		) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET
			name=excluded.name,
			endpoint=excluded.endpoint,
			auth_mode=excluded.auth_mode,
			username=excluded.username,
			password_enc=excluded.password_enc,
			tenant_code=excluded.tenant_code,
			tenant_id=excluded.tenant_id,
			account_type=excluded.account_type,
			country_code=excluded.country_code,
			access_key=excluded.access_key,
			secret_key_enc=excluded.secret_key_enc,
			client_uuid=excluded.client_uuid,
			proxy_http=excluded.proxy_http,
			proxy_https=excluded.proxy_https,
			no_proxy=excluded.no_proxy,
			is_active=excluded.is_active,
			last_used_at=excluded.last_used_at`,
		acc.ID, acc.Name, acc.Endpoint, acc.AuthMode, acc.Username, passEnc, acc.TenantCode, acc.TenantID,
		acc.AccountType, acc.CountryCode, acc.AccessKey, skEnc, acc.ClientUUID,
		acc.ProxyHTTP, acc.ProxyHTTPS, acc.NoProxy, isActiveInt, acc.LastUsedAt, acc.CreatedAt,
	)
	if err != nil {
		return nil, err
	}

	acc.Password = ""
	acc.SecretKey = ""
	acc.HasPassword = passEnc != ""
	acc.HasSecretKey = skEnc != ""
	return &acc, nil
}

// ListNetdiskAccounts 查询所有已保存的网盘账号（脱敏，不含明文凭据）
func (s *Store) ListNetdiskAccounts() ([]NetdiskAccount, error) {
	s.netdiskMu.RLock()
	defer s.netdiskMu.RUnlock()

	rows, err := s.db.Query(
		`SELECT id, name, endpoint, auth_mode, username, password_enc, tenant_code, tenant_id,
		        account_type, country_code, access_key, secret_key_enc, client_uuid,
		        proxy_http, proxy_https, no_proxy, is_active, last_used_at, created_at
		 FROM netdisk_accounts ORDER BY is_active DESC, last_used_at DESC, created_at DESC`,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]NetdiskAccount, 0)
	for rows.Next() {
		var a NetdiskAccount
		var passEnc, skEnc string
		var isActive int
		if err := rows.Scan(
			&a.ID, &a.Name, &a.Endpoint, &a.AuthMode, &a.Username, &passEnc, &a.TenantCode, &a.TenantID,
			&a.AccountType, &a.CountryCode, &a.AccessKey, &skEnc, &a.ClientUUID,
			&a.ProxyHTTP, &a.ProxyHTTPS, &a.NoProxy, &isActive, &a.LastUsedAt, &a.CreatedAt,
		); err == nil {
			a.HasPassword = passEnc != ""
			a.HasSecretKey = skEnc != ""
			a.IsActive = isActive != 0
			out = append(out, a)
		}
	}
	return out, nil
}

// GetNetdiskAccountWithSecrets 按 ID 读取并解密网盘账号凭据（仅供后端登录守护进程与直连云端接口使用）
func (s *Store) GetNetdiskAccountWithSecrets(id string) (*NetdiskAccount, error) {
	s.netdiskMu.RLock()
	defer s.netdiskMu.RUnlock()

	var a NetdiskAccount
	var passEnc, skEnc string
	var isActive int
	err := s.db.QueryRow(
		`SELECT id, name, endpoint, auth_mode, username, password_enc, tenant_code, tenant_id,
		        account_type, country_code, access_key, secret_key_enc, client_uuid,
		        proxy_http, proxy_https, no_proxy, is_active, last_used_at, created_at
		 FROM netdisk_accounts WHERE id = ?`, id,
	).Scan(
		&a.ID, &a.Name, &a.Endpoint, &a.AuthMode, &a.Username, &passEnc, &a.TenantCode, &a.TenantID,
		&a.AccountType, &a.CountryCode, &a.AccessKey, &skEnc, &a.ClientUUID,
		&a.ProxyHTTP, &a.ProxyHTTPS, &a.NoProxy, &isActive, &a.LastUsedAt, &a.CreatedAt,
	)
	if err == sql.ErrNoRows {
		return nil, fmt.Errorf("未找到指定的网盘账号")
	}
	if err != nil {
		return nil, err
	}
	if passEnc != "" {
		a.Password, err = decryptNetdiskSecret(s.netdiskEncKey, passEnc)
		if err != nil {
			return nil, fmt.Errorf("解密网盘密码失败: %w", err)
		}
		a.HasPassword = true
	}
	if skEnc != "" {
		a.SecretKey, err = decryptNetdiskSecret(s.netdiskEncKey, skEnc)
		if err != nil {
			return nil, fmt.Errorf("解密 SecretKey 失败: %w", err)
		}
		a.HasSecretKey = true
	}
	a.IsActive = isActive != 0
	return &a, nil
}

// GetActiveNetdiskAccountWithSecrets 获取当前活跃（或最近使用）的网盘账号及解密凭据
func (s *Store) GetActiveNetdiskAccountWithSecrets() (*NetdiskAccount, error) {
	s.netdiskMu.RLock()
	var id string
	err := s.db.QueryRow(
		`SELECT id FROM netdisk_accounts ORDER BY is_active DESC, last_used_at DESC, created_at DESC LIMIT 1`,
	).Scan(&id)
	s.netdiskMu.RUnlock()
	if err == sql.ErrNoRows || id == "" {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return s.GetNetdiskAccountWithSecrets(id)
}

// MarkNetdiskAccountActive 切换当前活跃网盘账号并更新最近使用时间
func (s *Store) MarkNetdiskAccountActive(id string) error {
	s.netdiskMu.Lock()
	defer s.netdiskMu.Unlock()
	_, _ = s.db.Exec(`UPDATE netdisk_accounts SET is_active = 0`)
	_, err := s.db.Exec(`UPDATE netdisk_accounts SET is_active = 1, last_used_at = ? WHERE id = ?`, time.Now().Unix(), id)
	return err
}

// DeleteNetdiskAccount 删除指定的已保存网盘账号
func (s *Store) DeleteNetdiskAccount(id string) error {
	s.netdiskMu.Lock()
	defer s.netdiskMu.Unlock()
	_, err := s.db.Exec(`DELETE FROM netdisk_accounts WHERE id = ?`, id)
	return err
}

func (s *Store) listNetdiskBookmarksLocked() []NetdiskBookmark {
	rows, err := s.db.Query(
		`SELECT id, name, remote_path, remote_file_id, remote_space, is_library, note, created_at
		 FROM netdisk_bookmarks ORDER BY created_at DESC`,
	)
	if err != nil {
		return []NetdiskBookmark{}
	}
	defer rows.Close()
	out := make([]NetdiskBookmark, 0)
	for rows.Next() {
		var bm NetdiskBookmark
		var isLib int
		if err := rows.Scan(&bm.ID, &bm.Name, &bm.RemotePath, &bm.RemoteFileID, &bm.RemoteSpace, &isLib, &bm.Note, &bm.CreatedAt); err == nil {
			bm.IsLibrary = isLib != 0
			if bm.RemoteSpace == "" {
				bm.RemoteSpace = "all"
			}
			out = append(out, bm)
		}
	}
	return out
}

// ListNetdiskBookmarks 返回全部云端目录书签
func (s *Store) ListNetdiskBookmarks() []NetdiskBookmark {
	s.netdiskMu.RLock()
	defer s.netdiskMu.RUnlock()
	return s.listNetdiskBookmarksLocked()
}

// AddNetdiskBookmark 新增或更新一条云端常用目录书签
func (s *Store) AddNetdiskBookmark(bm NetdiskBookmark) (NetdiskBookmark, error) {
	s.netdiskMu.Lock()
	defer s.netdiskMu.Unlock()

	bm.Name = strings.TrimSpace(bm.Name)
	bm.RemotePath = strings.TrimSpace(bm.RemotePath)
	bm.RemoteSpace = strings.TrimSpace(bm.RemoteSpace)
	if bm.RemoteSpace == "" {
		bm.RemoteSpace = "all"
	}
	if bm.RemotePath == "" && bm.RemoteFileID <= 0 {
		return bm, fmt.Errorf("云端路径和云端目录 ID 不能同时为空")
	}
	if bm.RemoteFileID == 0 {
		bm.RemoteFileID = -1
	}
	if bm.Name == "" {
		if bm.RemotePath != "" {
			bm.Name = bm.RemotePath
		} else {
			bm.Name = fmt.Sprintf("云端目录 #%d", bm.RemoteFileID)
		}
	}
	if bm.ID == "" {
		bm.ID = generateNetdiskUUID()
	}
	if bm.CreatedAt == 0 {
		bm.CreatedAt = time.Now().Unix()
	}
	isLib := 0
	if bm.IsLibrary {
		isLib = 1
	}
	_, err := s.db.Exec(
		`INSERT INTO netdisk_bookmarks(id, name, remote_path, remote_file_id, remote_space, is_library, note, created_at)
		 VALUES(?, ?, ?, ?, ?, ?, ?, ?)
		 ON CONFLICT(id) DO UPDATE SET
		   name=excluded.name,
		   remote_path=excluded.remote_path,
		   remote_file_id=excluded.remote_file_id,
		   remote_space=excluded.remote_space,
		   is_library=excluded.is_library,
		   note=excluded.note`,
		bm.ID, bm.Name, bm.RemotePath, bm.RemoteFileID, bm.RemoteSpace, isLib, bm.Note, bm.CreatedAt,
	)
	return bm, err
}

// DeleteNetdiskBookmark 按 ID 删除云端目录书签
func (s *Store) DeleteNetdiskBookmark(id string) error {
	s.netdiskMu.Lock()
	defer s.netdiskMu.Unlock()
	_, err := s.db.Exec(`DELETE FROM netdisk_bookmarks WHERE id = ?`, id)
	return err
}

// InsertNetdiskTaskRecord 写入一条新的网盘同步/上传任务历史记录
func (s *Store) InsertNetdiskTaskRecord(rec NetdiskTaskRecord) (int64, error) {
	s.netdiskMu.Lock()
	defer s.netdiskMu.Unlock()

	now := time.Now().Unix()
	if rec.CreatedAt == 0 {
		rec.CreatedAt = now
	}
	if rec.UpdatedAt == 0 {
		rec.UpdatedAt = now
	}
	if rec.RemoteFileID == 0 {
		rec.RemoteFileID = -1
	}
	res, err := s.db.Exec(
		`INSERT INTO netdisk_task_records(
			task_type, source_path, dest_path, remote_file_id, status, progress,
			total_files, finished_files, total_bytes, finished_bytes, last_speed, message,
			created_at, updated_at, finished_at
		) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		rec.TaskType, rec.SourcePath, rec.DestPath, rec.RemoteFileID, rec.Status, rec.Progress,
		rec.TotalFiles, rec.FinishedFiles, rec.TotalBytes, rec.FinishedBytes, rec.LastSpeed, rec.Message,
		rec.CreatedAt, rec.UpdatedAt, rec.FinishedAt,
	)
	if err != nil {
		return 0, err
	}
	return res.LastInsertId()
}

// UpsertNetdiskFolderProgress 将守护进程目录状态跃迁同步至最新匹配的历史记录（仅在低频跃迁时调用）
func (s *Store) UpsertNetdiskFolderProgress(upd NetdiskFolderProgressUpdate) {
	s.netdiskMu.Lock()
	defer s.netdiskMu.Unlock()

	now := time.Now().Unix()
	sourcePath := upd.LocalPath
	destPath := upd.RemotePath
	if upd.TaskType == "sync_down" {
		sourcePath = upd.RemotePath
		destPath = upd.LocalPath
	}
	if destPath == "" && upd.RemoteFileID > 0 {
		destPath = fmt.Sprintf("云端目录 #%d", upd.RemoteFileID)
	}

	var id int64
	err := s.db.QueryRow(
		`SELECT id FROM netdisk_task_records
		 WHERE task_type = ? AND (source_path = ? OR dest_path = ?) AND status != 'deleted'
		 ORDER BY id DESC LIMIT 1`,
		upd.TaskType, upd.LocalPath, upd.LocalPath,
	).Scan(&id)

	finishedAt := int64(0)
	if (upd.Status == "listening" && upd.Progress >= 100) || upd.Status == "completed" {
		finishedAt = now
	}

	if err == sql.ErrNoRows {
		_, _ = s.db.Exec(
			`INSERT INTO netdisk_task_records(
				task_type, source_path, dest_path, remote_file_id, status, progress,
				total_files, finished_files, total_bytes, finished_bytes, last_speed, message,
				created_at, updated_at, finished_at
			) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			upd.TaskType, sourcePath, destPath, upd.RemoteFileID, upd.Status, upd.Progress,
			upd.TotalFiles, upd.FinishedFiles, upd.TotalBytes, upd.FinishedBytes, upd.Speed, upd.Message,
			now, now, finishedAt,
		)
		return
	}
	if err != nil {
		return
	}

	_, _ = s.db.Exec(
		`UPDATE netdisk_task_records
		 SET status = ?, progress = ?, total_files = ?, finished_files = ?,
		     total_bytes = ?, finished_bytes = ?, last_speed = ?, message = ?,
		     updated_at = ?, finished_at = CASE WHEN ? > 0 AND finished_at = 0 THEN ? ELSE finished_at END
		 WHERE id = ?`,
		upd.Status, upd.Progress, upd.TotalFiles, upd.FinishedFiles,
		upd.TotalBytes, upd.FinishedBytes, upd.Speed, upd.Message,
		now, finishedAt, finishedAt, id,
	)
}

// MarkNetdiskFolderRecordStatus 更新指定本地目录最新一条同步记录的状态（如 paused/deleted）
func (s *Store) MarkNetdiskFolderRecordStatus(localPath, status, msg string) {
	s.netdiskMu.Lock()
	defer s.netdiskMu.Unlock()
	now := time.Now().Unix()
	_, _ = s.db.Exec(
		`UPDATE netdisk_task_records
		 SET status = ?, message = ?, updated_at = ?
		 WHERE id = (
		   SELECT id FROM netdisk_task_records
		   WHERE (source_path = ? OR dest_path = ?) AND task_type LIKE 'sync_%'
		   ORDER BY id DESC LIMIT 1
		 )`,
		status, msg, now, localPath, localPath,
	)
}

// ListNetdiskTaskRecords 分页筛选查询网盘上传与同步历史记录
func (s *Store) ListNetdiskTaskRecords(filter NetdiskTaskRecordFilter) ([]NetdiskTaskRecord, int64, error) {
	s.netdiskMu.RLock()
	defer s.netdiskMu.RUnlock()

	limit := filter.Limit
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	offset := filter.Offset
	if offset < 0 {
		offset = 0
	}

	var conds []string
	var args []any
	if filter.TaskType != "" && filter.TaskType != "all" {
		conds = append(conds, "task_type = ?")
		args = append(args, filter.TaskType)
	}
	if filter.Status != "" && filter.Status != "all" {
		conds = append(conds, "status = ?")
		args = append(args, filter.Status)
	}
	if kw := strings.TrimSpace(filter.Keyword); kw != "" {
		like := "%" + kw + "%"
		conds = append(conds, "(source_path LIKE ? OR dest_path LIKE ? OR message LIKE ?)")
		args = append(args, like, like, like)
	}

	where := ""
	if len(conds) > 0 {
		where = "WHERE " + strings.Join(conds, " AND ")
	}

	var total int64
	if err := s.db.QueryRow("SELECT COUNT(*) FROM netdisk_task_records "+where, args...).Scan(&total); err != nil {
		return nil, 0, err
	}

	query := fmt.Sprintf(
		`SELECT id, task_type, source_path, dest_path, remote_file_id, status, progress,
		        total_files, finished_files, total_bytes, finished_bytes, last_speed, message,
		        created_at, updated_at, finished_at
		 FROM netdisk_task_records %s ORDER BY updated_at DESC, id DESC LIMIT ? OFFSET ?`, where,
	)
	queryArgs := append(append([]any{}, args...), limit, offset)
	rows, err := s.db.Query(query, queryArgs...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	out := make([]NetdiskTaskRecord, 0)
	for rows.Next() {
		var r NetdiskTaskRecord
		if err := rows.Scan(
			&r.ID, &r.TaskType, &r.SourcePath, &r.DestPath, &r.RemoteFileID, &r.Status, &r.Progress,
			&r.TotalFiles, &r.FinishedFiles, &r.TotalBytes, &r.FinishedBytes, &r.LastSpeed, &r.Message,
			&r.CreatedAt, &r.UpdatedAt, &r.FinishedAt,
		); err == nil {
			out = append(out, r)
		}
	}
	return out, total, nil
}

// DeleteNetdiskTaskRecord 删除单条历史记录；id <= 0 时清空全部网盘历史记录
func (s *Store) DeleteNetdiskTaskRecord(id int64) error {
	s.netdiskMu.Lock()
	defer s.netdiskMu.Unlock()
	if id <= 0 {
		_, err := s.db.Exec(`DELETE FROM netdisk_task_records`)
		return err
	}
	_, err := s.db.Exec(`DELETE FROM netdisk_task_records WHERE id = ?`, id)
	return err
}

// GetNetdiskRecordStats 返回网盘历史记录与账号汇总统计
func (s *Store) GetNetdiskRecordStats() NetdiskRecordStats {
	s.netdiskMu.RLock()
	defer s.netdiskMu.RUnlock()

	st := NetdiskRecordStats{DatabasePath: s.dbPath}
	_ = s.db.QueryRow(`SELECT COUNT(*) FROM netdisk_task_records`).Scan(&st.TotalTasks)
	_ = s.db.QueryRow(`SELECT COUNT(*) FROM netdisk_task_records WHERE status IN ('completed','listening')`).Scan(&st.CompletedTasks)
	_ = s.db.QueryRow(`SELECT COUNT(*) FROM netdisk_task_records WHERE status = 'failed'`).Scan(&st.FailedTasks)
	_ = s.db.QueryRow(`SELECT COALESCE(SUM(finished_bytes), 0) FROM netdisk_task_records`).Scan(&st.TotalFinishedBytes)
	_ = s.db.QueryRow(`SELECT COUNT(*) FROM netdisk_accounts`).Scan(&st.SavedAccountCount)
	return st
}

// SaveNetdiskResumeState 保存安全退出前的活跃目录与队列续传点
func (s *Store) SaveNetdiskResumeState(st NetdiskResumeState) error {
	s.netdiskMu.Lock()
	defer s.netdiskMu.Unlock()
	if st.SavedAt == 0 {
		st.SavedAt = time.Now().Unix()
	}
	if st.ActiveFolders == nil {
		st.ActiveFolders = []string{}
	}
	raw, err := json.Marshal(st)
	if err != nil {
		return err
	}
	return s.setNetdiskSettingLocked("resume_state", string(raw))
}

// LoadNetdiskResumeState 读取上一次安全退出保存的续传点
func (s *Store) LoadNetdiskResumeState() (*NetdiskResumeState, error) {
	s.netdiskMu.RLock()
	defer s.netdiskMu.RUnlock()
	raw, err := s.getNetdiskSettingLocked("resume_state")
	if err == sql.ErrNoRows || strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var st NetdiskResumeState
	if err := json.Unmarshal([]byte(raw), &st); err != nil {
		return nil, err
	}
	return &st, nil
}

// ClearNetdiskResumeState 清除已完成恢复的续传点
func (s *Store) ClearNetdiskResumeState() error {
	s.netdiskMu.Lock()
	defer s.netdiskMu.Unlock()
	_, err := s.db.Exec(`DELETE FROM netdisk_settings WHERE key = 'resume_state'`)
	return err
}

// CheckpointWAL 主动触发 SQLite WAL 截断归档（用于安全退出前确保落盘）
func (s *Store) CheckpointWAL() error {
	if s == nil || s.db == nil {
		return nil
	}
	_, err := s.db.Exec(`PRAGMA wal_checkpoint(TRUNCATE);`)
	return err
}

// UpsertNetdiskFileHash 写入或更新一条网盘已上传文件的内容哈希去重记录
func (s *Store) UpsertNetdiskFileHash(rec NetdiskFileHash) error {
	if s == nil || s.db == nil {
		return nil
	}
	rec.ContentSHA256 = strings.ToLower(strings.TrimSpace(rec.ContentSHA256))
	rec.ContentMD5 = strings.ToLower(strings.TrimSpace(rec.ContentMD5))
	rec.DestKey = strings.TrimSpace(rec.DestKey)
	if rec.ContentSHA256 == "" && rec.ContentMD5 == "" {
		return fmt.Errorf("文件内容哈希不能为空")
	}
	if rec.ContentSHA256 == "" {
		rec.ContentSHA256 = "md5:" + rec.ContentMD5
	}
	if rec.Source == "" {
		rec.Source = "local_sync"
	}
	if rec.UploadedAt == 0 {
		rec.UploadedAt = time.Now().Unix()
	}

	s.netdiskMu.Lock()
	defer s.netdiskMu.Unlock()
	_, err := s.db.Exec(
		`INSERT INTO netdisk_file_hashes(
			content_sha256, content_md5, dest_key, episode_id, task_dir,
			file_name, file_size, file_mtime_ms, remote_path, remote_file_id, source, uploaded_at
		) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(content_sha256, dest_key) DO UPDATE SET
			content_md5=CASE WHEN excluded.content_md5 <> '' THEN excluded.content_md5 ELSE netdisk_file_hashes.content_md5 END,
			episode_id=CASE WHEN excluded.episode_id <> '' THEN excluded.episode_id ELSE netdisk_file_hashes.episode_id END,
			task_dir=CASE WHEN excluded.task_dir <> '' THEN excluded.task_dir ELSE netdisk_file_hashes.task_dir END,
			file_name=CASE WHEN excluded.file_name <> '' THEN excluded.file_name ELSE netdisk_file_hashes.file_name END,
			file_size=CASE WHEN excluded.file_size > 0 THEN excluded.file_size ELSE netdisk_file_hashes.file_size END,
			file_mtime_ms=CASE WHEN excluded.file_mtime_ms > 0 THEN excluded.file_mtime_ms ELSE netdisk_file_hashes.file_mtime_ms END,
			remote_path=CASE WHEN excluded.remote_path <> '' THEN excluded.remote_path ELSE netdisk_file_hashes.remote_path END,
			remote_file_id=CASE WHEN excluded.remote_file_id > 0 THEN excluded.remote_file_id ELSE netdisk_file_hashes.remote_file_id END,
			source=excluded.source,
			uploaded_at=excluded.uploaded_at`,
		rec.ContentSHA256, rec.ContentMD5, rec.DestKey, rec.EpisodeID, rec.TaskDir,
		rec.FileName, rec.FileSize, rec.FileMtimeMs, rec.RemotePath, rec.RemoteFileID, rec.Source, rec.UploadedAt,
	)
	return err
}

// LookupNetdiskHashMatch 按目标网盘归属键与内容 SHA-256 / MD5 检索是否已存在重复上传记录
func (s *Store) LookupNetdiskHashMatch(destKey, sha256Hex, md5Hex string) (*NetdiskFileHash, error) {
	if s == nil || s.db == nil {
		return nil, nil
	}
	destKey = strings.TrimSpace(destKey)
	sha256Hex = strings.ToLower(strings.TrimSpace(sha256Hex))
	md5Hex = strings.ToLower(strings.TrimSpace(md5Hex))
	if sha256Hex == "" && md5Hex == "" {
		return nil, nil
	}

	s.netdiskMu.RLock()
	defer s.netdiskMu.RUnlock()

	scanRow := func(row *sql.Row) (*NetdiskFileHash, error) {
		var r NetdiskFileHash
		err := row.Scan(
			&r.ContentSHA256, &r.ContentMD5, &r.DestKey, &r.EpisodeID, &r.TaskDir,
			&r.FileName, &r.FileSize, &r.FileMtimeMs, &r.RemotePath, &r.RemoteFileID, &r.Source, &r.UploadedAt,
		)
		if err == sql.ErrNoRows {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		return &r, nil
	}

	if sha256Hex != "" {
		hit, err := scanRow(s.db.QueryRow(
			`SELECT content_sha256, content_md5, dest_key, episode_id, task_dir,
			        file_name, file_size, file_mtime_ms, remote_path, remote_file_id, source, uploaded_at
			 FROM netdisk_file_hashes
			 WHERE content_sha256 = ? AND (dest_key = ? OR ? = '')
			 ORDER BY uploaded_at DESC LIMIT 1`,
			sha256Hex, destKey, destKey,
		))
		if err != nil || hit != nil {
			return hit, err
		}
	}
	if md5Hex != "" {
		return scanRow(s.db.QueryRow(
			`SELECT content_sha256, content_md5, dest_key, episode_id, task_dir,
			        file_name, file_size, file_mtime_ms, remote_path, remote_file_id, source, uploaded_at
			 FROM netdisk_file_hashes
			 WHERE content_md5 = ? AND (dest_key = ? OR ? = '')
			 ORDER BY uploaded_at DESC LIMIT 1`,
			md5Hex, destKey, destKey,
		))
	}
	return nil, nil
}

// LookupNetdiskHashByEpisode 按 episode_id + 文件特征零 I/O 查询是否已登记到当前网盘目标（避免重复计算磁盘哈希）
func (s *Store) LookupNetdiskHashByEpisode(destKey, episodeID, fileName string, fileSize int64) (*NetdiskFileHash, error) {
	if s == nil || s.db == nil {
		return nil, nil
	}
	destKey = strings.TrimSpace(destKey)
	episodeID = strings.TrimSpace(episodeID)
	fileName = strings.TrimSpace(fileName)
	if episodeID == "" {
		return nil, nil
	}

	s.netdiskMu.RLock()
	defer s.netdiskMu.RUnlock()

	var r NetdiskFileHash
	err := s.db.QueryRow(
		`SELECT content_sha256, content_md5, dest_key, episode_id, task_dir,
		        file_name, file_size, file_mtime_ms, remote_path, remote_file_id, source, uploaded_at
		 FROM netdisk_file_hashes
		 WHERE episode_id = ? AND (dest_key = ? OR ? = '')
		   AND (? = '' OR lower(file_name) = lower(?))
		   AND (? <= 0 OR file_size <= 0 OR file_size = ?)
		 ORDER BY uploaded_at DESC LIMIT 1`,
		episodeID, destKey, destKey, fileName, fileName, fileSize, fileSize,
	).Scan(
		&r.ContentSHA256, &r.ContentMD5, &r.DestKey, &r.EpisodeID, &r.TaskDir,
		&r.FileName, &r.FileSize, &r.FileMtimeMs, &r.RemotePath, &r.RemoteFileID, &r.Source, &r.UploadedAt,
	)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &r, nil
}

// LookupKnownEpisodeSHA256 从已完成的 OSS upload_records 清单中零 I/O 复用主 *FIN.mcap 的 SHA-256
func (s *Store) LookupKnownEpisodeSHA256(episodeID, fileName string, fileSize int64) (string, error) {
	if s == nil || s.db == nil {
		return "", nil
	}
	episodeID = strings.TrimSpace(episodeID)
	fileName = strings.TrimSpace(fileName)
	if episodeID == "" {
		return "", nil
	}

	var manifestRaw string
	err := s.db.QueryRow(
		`SELECT manifest_json FROM upload_records
		 WHERE episode_id = ? AND manifest_json <> ''
		 ORDER BY id DESC LIMIT 1`,
		episodeID,
	).Scan(&manifestRaw)
	if err == sql.ErrNoRows || strings.TrimSpace(manifestRaw) == "" {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	var entries []struct {
		Path   string `json:"path"`
		Size   int64  `json:"size"`
		SHA256 string `json:"sha256"`
	}
	if json.Unmarshal([]byte(manifestRaw), &entries) != nil {
		return "", nil
	}
	for _, e := range entries {
		base := e.Path
		if idx := strings.LastIndexAny(base, "/\\"); idx >= 0 {
			base = base[idx+1:]
		}
		if fileName != "" && !strings.EqualFold(base, fileName) {
			continue
		}
		if fileSize > 0 && e.Size > 0 && e.Size != fileSize {
			continue
		}
		if h := strings.ToLower(strings.TrimSpace(e.SHA256)); len(h) == 64 {
			return h, nil
		}
	}
	return "", nil
}

// CountNetdiskFileHashes 返回 SQLite 哈希去重库已登记的条目总数
func (s *Store) CountNetdiskFileHashes() int64 {
	if s == nil || s.db == nil {
		return 0
	}
	s.netdiskMu.RLock()
	defer s.netdiskMu.RUnlock()
	var n int64
	_ = s.db.QueryRow(`SELECT COUNT(*) FROM netdisk_file_hashes`).Scan(&n)
	return n
}

func encryptNetdiskSecret(key []byte, plaintext string) (string, error) {
	if plaintext == "" {
		return "", nil
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return "", err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", err
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return "", err
	}
	sealed := gcm.Seal(nonce, nonce, []byte(plaintext), nil)
	return base64.StdEncoding.EncodeToString(sealed), nil
}

func decryptNetdiskSecret(key []byte, encoded string) (string, error) {
	if encoded == "" {
		return "", nil
	}
	raw, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return "", err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return "", err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", err
	}
	ns := gcm.NonceSize()
	if len(raw) < ns {
		return "", fmt.Errorf("密文长度无效")
	}
	plain, err := gcm.Open(nil, raw[:ns], raw[ns:], nil)
	if err != nil {
		return "", err
	}
	return string(plain), nil
}

func randomNetdiskHex(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("%064x", time.Now().UnixNano())
	}
	return hex.EncodeToString(b)
}

func generateNetdiskUUID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("mcap-nd-%d", time.Now().UnixNano())
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}
