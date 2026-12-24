# 本地 SQLite 集中同步云端 PostgreSQL 改造执行手册（供 AI 直接执行）

本文档为 `mcap-time` 接入云端 PostgreSQL（`10.20.100.10:5432/prt_galbot_task`）集中存储、全链路状态/速度/失败原因同步、以及「人员时长统计」云端子 Tab 与 Excel 报表导出的**完整工程实施蓝图**。

执行 AI 请严格按本文档各阶段的模块边界、具名结构体签名、SQL 逻辑与防回归红线逐步实施，无需再次向用户确认已锁定的设计决策。

---

## 核心需求与已锁定设计决策

- **云端连接配置内置且直接建好表**：
  - 地址：`10.20.100.10:5432`，数据库：`prt_galbot_task`，账号：`prt_galbot_task`，密码：`prt_galbot_task`（PostgreSQL 18.1，当前为空库）。
  - 连接信息直接作为默认常量内置于程序中开箱即用（同时保留可选 CLI 参数 `-pg-dsn` 与环境变量 `MCAP_PG_DSN` 便于测试覆盖）。
  - 实施阶段需直接连接 `10.20.100.10:5432/prt_galbot_task` 执行建表与 `COMMENT ON` 全中文注释（完整 DDL 见 [docs/postgres.md](postgres.md)），同时程序启动连接 PG 时自动幂等执行 `EnsureSchema` 兜底。
- **云端表范围与命名**：
  - 统一加 `mcap_` 前缀，共 6 张表：`mcap_client_nodes`、`mcap_episodes`、`mcap_episode_metadata`、`mcap_episode_video_topics`、`mcap_episode_status_logs`、`mcap_upload_records`（不同步本机临时 STS 密钥与挂载目录等机器私有表）。
  - **排班规则已作废不用**：云端不建排班表、不提供排班配置同步，云端子 Tab 不显示「排班配置」按钮与排班未覆盖横幅（本地既有排班代码保持原样不动，避免影响既有测试）。
- **客户端身份自动采集（无手工备注设置）**：
  - 按操作系统机器指纹（Windows 注册表 `MachineGuid` / Linux `/etc/machine-id`，回退 `hostname + 网卡MAC`）SHA-256 生成稳定 `client_id`（防止直接拷贝带 `mcap-time.db` 的程序目录到多台电脑产生串号）。
  - 自动采集「操作系统主机名 + 局域网 IPv4 + 当前登录的云端上传账号」，界面不设任何手工机器备注配置。
- **本地优先、离线无感、全生命周期同步与存量回填**：
  - 所有操作先写本地 SQLite 立即返回；云端 PG 不可用或断网时绝不阻塞本地扫描、质检、上传与本地统计，后台独立协程指数退避重连并按水位自动补推。
  - 启动后自动将本地 SQLite 既有历史存量数据分批后台补推至云端 PG。
  - 触发范围覆盖全生命周期：「目录扫描」入库、「数据上传」挂载/刷新目录、「手动质检」判定合格/不合格/撤销、上传入队/准备/传输中/暂停/失败/完成。
- **全链路实时状态、上传速度与失败原因（本地记录 + 修复清空 + 绝不删库）**：
  - 失败原因覆盖：MCAP 扫描异常（`scan`）、上传目录与元数据校验错误（`validate`）、质检记录云端同步报错（`review_sync`）、云端授权与 OSS 传输报错（`upload`）。
  - **不删除任何已入库记录**（即使磁盘删除目录也不删库记录）；仅当原地修复文件重扫通过、重新进入上传传输或上传确认完成时，自动清空本地 SQLite 与云端 PG 的 `failure_stage` 和 `failure_reason`。
  - 状态跃迁立即异步推送；上传进行中每 **3 秒** 批量向云端 PG 刷新在途任务的进度、实时上传速度与节点心跳（高频进度不写本地 SQLite 防卡盘）；云端查询时对超过 **30 秒** 无心跳的在途任务（`preparing`/`uploading`/`verifying`）自动展示为 `offline`（连接中断/离线）且展示速度归零。
- **多客户端智能防退化合并**：
  - 精确扫描的主视频时长（`primary_topic NOT IN ('', 'upload_global')`）永远优先于未扫描直传的粗略时长，不被覆盖退化；
  - 已上传完成（`uploaded = 1`）单向锁定，不被无回执的旧副本冲回 `0`；
  - 质检结论、实时上传状态与失败原因按最新事件更新。
- **「人员时长统计」云端子 Tab 与导出**：
  - 在「人员时长统计」页签内顶部设 `本地统计` | `云端汇总` 子 Tab，显示云端在线状态与本机待同步积压条数。
  - 停留在「云端汇总」子 Tab 且页面可见时每 **5 秒** 静默无闪烁刷新（保留表格滚动位置）。
  - 统计汇总严格保持 `primary_duration_ns` 唯一口径，新增按「实时状态（全部/已上传/正在上传/排队中/失败异常/连接中断/未上传）」与「客户端/上传账号」筛选，列表和详情直接展示实时状态、速度、失败原因与来源电脑。
  - 云端子 Tab 支持导出 4-Sheet `.xlsx`（人员汇总、每日人员统计、每日时长柱状图、数据明细），明细表严格遵守禁列红线并在尾部追加实时状态、上传进度、实时上传速度、失败原因、来源客户端列。

---

## 必须遵守的工程红线与防踩坑清单（必读）

- **纯 Go 静态编译红线**：必须使用 `github.com/jackc/pgx/v5`（及 `pgxpool`），严禁引入任何需要 CGO 的包；修改后 Windows 与 Linux `CGO_ENABLED=0` 构建必须全部通过。
- **禁止 `map` 作为函数参数**：所有新增/修改的 Go 函数与方法入参**严禁使用 `map[...]`**，必须定义为具名 `struct` 或基础类型/切片；所有新增结构体字段、函数、方法及关键分支必须有简明简体中文注释；只格式化改动的代码块，严禁全文自动格式化无关代码。
- **SQLite 15 张表断言与无损升级红线**：
  - [internal/statsdb/store_test.go](../internal/statsdb/store_test.go) 中的 `TestSchemaCommentsAndMultiBatchAppend` 硬性断言 **SQLite 业务表总数等于 `15` 且每张表 DDL 包含 `-- ` 中文注释**；`TestLegacyDatabaseAutoBackupAndRebuild` 硬性断言缺失 `schema_meta` 的旧库会自动备份重建。
  - **做法**：保持 `CurrentSchemaVersion = "3"` 与 15 张表总数不变（**禁止在 SQLite 新建第 16 张表**）；直接在 `episodes` 和 `upload_records` 的 `schemaDDL` 中补充新列（每列写明 `-- 中文注释`），并在 `statsdb.Open` 中新增 `ensureCloudSyncColumns(db)`（参考现有的 `ensureUploadSettingsColumns`）通过 `PRAGMA table_info(...)` + `ALTER TABLE ... ADD COLUMN` 对客户端已有的 v3 数据库执行**无损平滑补列**，同步水位直接存入现有的 `schema_meta` 表！
- **Excel 导出单元格坐标与禁列红线**：
  - `store_test.go` 硬性校验本地导出的「数据明细」Sheet：`F2` 为操作时间、`G2` 为操作日期、`P2` 为主视频时长，且表头**严禁出现** `"相对路径"`、`"来源桶"`、`"时间来源"`、`"归属来源"` 四个词！
  - **做法**：前 36 列的顺序、列名、格式保持 100% 原样不动；云端导出（或扩展列）统一在**第 37 列及之后**追加 `实时上传状态`、`上传进度`、`实时上传速度`、`失败原因`、`来源客户端`（注意列名不要触发上述 4 个禁用词）。

---

## 阶段一：引入纯 Go PG 驱动并初始化线上数据库

### 依赖引入
- 在项目根目录执行 `go get github.com/jackc/pgx/v5` 并 `go mod tidy`（本地 Go module cache 已缓存 `pgx/v5`）。

### 创建云端数据库表结构
- 连接 `postgres://prt_galbot_task:prt_galbot_task@10.20.100.10:5432/prt_galbot_task?sslmode=disable`，执行 [docs/postgres.md](postgres.md) 中的完整建表、索引与 `COMMENT ON TABLE / COMMENT ON COLUMN` 脚本，确认 `mcap_client_nodes`、`mcap_episodes`、`mcap_episode_metadata`、`mcap_episode_video_topics`、`mcap_episode_status_logs`、`mcap_upload_records` 共 6 张表及全字段中文注释已在目标库创建成功。

---

## 阶段二：扩展本地 SQLite 状态、失败原因与增量同步水位（`internal/statsdb/`）

### 修改 `internal/statsdb/store.go`

- **扩展 `schemaDDL` 中的 `episodes` 表**（在 `upload_completed_at` 后、`last_scan_run_id` 前新增以下 10 列，每列保留 `-- 中文注释`，并增加索引）：
  ```sql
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
  ```
  新增索引：
  ```sql
  CREATE INDEX IF NOT EXISTS idx_episodes_live_status ON episodes(live_status);
  CREATE INDEX IF NOT EXISTS idx_episodes_sync_seq ON episodes(sync_seq);
  ```
- **扩展 `schemaDDL` 中的 `upload_records` 表**（在 `completed_at` 后增加 `sync_seq` 列及索引，解决同一行从 `authorized` 更新为 `completed` 时自增 `id` 不变无法被增量同步感知的问题）：
  ```sql
  sync_seq INTEGER NOT NULL DEFAULT 1,        -- 本地变更递增序号（用于云端 PostgreSQL 增量同步水位）
  ```
  新增索引：
  ```sql
  CREATE INDEX IF NOT EXISTS idx_upload_records_sync_seq ON upload_records(sync_seq);
  ```
- **扩展 `Store` 结构体与无损补列迁移**：
  - 在 `Store` 中增加 `syncSeq atomic.Int64`、`hookMu sync.RWMutex`、`onSyncDirty func()`，提供 `SetOnSyncDirty(fn func())`、`nextSyncSeq() int64` 与 `notifySyncDirty()`。
  - 在 `Open(dbPath)` 中调用 `ensureCloudSyncColumns(db)`：检查 `PRAGMA table_info(episodes)` 与 `PRAGMA table_info(upload_records)`，缺失哪列就 `ALTER TABLE ... ADD COLUMN ...` 补齐并建索引。
  - **历史存量回填序号初始化（关键）**：若检测到既有老库刚补上 `sync_seq`（或存在多行 `sync_seq <= 1` 且 `schema_meta` 尚无 `'pg_sync_seq_initialized'`），执行一次性 `UPDATE episodes SET sync_seq = rowid`、`UPDATE upload_records SET sync_seq = (SELECT COALESCE(MAX(sync_seq),0) FROM episodes) + rowid`，并写入 `schema_meta('pg_sync_seq_initialized', '1')`。启动时 `initSyncSeq()` 取 `MAX(episodes.sync_seq, upload_records.sync_seq)` 存入 `s.syncSeq`，确保老库每一行都有唯一递增 `sync_seq`，后台同步器从水位 `0` 分批扫描时绝不漏行或死循环！
- **扩展查询与响应具名结构体（`store.go`）**：
  - `StatsFilter`：补充 `ClientFilter string`（按客户端 `client_id` 或上传账号筛选），并将 `Uploaded` 注释说明支持 `all/yes/no/uploading/queued/failed/offline`。
  - `OverviewKPI`：补充 `UploadingCount int`、`QueuedCount int`、`FailedCount int`、`OfflineCount int`、`GlobalSpeedBPS float64`、`OnlineClientCount int`。
  - 新增 `ClientFilterOption struct { Value string; Label string }`，并在 `FilterOptions` 中增加 `Clients []ClientFilterOption`。
  - `EpisodeListItem`：补充 `LiveStatus`、`UploadProgress`、`TransferredBytes`、`UploadTotalBytes`、`UploadSpeedBPS`、`CurrentUploadFile`、`FailureStage`、`FailureReason`、`LiveUpdatedAt`、`SourceClientID`、`SourceHostname`、`SourceLocalIP`、`SourceUploadUsername`。

### 修改 `internal/statsdb/ingest.go` 与 `internal/statsdb/upload_store.go`

- **`SaveScanBatch`（目录扫描入库）**：
  - 查询既有行时一并读出 `oldLiveStatus, oldFailStage, oldFailReason, oldUploaded`。
  - 计算新的失败状态与实时状态：
    - 若 `ep.QC.Uploaded` 为真：`live_status = "completed"`、`upload_progress = 1`、`failure_stage = ""`、`failure_reason = ""`（已上传完成清空一切历史错误）。
    - 否则若 `ep.ScanStatus != "ok"`：`failure_stage = "scan"`，`failure_reason = ep.ScanError`（为空则填 `ep.ScanStatus`），`live_status = "error"`。
    - 否则若 `ep.QC.MetadataParseError != ""`：`failure_stage = "validate"`，`failure_reason = ep.QC.MetadataParseError`，`live_status = "error"`。
    - 否则（本次扫描与元数据完全正常）：若旧 `oldFailStage` 为 `"scan"` 或 `"validate"`，**自动清空** `failure_stage = ""`、`failure_reason = ""`（且若 `oldLiveStatus == "error"` 则恢复为 `"idle"`）；若旧 `oldFailStage` 为 `"upload"` 或 `"review_sync"`，则保留上传阶段既有状态等待重传清空。
  - 每条数据写入 `s.nextSyncSeq()`，事务提交成功后调用 `s.notifySyncDirty()`。
- **`MarkEpisodeUploaded` 与 `UpsertUploadedEpisode`**：
  - 统一置 `live_status = "completed"`、`upload_progress = 1`、`upload_speed_bps = 0`、`current_upload_file = ""`、`failure_stage = ""`、`failure_reason = ""`、`live_updated_at = now`、`sync_seq = s.nextSyncSeq()`，提交后调用 `s.notifySyncDirty()`。
- **`UpsertUploadRecord`（`upload_store.go`）**：
  - 写入 `sync_seq = s.nextSyncSeq()`，执行成功后调用 `s.notifySyncDirty()`。

### 新增 `internal/statsdb/cloud_sync_store.go`

封装全生命周期状态落库方法与同步器批量读取方法（所有入参均为具名结构体）：

- **`UploadLibrarySyncItem` & `SyncUploadLibraryBatch(items []UploadLibrarySyncItem) error`**：
  - 供「数据上传」页挂载/刷新目录完成后批量同步到本地 `episodes`（及 `episode_metadata`）：
  - 若 `episode_id` **已在 `episodes` 表中**：不覆盖已有的精确 `primary_duration_ns`、`primary_topic` 与已匹配的 `operator_code`；仅同步最新 `qc_status`、`uploaded`、以及校验错误（当 `item.ValidationError != ""` 且未上传时置 `failure_stage = "validate"`, `failure_reason = item.ValidationError`, `live_status = "error"`；当 `item.ValidationError == ""` 且原 `failure_stage IN ("validate", "scan")` 时自动清空 `failure_stage = ""`, `failure_reason = ""` 并恢复 `live_status`），递增 `sync_seq`。
  - 若 `episode_id` **尚不在 `episodes` 表中**：按无盘符 `relative_path`、`task_dir`（解析 `task_code`/`site_code`/`dir_operator_suffix` 归属人员）、采集起止时间与时长（`primary_topic = "upload_global"`, `primary_duration_ns = duration_ns`）、`qc_status`、`uploaded` 及校验错误直接插入 `episodes` 与 `episode_metadata`，递增 `sync_seq`。
- **`ManualReviewSyncRequest` & `SyncManualReviewState(req ManualReviewSyncRequest) error`**：
  - 供手动质检合格/不合格/撤销及云端质检同步状态变更时调用：更新 `episodes` 的 `qc_status`、`qc_status_source`、标记位、质检时间、质检员与 `episode_metadata` 中的 `qc_record_raw`/`meta_json_raw`；若 `req.ReviewSyncError != ""` 则记录 `failure_stage = "review_sync"`, `failure_reason = req.ReviewSyncError`；若同步成功或撤销重置且原 `failure_stage == "review_sync"` 则清空失败原因；递增 `sync_seq` 并触发 `notifySyncDirty()`。
- **`LiveUploadStateUpdate` & `UpdateEpisodeLiveUploadState(req LiveUploadStateUpdate) error`**：
  - 供上传队列状态跃迁（`queued` / `preparing` / `uploading` / `verifying` / `paused` / `cancelled` / `error` / `completed`）调用：
  - 若目标 `episode_id` 尚不在 `episodes` 中则先按 `req` 携带的摘要建行；
  - 当状态为 `queued` / `preparing` / `uploading` / `verifying` 时：更新 `live_status`、进度与字节数，若原 `failure_stage == "upload"` 则**自动清空** `failure_stage = ""`、`failure_reason = ""`；
  - 当状态为 `error` 时：置 `live_status = "error"`、`upload_speed_bps = 0`、`failure_stage = "upload"`、`failure_reason = req.ErrorMessage`；
  - 当状态为 `paused` 时：置 `live_status = "paused"`、`upload_speed_bps = 0`；
  - 当状态为 `cancelled` 时：置 `live_status = "idle"`、`upload_progress = 0`、`upload_speed_bps = 0`（若原 `failure_stage == "upload"` 一并清空）；
  - 当状态为 `completed` 时：置 `uploaded = 1`、`live_status = "completed"`、`upload_progress = 1`、`upload_speed_bps = 0`、`failure_stage = ""`、`failure_reason = ""`；
  - 递增 `sync_seq` 并触发 `notifySyncDirty()`。
- **增量同步读取与水位管理接口**：
  - `GetMetaValue(key string) (string, error)` / `SetMetaValue(key, value string) error`（读写 `schema_meta` 中的 `pg_synced_episode_seq`、`pg_synced_status_log_id`、`pg_synced_upload_record_seq`）。
  - `LoadUnsyncedEpisodes(afterSeq int64, limit int) ([]EpisodeSyncBundle, error)`：按 `sync_seq > afterSeq ORDER BY sync_seq ASC LIMIT ?` 批量读取 `episodes` 全列 + `episode_metadata` 全列 + 对应的 `episode_video_topics` 切片。
  - `LoadUnsyncedStatusLogs(afterID int64, limit int) ([]StatusLogSyncRow, error)`：按 `id > afterID ORDER BY id ASC LIMIT ?` 读取 `episode_status_logs`。
  - `LoadUnsyncedUploadRecords(afterSeq int64, limit int) ([]UploadRecordSyncRow, error)`：按 `sync_seq > afterSeq ORDER BY sync_seq ASC LIMIT ?` 读取 `upload_records`。
  - `CountPendingSync() (int, error)`：统计上述三类尚未同步到云端水位的总待推条数，供前端状态徽标展示。

### 修改 `internal/statsdb/query.go` 与 `internal/statsdb/export.go`

- `query.go`：
  - `QuerySummary` 增加统计本地 `UploadingCount`、`QueuedCount`、`FailedCount`（`failure_reason <> ''`）。
  - `QueryEpisodes` 与 `GetEpisodeDetail` 增加查询 `live_status, upload_progress, transferred_bytes, upload_total_bytes, upload_speed_bps, current_upload_file, failure_stage, failure_reason, live_updated_at`。
  - `buildFilterWhere` 中的 `filter.Uploaded` 除原有 `yes`/`no` 外，新增支持 `uploading`（`live_status IN ('preparing','uploading','verifying')`）、`queued`（`live_status = 'queued'`）、`failed`（`failure_reason <> '' OR live_status = 'error' OR scan_status <> 'ok'`）；`Keyword` 搜索增加 `OR failure_reason LIKE ?`。
- `export.go`：
  - 抽象具名结构体 `ExcelEpisodeRow` 与 `ExcelReportData`（含 `Operators []OperatorSummaryRow`、`DailyRows []DailyOperatorRow`、`Episodes []ExcelEpisodeRow`、`IncludeCloudColumns bool`）及通用函数 `WriteExcelReport(w io.Writer, data ExcelReportData) error`。
  - 当 `IncludeCloudColumns == false`（本地导出）时，保持原有 36 列完全不变（确保 `store_test.go` 100% 通过）；
  - 当 `IncludeCloudColumns == true`（云端导出）时，在第 37~41 列追加：`实时上传状态`、`上传进度`、`实时上传速度(MB/s)`、`失败原因`、`来源客户端`（其中失败原因非空时使用 `st.warn` 高亮样式）。

---

## 阶段三：新建云端 PostgreSQL 引擎包（`internal/cloudpg/`）

创建 `internal/cloudpg/` 包，职责清晰拆分为以下文件：

### `internal/cloudpg/config.go`
- 定义默认内置连接常量：
  ```go
  const (
      DefaultPGHost     = "10.20.100.10"
      DefaultPGPort     = 5432
      DefaultPGDatabase = "prt_galbot_task"
      DefaultPGUser     = "prt_galbot_task"
      DefaultPGPassword = "prt_galbot_task"
  )
  ```
- 提供 `DefaultDSN() string` 与 `ResolveDSN(cliFlag string) string`（优先 `cliFlag` -> `os.Getenv("MCAP_PG_DSN")` -> `DefaultDSN()`）。
- 连接池超时控制：`ConnectTimeout = 4s`，单次同步/查询语句 `context.WithTimeout(..., 8s)`，`MaxConns = 6`，确保云端网络不通时快速失败绝不卡死。

### `internal/cloudpg/identity.go`（配合 `machine_id_windows.go` / `machine_id_other.go`）
- `ResolveClientIdentity(appVersion string) ClientNodeIdentity`：
  - Windows 通过读取注册表或执行无弹窗读取 `MachineGuid`（或使用 `golang.org/x/sys/windows/registry`——注意检查 `go.mod` 已间接依赖 `golang.org/x/sys`！在 `machine_id_windows.go` 中直接用 `golang.org/x/sys/windows/registry` 读取 `LOCAL_MACHINE\SOFTWARE\Microsoft\Cryptography` 的 `MachineGuid`，零子进程开销！Linux 在 `machine_id_other.go` 中读 `/etc/machine-id` 或 `/var/lib/dbus/machine-id`，回退主机名+非回环网卡 MAC 地址），取 `sha256` 前 16 位十六进制作为稳定 `ClientID`（如 `node_a1b2c3d4e5f60718`）。
  - 主机名：`os.Hostname()`。
  - 局域网 IP：优先 `net.DialTimeout("udp", "10.20.100.10:5432", time.Second)` 获取本机路由出口 `LocalAddr().(*net.UDPAddr).IP.String()`（UDP Dial 不发网络包，微秒级拿到准确内网 IP），失败时回退遍历 `net.InterfaceAddrs()` 首个私有 IPv4。

### `internal/cloudpg/schema.go`
- 内嵌 [docs/postgres.md](postgres.md) 中的完整 DDL 与全部 `COMMENT ON TABLE / COMMENT ON COLUMN` 语句，提供 `EnsureSchema(ctx context.Context, pool *pgxpool.Pool) error`，在首次连通 PG 后自动执行一次。

### `internal/cloudpg/syncer.go`
- **`Manager`（云端同步与查询管理器）**：
  - 注入依赖：`Store *statsdb.Store`、`DSN string`、`AppVersion string`、可选账号状态获取函数 `AccountProvider func() CloudAccountBrief`、可选实时传输快照获取函数 `LiveTransferProvider func() LiveTransferReport`。
  - 注册 `store.SetOnSyncDirty(mgr.Wake)`。
  - 启动后台主循环 `runLoop()`（在独立 goroutine 中运行，`Close()` 时优雅退出）：
    - **连接与自动建表**：未建池或断线时尝试建池 + `Ping` + `EnsureSchema`；失败时记录 `lastError`、置 `online = false`，按 `3s -> 6s -> 15s -> 30s` 退避重试，**绝不影响本地业务**。
    - **增量数据批次同步（`flushLocalChanges`）**：
      - 按每批 `100` 条循环拉取 `LoadUnsyncedEpisodes` -> 在 PG 事务或 `pgx.Batch` 中执行防退化 `UPSERT mcap_episodes`、`UPSERT mcap_episode_metadata`、以及（仅当本次 `primary_topic NOT IN ('', 'upload_global')` 或云端尚无 Topic 明细时）刷新 `mcap_episode_video_topics` -> 成功后更新本地 `schema_meta('pg_synced_episode_seq')`。
      - 批量拉取 `LoadUnsyncedStatusLogs` -> `INSERT INTO mcap_episode_status_logs ... ON CONFLICT (client_id, local_log_id) DO NOTHING` -> 更新 `pg_synced_status_log_id`。
      - 批量拉取 `LoadUnsyncedUploadRecords` -> `INSERT INTO mcap_upload_records ... ON CONFLICT (source_id, upload_id) DO UPDATE ...` -> 更新 `pg_synced_upload_record_seq`。
    - **实时上传速度与心跳循环**：
      - 当 `LiveTransferProvider` 返回存在在途活跃上传任务（或刚从活跃变为 0 的首轮收尾）时，每 **3 秒** 向 PG 批量更新：
        1. `UPSERT mcap_client_nodes`（更新 `hostname`、`local_ip`、`upload_user_id`、`upload_username`、`supplier`、`active_uploads`、`queued_uploads`、`total_speed_bps`、`last_heartbeat_at = NOW()`）；
        2. 批量刷新在途条目的 `mcap_episodes`（`live_status`、`upload_progress`、`transferred_bytes`、`upload_total_bytes`、`upload_speed_bps`、`current_upload_file`、`source_client_id`、`source_hostname`、`source_local_ip`、`source_upload_username`、`live_updated_at = NOW()`，并清空 `failure_stage=''`、`failure_reason=''`）。
      - 空闲无在途上传任务时，每 **15 秒** 更新一次 `mcap_client_nodes` 节点心跳（`active_uploads = 0`, `total_speed_bps = 0`, `last_heartbeat_at = NOW()`）。
- **防退化 `UPSERT mcap_episodes` 核心 SQL 逻辑**：
  ```sql
  -- 定义精确扫描判定：原有记录是否已具备精确主视频 Topic 时长
  -- has_exact_old := (mcap_episodes.primary_topic <> '' AND mcap_episodes.primary_topic <> 'upload_global' AND mcap_episodes.primary_duration_ns > 0)
  -- is_coarse_new := (EXCLUDED.primary_topic IN ('', 'upload_global'))
  primary_topic = CASE
      WHEN mcap_episodes.primary_topic NOT IN ('', 'upload_global') AND mcap_episodes.primary_duration_ns > 0
           AND EXCLUDED.primary_topic IN ('', 'upload_global')
      THEN mcap_episodes.primary_topic
      ELSE EXCLUDED.primary_topic
  END,
  primary_duration_ns = CASE
      WHEN mcap_episodes.primary_topic NOT IN ('', 'upload_global') AND mcap_episodes.primary_duration_ns > 0
           AND EXCLUDED.primary_topic IN ('', 'upload_global')
      THEN mcap_episodes.primary_duration_ns
      ELSE EXCLUDED.primary_duration_ns
  END,
  operator_code = CASE
      WHEN (EXCLUDED.operator_code = '' OR EXCLUDED.operator_code = '未分配')
           AND mcap_episodes.operator_code NOT IN ('', '未分配')
      THEN mcap_episodes.operator_code
      WHEN mcap_episodes.operator_source IN ('disk_schedule', 'db_schedule')
           AND EXCLUDED.operator_source NOT IN ('disk_schedule', 'db_schedule')
      THEN mcap_episodes.operator_code
      ELSE EXCLUDED.operator_code
  END,
  uploaded = CASE
      WHEN mcap_episodes.uploaded = 1 THEN 1
      ELSE EXCLUDED.uploaded
  END,
  live_status = CASE
      WHEN mcap_episodes.uploaded = 1 AND EXCLUDED.uploaded = 0 THEN 'completed'
      ELSE EXCLUDED.live_status
  END,
  failure_stage = CASE
      WHEN mcap_episodes.uploaded = 1 OR EXCLUDED.uploaded = 1 THEN ''
      ELSE EXCLUDED.failure_stage
  END,
  failure_reason = CASE
      WHEN mcap_episodes.uploaded = 1 OR EXCLUDED.uploaded = 1 THEN ''
      ELSE EXCLUDED.failure_reason
  END
  ```

### `internal/cloudpg/query.go` 与 `internal/cloudpg/export.go`
- **30 秒无心跳离线 SQL 表达式（统一复用）**：
  ```sql
  CASE
      WHEN uploaded = 1 THEN 'completed'
      WHEN live_status IN ('preparing', 'uploading', 'verifying')
           AND live_updated_at < NOW() - INTERVAL '30 seconds' THEN 'offline'
      ELSE live_status
  END
  ```
  有效上传速度表达式：
  ```sql
  CASE
      WHEN live_status IN ('preparing', 'uploading', 'verifying')
           AND live_updated_at >= NOW() - INTERVAL '30 seconds' THEN upload_speed_bps
      ELSE 0
  END
  ```
- 提供与 `statsdb.Store` 对齐的云端查询与导出方法（返回相同的 `statsdb.StatsSummaryResponse`、`statsdb.EpisodeListResponse`、`statsdb.EpisodeDetailResponse`）：
  - `StatusSnapshot() CloudSyncStatusResponse`（返回 `Online`、`DatabaseLabel`、`ClientID`、`Hostname`、`LocalIP`、`PendingSyncCount`、`LastSyncedAt`、`LastError`、`OnlineClients`）。
  - `QuerySummary(ctx context.Context, filter statsdb.StatsFilter) (statsdb.StatsSummaryResponse, error)`（严格按 `primary_duration_ns` 汇总 KPI 与 `Operators`，同时从 `mcap_client_nodes` 统计 `last_heartbeat_at >= NOW() - INTERVAL '45 seconds'` 的在线客户端数量与全局实时总上传速率，并构建 `Options.Clients` 列表，展示格式如 `主机名 (10.20.x.x · 账号)`）。
  - `QueryEpisodes(ctx context.Context, filter statsdb.EpisodeListFilter) (statsdb.EpisodeListResponse, error)`（支持按 `Uploaded` 筛选 `yes` / `no` / `uploading` / `queued` / `failed` / `offline`，按 `ClientFilter` 匹配 `source_client_id = $N OR source_upload_username = $N`，支持按 `operate_time`、`primary_duration_ns`、`upload_speed_bps`、`live_updated_at`、`operator_code`、`qc_status` 排序）。
  - `GetEpisodeDetail(ctx context.Context, episodeID string) (statsdb.EpisodeDetailResponse, error)`。
  - `WriteStatsExcel(ctx context.Context, w io.Writer, filter statsdb.StatsFilter) error`（查询云端汇总、每日人员统计及明细列表，调用 `statsdb.WriteExcelReport(..., IncludeCloudColumns: true)` 生成 4-Sheet `.xlsx`）。

---

## 阶段四：打通上传与质检全生命周期钩子（`internal/uploader/` 与 `main.go`）

在不破坏 `uploader` 模块内聚性的前提下，在 `internal/uploader/manager.go` 中将以下生命周期事件实时落入 `m.store`（`m.store == nil` 时自动跳过，保持全部既有单元测试零改动通过）：

- **挂载目录扫描与刷新完成时**：
  - 位置：`NewManager` 启动后台恢复挂载目录扫描完成处（约 310 行）、`OpenRoot`（约 890 行）、`AddRoot`（约 918 行）、`RefreshLibrary`（约 1332 行）。
  - 动作：调用辅助方法 `m.syncLibraryToStatsStore(snap)`，将 `snap.Episodes` 转换为 `[]statsdb.UploadLibrarySyncItem` 调用 `m.store.SyncUploadLibraryBatch(items)`（包含正常条目与 `row.Error != ""` 的目录校验异常条目，修复后重扫 `row.Error == ""` 自动清空本地与云端 `validate` 失败原因）。
- **手动质检提交与撤销时**：
  - 位置：`ManualReview`（约 2966 行）与 `UndoManualReviewWithOptions`（约 3044 行），以及 `CloudClient` 后台 `flushPendingReviews` 产生 `400/409/422` 失败或同步成功 `SaveReviewCache` 时。
  - 动作：调用 `m.store.SyncManualReviewState(...)` 实时更新本地 `episodes` 的质检状态、质检员、原文及 `review_sync` 阶段失败原因（同步成功后自动清空）。
- **上传任务状态跃迁时**：
  - 位置：在 `NewManager` 的 `CloudClientOptions.OnTaskChange`（或封装统一的 `m.syncTaskStateToStore(id string)`）：
  - 当 `m.cloud.GetUploadState(id)` 状态变为 `queued`、`preparing`、`uploading`、`verifying`、`paused`、`cancelled`、`error`、`completed`（以及 `DeleteUploadState` 移除未完成任务回到 `idle`）时，调用 `m.store.UpdateEpisodeLiveUploadState(...)`。
  - 效果：一旦某条失败数据重新入队/开传或完成，本地 SQLite 的 `failure_reason` 立即清空并触发 `notifySyncDirty()` 同步清空云端 PG；一旦上传报错，本地 SQLite 立即记录 `failure_stage = "upload"` 与 `failure_reason = st.Error` 并同步至云端 PG。
- **实时上传速度与在途进度对外提供快照**：
  - 在 `uploader.Manager` 新增只读方法 `CaptureLiveTransferReport() LiveTransferReport`：读取当前客户端登录账号摘要（`UserID`、`Username`、`Supplier`、`SupplierAbbr`）、全局 `meter.SpeedWindow(5.0)` 实时总速率、活跃数、队列数，以及当前 `m.active` / `m.finalizing` 在途任务的 `(EpisodeID, Status, Progress, TransferredBytes, TotalBytes, SpeedBytesPerSecond, CurrentFile)` 切片，供 `cloudpg.Manager` 每 3 秒无锁采集并批量刷新至云端 PG。
- **`main.go` 组装与优雅关闭**：
  - 新增可选 CLI 参数 `pgDSN := flag.String("pg-dsn", "", "PostgreSQL 云端集中统计连接串（默认使用内置 10.20.100.10:5432 配置）")`。
  - 初始化 `cloudPG := cloudpg.NewManager(cloudpg.ManagerOptions{ Store: store, DSN: cloudpg.ResolveDSN(*pgDSN), AppVersion: appVersion, ... })`，绑定 `uploadMgr.CaptureLiveTransferReport`。
  - 在安全退出流程中，先 `uploadMgr.Cancel()`，再 `cloudPG.Close()`（释放 PG 连接池与后台协程），确保退出迅速干净。

---

## 阶段五：新增云端统计与导出 HTTP 接口（`internal/server/`）

- 在 `server.Config` 中增加 `CloudPG *cloudpg.Manager` 字段；`/api/config` 的 `configResponse` 中可选补充 `cloudPgEnabled bool`。
- 新增 `internal/server/cloud_stats_api.go`，在 `NewHandler` 中注册以下路由：
  - `GET /api/cloud-stats/status`：返回 `CloudPG.StatusSnapshot()`（包含 `online`、`pendingSyncCount`、`onlineClientCount`、`lastSyncedAt`、`lastError`、`hostname`、`localIp`；当 PG 离线时仍返回 `200 OK` + `online: false`，前端据此平滑展示离线提示而不弹致命红框）。
  - `POST /api/cloud-stats/sync`：手动触发一次 `CloudPG.SyncNow(r.Context())` 立即补推并返回最新 `StatusSnapshot()`。
  - `GET /api/cloud-stats/summary`：解析筛选参数（复用并扩展 `parseStatsFilter(r)` 增加 `client` 参数），调用 `CloudPG.QuerySummary(r.Context(), filter)`；若 PG 当前离线不可达，返回 `503 Service Unavailable` 及清晰中文提示 `"云端数据库暂不可用（不影响本地记录，恢复连接后自动同步）"`。
  - `GET /api/cloud-stats/episodes`：分页与排序明细查询，调用 `CloudPG.QueryEpisodes(r.Context(), filter)`。
  - `GET /api/cloud-stats/episodes/{episodeId}`：单条全量详情查询，调用 `CloudPG.GetEpisodeDetail(r.Context(), episodeID)`。
  - `GET /api/cloud-stats/export/report.xlsx`：输出文件名 `mcap-cloud-duration-report.xlsx`，调用 `CloudPG.WriteStatsExcel(r.Context(), w, parseStatsFilter(r))`。

---

## 阶段六：开发前端「人员时长统计」云端子 Tab 与实时看板（`web/`）

严格遵循 `AGENTS.md` 前端开发规范与 **Modern Web Guidance**（语义化 `tablist`、`[aria-selected="true"]` 非纯色形状指示、`@media (prefers-reduced-motion: no-preference)`、`tabular-nums`、无闪烁保留滚动位置更新）：

### 修改 `web/index.html`
- 在 `#statsPanel .stats-toolbar` 顶部新增子 Tab 切换栏与云端同步状态条：
  - 子 Tab 容器：`<div class="stats-scope-tabs" role="tablist" aria-label="统计数据范围">`，内含：
    - `<button type="button" id="statsSubTabLocalBtn" role="tab" aria-selected="true" class="stats-subtab-btn">本地统计</button>`
    - `<button type="button" id="statsSubTabCloudBtn" role="tab" aria-selected="false" class="stats-subtab-btn">云端汇总</button>`
  - 右侧云端连接与同步徽标区：展示 `#statsCloudSyncBadge`（如 `云端在线 · 已同步` / `云端离线 · 待同步 N 条`）、手动同步按钮 `#statsSyncNowBtn`。
- 在 `#statsPanel` 的 KPI 区域下方或同行增加云端实时传输概览条 `#statsCloudLiveStrip`（仅在「云端汇总」子 Tab 显示，或在本地/云端均按需展示实时指标）：显示**正在上传条数**、**实时总上传速度（MB/s）**、**排队条数**、**失败异常条数**（点击可一键筛选失败项）、**在线客户端电脑数**。
- 扩展筛选表单 `#statsFilterForm`：
  - 将 `#statsUploadedSelect`（「上传状态」）选项升级为：
    - `""`：全部状态
    - `"yes"`：已上传
    - `"uploading"`：正在上传
    - `"queued"`：排队等待
    - `"failed"`：失败异常
    - `"offline"`：连接中断/离线（云端模式可用）
    - `"no"`：未上传
  - 在高级筛选（或云端模式主筛选行）新增 `#statsClientField` / `#statsClientSelect`（「客户端 / 上传账号」，云端子 Tab 下显示，本地子 Tab 隐藏）。
  - 在排序下拉 `#statsSortSelect` 中增加云端实用排序项：`upload_speed_bps:desc`（实时上传速度从高到低）、`live_updated_at:desc`（状态最近更新）。

### 修改 `web/js/app/context.js`、`web/js/stats.js`、`web/css/stats.css`
- **数据源模式切换（`state.statsScope = "local" | "cloud"`）**：
  - `local` 模式请求 `/api/stats/*`，显示「扫描磁盘入库」与「排班配置」按钮；
  - `cloud` 模式请求 `/api/cloud-stats/*`，隐藏仅本机操作的「扫描磁盘入库」与「排班配置」按钮以及排班未覆盖横幅（排班已作废），导出按钮指向 `/api/cloud-stats/export/report.xlsx?...`。
  - 子 Tab 按钮绑定点击与 `ArrowLeft` / `ArrowRight` 键盘焦点切换。
- **5 秒静默自动刷新（防抖、无闪烁、保滚动位置）**：
  - 当 `state.activeTab === "stats" && state.statsScope === "cloud"` 且 `document.visibilityState === "visible"` 且详情弹窗未打开时，启动 5 秒定时器静默刷新 `status` + `summary` + `episodes`（使用 `silent = true` 参数，不清空旧表格显示 loading，而是在新数据返回后记录 `.episodes-table-wrapper` 与 `.operators-table` 父容器的 `scrollTop` / `scrollLeft`，完成 DOM 更新后立即还原滚动位置）。
  - 切回本地子 Tab、切到扫描/上传主 Tab 或页面隐藏时立即停止云端轮询定时器并取消未完成请求。
  - 同时每当在本地子 Tab 打开统计页时，也轻量查询一次 `/api/cloud-stats/status` 更新右上角云端同步状态徽标。
- **明细表与详情弹窗实时状态、速度、失败原因、来源电脑展示**：
  - 明细表在「质检与上传」列（或独立「实时状态与原因」列 + 云端模式下的「来源电脑」列）清晰呈现：
    - `uploading` / `preparing` / `verifying`：蓝色动态胶囊 `正在上传 68% · 45.2 MB/s`（Preparing 显示 `准备中`，Verifying 显示 `校验确认中`）；
    - `queued`：灰色胶囊 `排队中`；
    - `offline`：橙色警示胶囊 `连接中断`；
    - `error` 或 `failureReason` 非空：红色高亮胶囊 `失败` + 直接单行省略展示 `failureReason`（`title` 悬停展示完整错误文本，点击「详情」可复制完整失败原因）；
    - `uploaded` / `completed`：绿色胶囊 `已上传`；
  - 云端模式下展示来源电脑：`sourceHostname` + `sourceLocalIp` + `sourceUploadUsername`（如 `DESKTOP-01 (10.20.1.15) · galbot_qc1`）。
  - `renderEpisodeDetailBody(d)` 详情弹窗顶部新增「云端实时状态与来源节点」分组（展示实时状态、传输进度与字节数、实时上传速度、失败阶段、完整失败原因、来源客户端主机名 / 局域网 IP / 上传账号 / 最近心跳时间）。

---

## 阶段七：文档更新与全量验收命令

### 文档同步
- 保留并核对 [docs/postgres.md](postgres.md) 与原 [docs/database.md](database.md)、[docs/stats.md](stats.md) 的交叉引用。
- 在 [AGENTS.md](../AGENTS.md) 的目录结构说明与「5. 持续改进记录」顶部补充新增 `internal/cloudpg` 云端 PostgreSQL 集中同步模块与「人员时长统计」云端子 Tab 的简明记录。

### 必跑验收命令清单

执行 AI 完成代码编写后，必须依次运行以下全部命令并确保零报错通过：

```powershell
# 1. 前端全部 ES Module 脚本语法静态检查
Get-ChildItem -Path web -Recurse -Filter *.js | ForEach-Object { Get-Content -Raw -Encoding UTF8 $_.FullName | node --check --input-type=module; if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE } }

# 2. 全量 Go 单元测试（含新增的本地无损迁移、失败原因自动清空、多端防退化合并及 Excel 导出测试）
go test -count=1 ./...

# 3. Windows 纯静态无 CGO 编译校验
$env:CGO_ENABLED="0"; $env:GOOS="windows"; $env:GOARCH="amd64"; go build -trimpath -buildvcs=false -ldflags="-s -w -buildid=" -o mcap-time.exe .

# 4. Linux 纯静态无 CGO 交叉编译校验
$env:CGO_ENABLED="0"; $env:GOOS="linux"; $env:GOARCH="amd64"; go build -trimpath -buildvcs=false -ldflags="-s -w -buildid=" -o mcap-time .
```

### 线上 PostgreSQL 库验收项
- 验证 `10.20.100.10:5432` 的 `prt_galbot_task` 库中已生成全部 6 张 `mcap_*` 表；
- 查询 `pg_catalog.pg_description` 验证 6 张表的表级注释与每一个字段的列级中文注释均非空；
- 启动编译后的程序验证本地已有 SQLite 历史数据能自动回填同步至 `mcap_episodes`，且模拟断网/错误 DSN 时本地扫描、质检、统计与上传均零报错正常运行。
