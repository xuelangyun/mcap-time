# SQLite Schema v3 数据库架构与生命周期

本文档记录 `mcap-time` 的本地 SQLite 数据库完整设计（当前版本 `CurrentSchemaVersion = "3"`，定义位于 [store.go](../internal/statsdb/store.go)，读写与统计查询分布于 [upload_store.go](../internal/statsdb/upload_store.go)、[cloud_sync_store.go](../internal/statsdb/cloud_sync_store.go)、[ingest.go](../internal/statsdb/ingest.go)、[query.go](../internal/statsdb/query.go)）。

> 云端集中存储与多客户端实时汇总采用 PostgreSQL（6 张 `mcap_*` 表），完整表结构、防退化合并与心跳超时规则见 [PostgreSQL 云端集中数据库架构](postgres.md)；本地 SQLite v3 保持 15 张业务表不变，通过 `ensureCloudSyncColumns` 无损补齐 `episodes` 的实时状态/失败原因/`sync_seq`/行级同步标记（`pg_synced`、`pg_synced_seq`、`pg_synced_at`）与 `upload_records.sync_seq` 列，并在 `schema_meta` 维护增量同步水位。

所有连接均启用 `PRAGMA foreign_keys = ON` 与 `PRAGMA busy_timeout = 5000`，底层驱动固定使用纯 Go 的 `modernc.org/sqlite`（`"sqlite"`），严禁引入任何需要 CGO 的依赖。

---

## 1. 全量 15 张业务表总览

Schema v3 在 v2 基础上将原本塞在 `upload_accounts` 里的多条目大 JSON 拆分为行级表 **`upload_tasks`** 与 **`upload_reviews`**，共 **「核心扫描统计域（7 张）」** 与 **「独立数据上传域（8 张）」**，且 `schemaDDL` 为**每一张表和每一个字段保留了 `-- 中文注释`**。

### 1.1 核心扫描与人员统计域（7 张）

| 表名 | 主键 | 核心用途 |
| --- | --- | --- |
| `schema_meta` | `key` | 记录当前数据库 Schema 版本号（`schema_version = '3'`）、无损迁移初始化标志及云端 PG 增量同步水位（`pg_synced_episode_seq` / `pg_synced_status_log_id` / `pg_synced_upload_record_seq`） |
| `schedule_rules` | `id` (自增) | 存储界面维护或导入的人员工作时间排班规则（支持具体日期覆盖与跨午夜区间） |
| `scan_runs` | `id` (自增) | 扫描批次记录，保存剥离盘符后的扫描相对路径、排班来源、增改与缓存命中数及耗时 |
| `episodes` | `episode_id` | **单条数据主表**（以文件夹名为全局唯一主键）：仅保留高频筛选与汇总列，包括无盘符相对路径、操作时间、归属人员、排班告警、MCAP 特征、`primary_duration_ns`（唯一统计口径）、质检标识、上传回执摘要、实时状态与失败原因（`live_status`/`failure_stage`/`failure_reason`）、本地变更序号 `sync_seq` 与行级云端已同步标记（`pg_synced`/`pg_synced_seq`/`pg_synced_at`）；配组合索引 `(operate_date, operator_code)`、`(qc_status, uploaded)` 及单列索引 `live_status`、`sync_seq`、`pg_synced` |
| `episode_metadata` | `episode_id` | **元数据原文附属表**（外键级联删除）：剥离长文本与大 JSON（`fin_files_json`、`qc_record_raw`、`meta_json_raw`、`collection_items_json`、`versions_json`、`upload_receipt_raw`、`task_instruction` 等） |
| `episode_video_topics` | `(episode_id, topic)` | **多视频 Topic 明细表**（外键级联删除）：保存每条数据内所有视频通道的首尾帧时间、帧数、时长及 `is_primary` 主通道标志 |
| `episode_status_logs` | `id` (自增) | 状态变更静默审计表：仅当 `qc_status`、`operator_code` 或 `relative_path` 实际发生变更时追加变更前后对照记录 |

### 1.2 独立数据上传域（8 张）

| 表名 | 主键 | 核心用途 |
| --- | --- | --- |
| `upload_settings` | `id` (固定 `1`) | 全局上传设置单行表：`api_url`、`client_version`（默认 `1.2.19`）、`auto_follow_version`（自动跟随云端版本策略，0/1）、`use_internal_endpoint`、`concurrency`（1~6）、`net_wait_minutes` |
| `upload_directories` | `id` (自增) + 唯一 `root_path` | 多目录上传根目录表：按添加顺序持久化已挂载的采集根目录绝对路径，启动时自动恢复 |
| `upload_accounts` | `user_id` | 云端账号会话表（轻量）：`username`、`supplier`、`supplier_abbr`、`is_active`、设备凭据载荷、`review_count`、`statistics_json` |
| `upload_tasks` | `(user_id, source_id)` | **上传任务实时状态表（行级，外键级联删除）**：每条数据一行，显式列存储 `status`、`upload_id`、`prefix`、`progress`、`transferred_bytes`、`total_bytes`、`retry_count`、`manual_retry_only`、`retry_at_unix_ms`、`error_message`、`completed_at` 等，支持单行 `UPSERT` 与按状态索引查询 |
| `upload_reviews` | `(user_id, source_id)` | **质检记录同步状态表（行级，外键级联删除）**：以 `sync_status`（`pending` / `synced` / `failed`）统一管理待同步队列（按 `seq` 升序 FIFO）、云端已确认 review 缓存与 `400/409/422` 同步失败隔离项 |
| `upload_sts_credentials` | `user_id` | 当前账号最近获取的 OSS 授权凭据缓存：`episode_id`、`authorized_at`、`upload_id`、`prefix`、`bucket`、`region`、`endpoint`、`access_key_id`、`access_key_secret`、`security_token` |
| `upload_records` | `id` (自增) + 唯一索引 `(source_id, upload_id)` | 上传任务全量审计与 JSON 表：记录任务元信息、`status`（`authorized`/`uploading`/`completed`/`error`）、`resumed`、`file_count`、`total_bytes`、`duration_seconds`、`elapsed_ms`、增量同步序号 `sync_seq`（配索引 `idx_upload_records_sync_seq`），以及完整的 `meta_json`、`qc_record_json`、`manifest_json`、`receipt_json` |
| `upload_metadata_backups` | `id` (自增) | 元数据防损两阶段日志与云端恢复备份表：替代原 `metadata-recovery/` 散落 JSON 文件，按 `directory_hash + backup_kind`（`pending_save`/`before_qc`/`cloud_meta_recovery`/`cloud_quality_recovery`）追踪 `before_*`/`after_*` 文本与审计 JSON |

### 1.3 网盘上传域（5 张，无损扩展，详见 [netdisk-upload.md](netdisk-upload.md)）

| 表名 | 主键 | 核心用途 |
| --- | --- | --- |
| `netdisk_settings` | `key` | 键值表：保存网盘全局配置 JSON（含自动接力开关、默认云端路径与哈希去重开关）、AES-256-GCM 凭据主密钥（`enc_key`）、可选自定义 SDK 凭据与安全退出续传点（`resume_state`） |
| `netdisk_accounts` | `id` (UUID) | 多网盘账号表：支持密码登录与 AK/SK 两种模式，密码与 SecretKey 密文存储且留空更新保留原密文，支持一键切换活跃账号 |
| `netdisk_bookmarks` | `id` | 常用云端目标目录书签表（含 `remote_space` 与 `remote_file_id`，默认预置 `/backup` 书签） |
| `netdisk_task_records` | `id` (自增) | 网盘同步目录与上传历史任务记录及进度快照，支持筛选与 CSV 导出 |
| `netdisk_file_hashes` | `(content_sha256, dest_key)` | **网盘已上传文件哈希去重表**：记录主 `*FIN.mcap` 的全量 SHA-256 与 MD5（对齐 SiMiYun 云端 `NeedHash`），支持跨重命名/跨目录/跨批次识别并跳过重复上传 |

---

## 2. 与 MCAP-Inspector（exe）持久化逻辑对照表

> 供后续对照新版 `MCAP-Inspector-*.exe`（Electron `src/cloud.cjs`、`src/uploads.cjs`、`src/upload-directories.cjs`）同步升级时快速定位使用。

| MCAP-Inspector (exe) 文件 / 字段 / 方法 | `mcap-time` SQLite 表 / 列 / Go 方法 | 语义与写入粒度说明 |
| --- | --- | --- |
| `userData/device.json` (`credential`) | `upload_accounts` (`is_active=1`, `device_credential_encoded`) | 登录保存、退出调 `DeactivateUploadAccount` 清空凭据并置 `is_active=0` |
| `userData/cloud-state.json` 顶层 (`ownerId`, `reviewCount`) + `state.statistics` | `upload_accounts` (`user_id`, `review_count`, `statistics_json`) | 仅在登录/注册/退出或云端返回新 `statistics` 时调用 `persistAccountMeta()` 更新 |
| `userData/account-<userId>.json` 切号归档 | 无需文件搬运：所有行级表按 `user_id` 隔离 | 切换登录直接按 `user_id` 从 `upload_accounts` + `upload_tasks` + `upload_reviews` 恢复 |
| `cloud.cjs: local.uploads[id]` + `uploadProgress(id, patch)` | 内存 `CloudClient.local.Uploads[id]`（`UpdateUploadState(..., persist=false)`） | **高频进度只改内存 + SSE 推送 + 5s 节流上报云端，零写库**，与 exe 完全一致 |
| `cloud.cjs: local.uploads[id]` + `uploadState(id, patch)` | `upload_tasks` 表 + `store.UpsertUploadTask`（`UpdateUploadState(..., persist=true)`） | **仅在状态跃迁（queued/preparing/uploading/completed/error/paused）时单行 UPSERT** |
| `cloud.cjs: local.pendingReviews` + `recordReview()` | `upload_reviews` (`sync_status='pending'`, `seq` FIFO) + `store.UpsertUploadReview` | `LoadUploadReviewsByUser` 按 `seq ASC` 还原 FIFO 队列顺序 |
| `cloud.cjs: local.reviews[id]` + `acceptAutomatically()` / `flushPendingReviews()` 成功 | `upload_reviews` (`sync_status='synced'`, `review_id`, `review_json`) + `store.UpsertUploadReview` | 单行状态流转，自动取代同 `source_id` 的 `pending`/`failed` 行 |
| `cloud.cjs: local.reviewSyncFailures[id]` + `flushPendingReviews()` 400/409/422 | `upload_reviews` (`sync_status='failed'`, `error_code`, `error_message`, `submission_json`) | 单行隔离失败项，保留原始提交载荷以便修复 |
| `cloud.cjs: reopenReview(id)` 删除状态 | `store.DeleteUploadTask` + `store.DeleteUploadReview` | 按 `(user_id, source_id)` 精准删除单行 |
| `userData/upload-directories.json` | `upload_directories` 表 | 按 `id` 顺序恢复挂载根目录 |
| `userData/upload-settings.json` / `cloud-settings.json` | `upload_settings` 单行表（`id=1`） | 默认 `client_version='1.2.19'` |

---

## 3. 实体关系图（ER Diagram）

```mermaid
erDiagram
    %% 数据库元信息表
    schema_meta {
        TEXT key PK "元信息键，如 schema_version"
        TEXT value "元信息值，当前为 3"
        TEXT updated_at "最近更新时间"
    }
    %% 扫描批次记录表
    scan_runs {
        INTEGER id PK "批次自增主键"
        TEXT scan_relative_path "剥离盘符后的扫描相对路径"
        INTEGER total_scanned "本次扫描数据总条数"
        INTEGER inserted_count "本次新增入库条数"
        INTEGER updated_count "本次更新覆盖条数"
    }
    %% 人员工作时间排班规则表
    schedule_rules {
        INTEGER id PK "规则自增主键"
        TEXT work_date "生效日期（支持具体日期或通配）"
        TEXT operator_code "采集人员工号/代号"
        INTEGER start_minute "班次开始分钟数（0~1440）"
        INTEGER end_minute "班次结束分钟数（支持跨午夜）"
    }
    %% 单条采集数据主表
    episodes {
        TEXT episode_id PK "单条数据全局唯一主键（文件夹名）"
        TEXT relative_path "无盘符正斜杠相对路径"
        TEXT source_bucket "来源桶/分类目录"
        TEXT operator_code "归属采集人员代号"
        TEXT primary_topic "主视频通道 Topic"
        INTEGER primary_duration_ns "主通道时长纳秒（唯一统计口径）"
        TEXT qc_status "质检状态（pass/fail/pending）"
        INTEGER uploaded "是否已上传（0未传/1已传）"
        TEXT live_status "实时上传与处理状态（idle/queued/uploading/error/completed等）"
        TEXT failure_stage "失败所属阶段（scan/validate/review_sync/upload）"
        TEXT failure_reason "统一失败原因（修复或重传成功后自动清空）"
        INTEGER sync_seq "本地变更递增序号（PG增量同步水位）"
        INTEGER pg_synced "是否已同步至云端PG（0待同步/1云端已同步）"
        INTEGER pg_synced_seq "云端PG已确认同步的本地变更序号"
        TEXT pg_synced_at "最近一次同步至云端PG的时间"
        INTEGER last_scan_run_id "最近一次更新该记录的扫描批次ID"
    }
    %% 单条数据元数据原文附属表
    episode_metadata {
        TEXT episode_id PK,FK "关联 episodes.episode_id（级联删除）"
        TEXT fin_files_json "FIN 文件列表及校验信息 JSON"
        TEXT qc_record_raw "qc_record.json 原文"
        TEXT meta_json_raw "meta.json 原文"
        TEXT upload_receipt_raw ".qc_upload.json 上传回执原文"
    }
    %% 多视频 Topic 明细表
    episode_video_topics {
        TEXT episode_id PK,FK "关联 episodes.episode_id（级联删除）"
        TEXT topic PK "视频通道 Topic 名称"
        INTEGER duration_ns "该通道录制时长（纳秒）"
        INTEGER frame_count "该通道总帧数"
        INTEGER is_primary "是否为主视频通道（0/1）"
    }
    %% 状态变更静默审计日志表
    episode_status_logs {
        INTEGER id PK "审计日志自增主键"
        TEXT episode_id "关联数据文件夹名"
        TEXT old_qc_status "变更前质检状态"
        TEXT new_qc_status "变更后质检状态"
        TEXT old_operator_code "变更前归属人员"
        TEXT new_operator_code "变更后归属人员"
    }
    %% 全局上传设置单行表
    upload_settings {
        INTEGER id PK "固定主键（CHECK id=1）"
        TEXT api_url "云端服务根地址"
        TEXT client_version "兼容客户端版本号（默认 1.2.19）"
        INTEGER auto_follow_version "是否自动跟随云端版本策略（0/1）"
        INTEGER use_internal_endpoint "是否优先使用阿里云 OSS 内网端点（0/1）"
        INTEGER concurrency "同时上传数据包并发数（1~6）"
        INTEGER net_wait_minutes "断网自动等待恢复上限（分钟）"
    }
    %% 多目录上传根目录持久化表
    upload_directories {
        INTEGER id PK "目录自增主键"
        TEXT root_path UK "已挂载采集根目录绝对路径（唯一）"
        TEXT added_at "挂载添加时间"
    }
    %% 云端账号会话表
    upload_accounts {
        TEXT user_id PK "云端用户唯一 ID"
        TEXT username "登录用户名"
        TEXT supplier_abbr "供应商缩写（用于 OSS 路径前缀）"
        INTEGER is_active "是否为当前激活账号（0/1）"
        INTEGER review_count "累计提交质检计数"
        TEXT statistics_json "最近云端统计摘要 JSON"
    }
    %% 上传任务实时状态表（行级）
    upload_tasks {
        TEXT user_id PK,FK "关联 upload_accounts.user_id（级联删除）"
        TEXT source_id PK "归一化条目两级 ID（task/uuid）"
        TEXT episode_id "数据 UUID 文件夹名"
        TEXT status "任务状态（queued/uploading/completed/error等）"
        TEXT upload_id "云端授权 ID"
        REAL progress "传输进度（0..1）"
        INTEGER retry_count "连续自动重试次数"
        INTEGER manual_retry_only "需人工修正标记（0/1）"
    }
    %% 质检记录同步状态表（行级）
    upload_reviews {
        TEXT user_id PK,FK "关联 upload_accounts.user_id（级联删除）"
        TEXT source_id PK "归一化条目 ID（task/uuid）"
        TEXT sync_status "同步状态（pending/synced/failed）"
        TEXT review_id "云端确认 reviewId"
        TEXT error_code "同步失败错误码"
        INTEGER seq "待同步 FIFO 顺序号"
    }
    %% 当前账号最新 OSS STS 授权缓存表
    upload_sts_credentials {
        TEXT user_id PK "关联 upload_accounts.user_id"
        TEXT episode_id "本次授权对应的数据 ID"
        TEXT upload_id "云端分配的上传任务 ID"
        TEXT prefix "OSS 目标存储前缀"
        TEXT access_key_id "STS 临时 AccessKeyId"
        TEXT access_key_secret "STS 临时 AccessKeySecret"
        TEXT security_token "STS 临时安全令牌"
    }
    %% 上传任务全量审计与元数据记录表
    upload_records {
        INTEGER id PK "上传记录自增主键"
        TEXT source_id "云端来源标识（task/uuid）"
        TEXT episode_id "本地数据文件夹名"
        TEXT user_id "执行上传的云端用户 ID"
        TEXT upload_id "云端上传任务 ID"
        TEXT status "任务状态（authorized/uploading/completed/error）"
        TEXT meta_json "上传时采集元数据 JSON"
        TEXT qc_record_json "上传时质检记录 JSON"
        TEXT manifest_json "上传文件清单 JSON"
        TEXT receipt_json "上传完成回执 JSON"
        INTEGER sync_seq "本地变更递增序号（PG增量同步水位）"
    }
    %% 元数据防损两阶段日志与云端恢复备份表
    upload_metadata_backups {
        INTEGER id PK "备份记录自增主键"
        TEXT episode_id "关联数据文件夹名"
        TEXT directory_hash "数据目录路径哈希"
        TEXT backup_kind "备份类型（pending_save/before_qc/cloud_*）"
        TEXT status "备份处理状态"
        TEXT before_meta_json "变更前 meta.json 内容"
        TEXT after_meta_json "变更后 meta.json 内容"
    }

    episodes ||--o| episode_metadata : "1对1外键级联扩展"
    episodes ||--o{ episode_video_topics : "1对多视频通道明细"
    episodes ||--o{ episode_status_logs : "状态变更审计日志"
    scan_runs ||--o{ episodes : "最近更新批次"
    upload_accounts ||--o{ upload_tasks : "1对多上传任务状态(级联删除)"
    upload_accounts ||--o{ upload_reviews : "1对多质检同步状态(级联删除)"
    upload_accounts ||--o| upload_sts_credentials : "当前账号最新STS"
    upload_accounts ||--o{ upload_records : "账号关联上传任务"
```

---

## 4. 版本升级备份、历史文件迁移与无盘符累加

### 4.1 旧版（非 v3）库自动备份与重建

`statsdb.Open(dbPath)` 启动时检查目标库状态：

- 若库内已有业务表但**缺失 `schema_meta` 表**，或 `schema_meta.schema_version != "3"`，视为不兼容的旧版结构：
  1. 关闭当前连接并按时间戳重命名为 `<dbPath>.bak.<YYYYMMDD_HHMMSS>`（同时清理遗留 `-wal` / `-shm` 旁路文件）；
  2. 记录提示日志并在原路径创建全新的 v3 Schema 数据库及 15 张完整表。

### 4.2 历史本地 JSON 文件一次性自动迁移

当新库初始化完成且 `upload_*` 表为空时，上传引擎（[cloud.go](../internal/uploader/cloud.go)、[manager.go](../internal/uploader/manager.go)）首次启动会自动兼容检测历史文件（`upload-settings.json`、`last-oss-auth.json`、`cloud/device.json`、`cloud/cloud-state.json`、`cloud/account-*.json`）并拆分导入对应 SQLite 表（`upload_accounts`、`upload_tasks`、`upload_reviews` 等）；此后运行只读写 SQLite，不再在磁盘维护上述 JSON 文件。

### 4.3 多块硬盘与格式化后的持续累加机制

- 数据库**不存储盘符与磁盘卷标/UUID**（盘符通过 `schedule.StripDriveToRelativePath` 剥离，仅存如 `rosbagdata/data_original/...` 的正斜杠相对路径）。
- `episodes` 以全局唯一的文件夹名 `episode_id` 作为主键执行 `ON CONFLICT(episode_id) DO UPDATE`：
  - 同一块硬盘清空重装下一批新数据，或接入不同盘符硬盘继续扫描入库，均自动累加在历史汇总之上，互不覆盖。
  - 若同一批数据在多盘间重扫，`FIN.mcap` 文件名/字节数/mtime 未变时直接命中缓存跳过大文件 I/O，同时更新质检与上传回执状态。

### 4.4 v3 无损补列与行级云端同步标记

- 为保证既有 v3 本地数据库零数据丢失平滑升级，不新增第 16 张表，而是在 `statsdb.Open` 中通过 `ensureCloudSyncColumns` 检查 `PRAGMA table_info` 无损补齐以下列与索引：
  - `episodes` 新增 `live_status`、`upload_progress`、`transferred_bytes`、`upload_total_bytes`、`upload_speed_bps`、`current_upload_file`、`failure_stage`、`failure_reason`、`live_updated_at`、`sync_seq`、`pg_synced`、`pg_synced_seq`、`pg_synced_at`（配索引 `idx_episodes_live_status`、`idx_episodes_sync_seq`、`idx_episodes_pg_synced`）。
  - `upload_records` 新增 `sync_seq`（配索引 `idx_upload_records_sync_seq`）。
- 任意本地变更写入 `episodes` 时均递增 `sync_seq` 并置 `pg_synced = 0`；云端同步器每批 `UPSERT` 提交 PostgreSQL 事务后，先通过 `MarkEpisodesPGSynced` 按本批快照序号逐条回写 `pg_synced_seq`（仅当 `sync_seq <= pg_synced_seq` 时置 `pg_synced = 1` 并写 `pg_synced_at`，防止并发本地修改被旧批次误标），再推进 `schema_meta.pg_synced_episode_seq` 水位。
