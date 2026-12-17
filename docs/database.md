# SQLite Schema v2 数据库架构与生命周期

本文档记录 `mcap-time` 的本地 SQLite 数据库完整设计（当前版本 `CurrentSchemaVersion = "2"`，定义位于 [store.go](../internal/statsdb/store.go)，读写与统计查询分布于 [upload_store.go](../internal/statsdb/upload_store.go)、[ingest.go](../internal/statsdb/ingest.go)、[query.go](../internal/statsdb/query.go)）。

所有连接均启用 `PRAGMA foreign_keys = ON` 与 `PRAGMA busy_timeout = 5000`，底层驱动固定使用纯 Go 的 `modernc.org/sqlite`（`"sqlite"`），严禁引入任何需要 CGO 的依赖。

---

## 1. 全量 13 张业务表总览

Schema v2 将原本混杂的单体表与零散 JSON 文件重构为 **「核心扫描统计域（7 张）」** 与 **「独立数据上传域（6 张）」**，且 `schemaDDL` 为**每一张表和每一个字段保留了 `-- 中文注释`**。

### 1.1 核心扫描与人员统计域（7 张）

| 表名 | 主键 | 核心用途 |
| --- | --- | --- |
| `schema_meta` | `key` | 记录当前数据库 Schema 版本号（`schema_version = '2'`）与升级时间 |
| `schedule_rules` | `id` (自增) | 存储界面维护或导入的人员工作时间排班规则（支持具体日期覆盖与跨午夜区间） |
| `scan_runs` | `id` (自增) | 扫描批次记录，保存剥离盘符后的扫描相对路径、排班来源、增改与缓存命中数及耗时 |
| `episodes` | `episode_id` | **单条数据主表**（以文件夹名为全局唯一主键）：仅保留高频筛选与汇总列，包括无盘符相对路径、操作时间、归属人员、排班告警、MCAP 特征、`primary_duration_ns`（唯一统计口径）、质检标识、上传回执摘要等 |
| `episode_metadata` | `episode_id` | **元数据原文附属表**（外键级联删除）：剥离长文本与大 JSON（`fin_files_json`、`qc_record_raw`、`meta_json_raw`、`collection_items_json`、`versions_json`、`upload_receipt_raw`、`task_instruction` 等） |
| `episode_video_topics` | `(episode_id, topic)` | **多视频 Topic 明细表**（外键级联删除）：保存每条数据内所有视频通道的首尾帧时间、帧数、时长及 `is_primary` 主通道标志 |
| `episode_status_logs` | `id` (自增) | 状态变更静默审计表：仅当 `qc_status`、`operator_code` 或 `relative_path` 实际发生变更时追加变更前后对照记录 |

### 1.2 独立数据上传域（6 张）

| 表名 | 主键 | 核心用途 |
| --- | --- | --- |
| `upload_settings` | `id` (固定 `1`) | 全局上传设置单行表：`api_url`、`client_version`（默认 `1.2.18`）、`use_internal_endpoint`、`concurrency`（1~6）、`net_wait_minutes` |
| `upload_directories` | `id` (自增) + 唯一 `root_path` | 多目录上传根目录表：按添加顺序持久化已挂载的采集根目录绝对路径，启动时自动恢复 |
| `upload_accounts` | `user_id` | 云端账号与会话状态表：`username`、`supplier`、`supplier_abbr`、`is_active`、设备凭据载荷、`review_count`、`uploads_state_json`、`pending_reviews_json`、`reviews_cache_json`、`review_sync_failures_json`、`statistics_json` |
| `upload_sts_credentials` | `user_id` | 当前账号最近获取的 OSS 授权凭据缓存：`episode_id`、`authorized_at`、`upload_id`、`prefix`、`bucket`、`region`、`endpoint`、`access_key_id`、`access_key_secret`、`security_token` |
| `upload_records` | `id` (自增) + 唯一索引 `(source_id, upload_id)` | 上传任务全量审计与 JSON 表：记录任务元信息、`status`（`authorized`/`uploading`/`completed`/`error`）、`resumed`、`file_count`、`total_bytes`、`duration_seconds`、`elapsed_ms`，以及完整的 `meta_json`、`qc_record_json`、`manifest_json`、`receipt_json` |
| `upload_metadata_backups` | `id` (自增) | 元数据防损两阶段日志与云端恢复备份表：替代原 `metadata-recovery/` 散落 JSON 文件，按 `directory_hash + backup_kind`（`pending_save`/`before_qc`/`cloud_meta_recovery`/`cloud_quality_recovery`）追踪 `before_*`/`after_*` 文本与审计 JSON |

---

## 2. 实体关系图（ER Diagram）

```mermaid
erDiagram
    schema_meta {
        TEXT key PK "schema_version=2"
        TEXT value
        TEXT updated_at
    }
    scan_runs {
        INTEGER id PK
        TEXT scan_relative_path
        INTEGER total_scanned
        INTEGER inserted_count
        INTEGER updated_count
    }
    schedule_rules {
        INTEGER id PK
        TEXT work_date
        TEXT operator_code
        INTEGER start_minute
        INTEGER end_minute
    }
    episodes {
        TEXT episode_id PK "文件夹名全局唯一"
        TEXT relative_path "无盘符正斜杠"
        TEXT source_bucket
        TEXT operator_code
        TEXT primary_topic
        INTEGER primary_duration_ns "唯一统计口径"
        TEXT qc_status "pass/fail/pending"
        INTEGER uploaded "0/1"
        INTEGER last_scan_run_id
    }
    episode_metadata {
        TEXT episode_id PK,FK
        TEXT fin_files_json
        TEXT qc_record_raw
        TEXT meta_json_raw
        TEXT upload_receipt_raw
    }
    episode_video_topics {
        TEXT episode_id PK,FK
        TEXT topic PK
        INTEGER duration_ns
        INTEGER frame_count
        INTEGER is_primary
    }
    episode_status_logs {
        INTEGER id PK
        TEXT episode_id
        TEXT old_qc_status
        TEXT new_qc_status
        TEXT old_operator_code
        TEXT new_operator_code
    }
    upload_settings {
        INTEGER id PK "CHECK id=1"
        TEXT api_url
        TEXT client_version "默认 1.2.18"
        INTEGER use_internal_endpoint
        INTEGER concurrency
    }
    upload_directories {
        INTEGER id PK
        TEXT root_path UK
        TEXT added_at
    }
    upload_accounts {
        TEXT user_id PK
        TEXT username
        TEXT supplier_abbr
        INTEGER is_active
        TEXT uploads_state_json
        TEXT pending_reviews_json
    }
    upload_sts_credentials {
        TEXT user_id PK
        TEXT episode_id
        TEXT upload_id
        TEXT prefix
        TEXT access_key_id
        TEXT access_key_secret
        TEXT security_token
    }
    upload_records {
        INTEGER id PK
        TEXT source_id
        TEXT episode_id
        TEXT user_id
        TEXT upload_id
        TEXT status
        TEXT meta_json
        TEXT qc_record_json
        TEXT manifest_json
        TEXT receipt_json
    }
    upload_metadata_backups {
        INTEGER id PK
        TEXT episode_id
        TEXT directory_hash
        TEXT backup_kind
        TEXT status
        TEXT before_meta_json
        TEXT after_meta_json
    }

    episodes ||--o| episode_metadata : "1对1外键级联扩展"
    episodes ||--o{ episode_video_topics : "1对多视频通道明细"
    episodes ||--o{ episode_status_logs : "状态变更审计日志"
    scan_runs ||--o{ episodes : "最近更新批次"
    upload_accounts ||--o| upload_sts_credentials : "当前账号最新STS"
    upload_accounts ||--o{ upload_records : "账号关联上传任务"
```

---

## 3. 版本升级备份、历史文件迁移与无盘符累加

### 3.1 旧版（v1）库自动备份与重建

`statsdb.Open(dbPath)` 启动时检查目标库状态：

- 若库内已有业务表但**缺失 `schema_meta` 表**，或 `schema_meta.schema_version != "2"`，视为不兼容的旧版结构：
  1. 关闭当前连接并按时间戳重命名为 `<dbPath>.bak.<YYYYMMDD_HHMMSS>`（同时清理遗留 `-wal` / `-shm` 旁路文件）；
  2. 记录提示日志并在原路径创建全新的 v2 Schema 数据库及 12 张完整表。

### 3.2 历史本地 JSON 文件一次性自动迁移

当新库初始化完成且 `upload_*` 表为空时，上传引擎（[cloud.go](../internal/uploader/cloud.go)、[manager.go](../internal/uploader/manager.go)）首次启动会自动兼容检测历史文件（`upload-settings.json`、`last-oss-auth.json`、`cloud/device.json`、`cloud/cloud-state.json`、`cloud/account-*.json`）并导入对应 SQLite 表；此后运行只读写 SQLite，不再在磁盘维护上述 JSON 文件。

### 3.3 多块硬盘与格式化后的持续累加机制

- 数据库**不存储盘符与磁盘卷标/UUID**（盘符通过 `schedule.StripDriveToRelativePath` 剥离，仅存如 `rosbagdata/data_original/...` 的正斜杠相对路径）。
- `episodes` 以全局唯一的文件夹名 `episode_id` 作为主键执行 `ON CONFLICT(episode_id) DO UPDATE`：
  - 同一块硬盘清空重装下一批新数据，或接入不同盘符硬盘继续扫描入库，均自动累加在历史汇总之上，互不覆盖。
  - 若同一批数据在多盘间重扫，`FIN.mcap` 文件名/字节数/mtime 未变时直接命中缓存跳过大文件 I/O，同时更新质检与上传回执状态。
