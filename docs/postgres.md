# PostgreSQL 云端集中数据库架构与表结构文档

本文档定义 `mcap-time` 云端集中统计与实时上传状态监控所使用的 PostgreSQL 数据库完整表结构、全表全字段中文注释、索引规范、多客户端冲突防退化合并策略及离线超时判定规则。

---

## 连接配置与环境说明

- **数据库版本**：PostgreSQL `18.1`
- **连接地址**：`10.20.100.10:5432`
- **数据库名**：`prt_galbot_task`
- **登录账号**：`prt_galbot_task`
- **登录密码**：`prt_galbot_task`
- **SSL 模式**：`disable`（局域网直连 DSN：`postgres://prt_galbot_task:prt_galbot_task@10.20.100.10:5432/prt_galbot_task?sslmode=disable`）
- **Go 驱动约束**：固定采用纯 Go 驱动 `github.com/jackc/pgx/v5`（`pgxpool` 连接池），全量兼容 `CGO_ENABLED=0` 跨平台静态编译；默认单客户端连接池配置为 `DefaultMaxConns = 3`、`MinConns = 1`（常驻 1 条带 15s TCP KeepAlive 的长连接，避免 1G 网口打满时重新做 TCP+PG 握手），超时放宽为 `ConnectTimeout = 6s`、`QueryTimeout = 12s`。
- **表命名规范**：所有表名统一使用 `mcap_` 前缀，避免 `prt_galbot_task` 库后续接入其他业务系统表时产生命名冲突。
- **与本地 SQLite 同步标记的职责边界**：`pg_synced` / `pg_synced_seq` / `pg_synced_at` 属于客户端本地 SQLite `episodes` 表的行级同步状态列（详见 [database.md](database.md)）；云端 PostgreSQL 本身即最终汇聚目标库，7 张 `mcap_*` 表结构无需保存这些本地同步标记列。

---

## 核心表总览

云端 PostgreSQL 聚焦**多客户端集中统计汇总**与**全链路实时状态监控**，共设以下核心表（不同步客户端本机临时 OSS STS 密钥、本机磁盘挂载路径等机器私有敏感配置；排班规则已作废，云端不设排班表）：

| 表名 | 主键 | 核心用途 |
| --- | --- | --- |
| `mcap_client_nodes` | `client_id` | 客户端节点与实时心跳表：记录每台运行电脑的机器指纹 ID、主机名、局域网 IP、当前登录上传账号、活跃上传数、实时总上传速率及最近心跳时间 |
| `mcap_episodes` | `episode_id` | 单条采集数据全局集中主表：以数据文件夹名作为全局唯一主键，集中存储统计汇总列（主视频时长唯一口径）、质检元数据摘要、实时上传状态、传输进度、实时上传速度、统一失败原因与来源客户端信息 |
| `mcap_episode_metadata` | `episode_id` | 单条数据元数据原文附属表（外键级联删除）：剥离大文本与原始 JSON（`qc_record.json`、`meta.json`、`.qc_upload.json`、`FIN` 文件列表等），保持主表聚合与轮询高效 |
| `mcap_episode_video_topics` | `(episode_id, topic)` | 多视频通道明细表（外键级联删除）：记录每条数据内全部视频 Topic 的首尾帧时间戳、精确时长、帧数与主通道标识 |
| `mcap_episode_status_logs` | `id` (BIGSERIAL) + 唯一键 `(client_id, local_log_id)` | 状态变更静默审计表：幂等汇总各客户端记录的质检状态、归属人员或相对路径变更轨迹 |
| `mcap_upload_records` | `id` (BIGSERIAL) + 唯一键 `(source_id, upload_id)` | 上传任务全量审计表：记录历次云端授权与实际上传的文件清单、字节数、耗时、状态、报错及回执原文 |
| `mcap_netdisk_route_leases` | `route_key` | 网盘内网 1G 出口带宽分布式分流槽位表：协调多台客户端网盘上传时仅 1 台占用 1G 内网出口，其余自动分流 2G 公网，合计吃满 3G 总带宽 |

---

## 实体关系图

```mermaid
erDiagram
    mcap_client_nodes {
        TEXT client_id PK "客户端机器指纹唯一标识"
        TEXT hostname "操作系统主机名"
        TEXT local_ip "客户端局域网IP地址"
        TEXT upload_user_id "当前登录上传账号ID"
        TEXT upload_username "当前登录上传用户名"
        TEXT supplier "所属供应商名称"
        INTEGER active_uploads "当前正在上传的数据包数"
        DOUBLE_PRECISION total_speed_bps "当前客户端总上传速率(B/s)"
        TIMESTAMPTZ last_heartbeat_at "最近一次心跳上报时间"
    }

    mcap_episodes {
        TEXT episode_id PK "单条数据全局唯一主键(文件夹名)"
        TEXT task_dir "任务目录名"
        TEXT task_code "标准任务编号"
        TEXT operate_date "操作日期(YYYY-MM-DD)"
        TEXT operator_code "归属采集人员编号"
        TEXT primary_topic "主视频Topic名称"
        BIGINT primary_duration_ns "主视频精确时长纳秒(唯一统计口径)"
        TEXT qc_status "质检状态(pass/fail/pending)"
        SMALLINT uploaded "是否已完成上传(0未传/1已传)"
        TEXT live_status "实时状态(idle/queued/preparing/uploading/verifying/paused/error/completed)"
        DOUBLE_PRECISION upload_progress "当前上传进度(0..1)"
        DOUBLE_PRECISION upload_speed_bps "当前单包实时上传速率(B/s)"
        TEXT failure_stage "失败阶段(scan/validate/review_sync/upload)"
        TEXT failure_reason "统一失败原因(修复后清空)"
        TEXT source_client_id "最近上报该记录的客户端ID"
        TIMESTAMPTZ live_updated_at "实时状态与心跳更新时间"
    }

    mcap_episode_metadata {
        TEXT episode_id PK,FK "关联 mcap_episodes.episode_id"
        TEXT fin_files_json "目录内FIN文件列表JSON"
        TEXT qc_record_raw "qc_record.json原文"
        TEXT meta_json_raw "meta.json原文"
        TEXT upload_receipt_raw ".qc_upload.json上传回执原文"
        TEXT metadata_parse_error "元数据解析异常说明"
    }

    mcap_episode_video_topics {
        TEXT episode_id PK,FK "关联 mcap_episodes.episode_id"
        TEXT topic PK "视频通道Topic名称"
        BIGINT duration_ns "通道精确时长(纳秒)"
        BIGINT frame_count "通道总帧数"
        SMALLINT is_primary "是否为主视频通道(0/1)"
    }

    mcap_episode_status_logs {
        BIGSERIAL id PK "云端日志自增主键"
        TEXT client_id "上报客户端唯一标识"
        BIGINT local_log_id "客户端本地SQLite日志ID"
        TEXT episode_id "关联数据文件夹名"
        TEXT old_qc_status "变更前质检状态"
        TEXT new_qc_status "变更后质检状态"
        TEXT old_operator_code "变更前采集人员"
        TEXT new_operator_code "变更后采集人员"
    }

    mcap_upload_records {
        BIGSERIAL id PK "云端上传记录自增主键"
        TEXT source_id "归一化条目来源标识(task/uuid)"
        TEXT upload_id "云端分配的上传任务ID"
        TEXT episode_id "关联数据文件夹名"
        TEXT client_id "执行上传的客户端标识"
        TEXT status "上传记录状态(authorized/uploading/completed/error)"
        TEXT error_message "上传失败错误信息"
    }

    mcap_netdisk_route_leases {
        TEXT route_key PK "互斥路由槽位键(netdisk_intranet)"
        TEXT holder_client_id "当前持有1G内网槽位的客户端ID"
        TEXT holder_hostname "当前持有者主机名"
        TEXT holder_local_ip "当前持有者局域网IP"
        TIMESTAMPTZ acquired_at "首次抢占时间"
        TIMESTAMPTZ renewed_at "最近续租心跳时间"
        TIMESTAMPTZ expires_at "租约自动过期时间"
    }

    mcap_client_nodes ||--o{ mcap_episodes : "最近上报来源节点"
    mcap_client_nodes ||--o| mcap_netdisk_route_leases : "持有1G内网上传槽位"
    mcap_episodes ||--o| mcap_episode_metadata : "1对1元数据原文扩展"
    mcap_episodes ||--o{ mcap_episode_video_topics : "1对多视频通道明细"
    mcap_episodes ||--o{ mcap_episode_status_logs : "状态变更审计轨迹"
    mcap_episodes ||--o{ mcap_upload_records : "历次上传审计记录"
```

---

## 完整建表 DDL 与全字段中文注释 SQL

以下 SQL 脚本幂等可重入（可在 `prt_galbot_task` 库直接执行，亦内嵌于 `internal/cloudpg/schema.go` 启动自动校验执行）：

```sql
-- ============================================================================
-- 1. 客户端节点与实时心跳表：mcap_client_nodes
-- ============================================================================
CREATE TABLE IF NOT EXISTS mcap_client_nodes (
    client_id          TEXT PRIMARY KEY,
    hostname           TEXT NOT NULL DEFAULT '',
    local_ip           TEXT NOT NULL DEFAULT '',
    os_name            TEXT NOT NULL DEFAULT '',
    app_version        TEXT NOT NULL DEFAULT '',
    upload_user_id     TEXT NOT NULL DEFAULT '',
    upload_username    TEXT NOT NULL DEFAULT '',
    supplier           TEXT NOT NULL DEFAULT '',
    supplier_abbr      TEXT NOT NULL DEFAULT '',
    active_uploads     INTEGER NOT NULL DEFAULT 0,
    queued_uploads     INTEGER NOT NULL DEFAULT 0,
    total_speed_bps    DOUBLE PRECISION NOT NULL DEFAULT 0,
    last_heartbeat_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    first_seen_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_mcap_client_nodes_heartbeat ON mcap_client_nodes(last_heartbeat_at DESC);
CREATE INDEX IF NOT EXISTS idx_mcap_client_nodes_username ON mcap_client_nodes(upload_username);

COMMENT ON TABLE  mcap_client_nodes IS 'MCAP客户端运行节点与实时上传心跳表';
COMMENT ON COLUMN mcap_client_nodes.client_id IS '客户端唯一标识（由操作系统机器指纹哈希生成，防止复制程序目录产生串号）';
COMMENT ON COLUMN mcap_client_nodes.hostname IS '客户端操作系统主机名';
COMMENT ON COLUMN mcap_client_nodes.local_ip IS '客户端局域网IPv4地址';
COMMENT ON COLUMN mcap_client_nodes.os_name IS '客户端运行操作系统类型（windows/linux/darwin）';
COMMENT ON COLUMN mcap_client_nodes.app_version IS '客户端程序版本号';
COMMENT ON COLUMN mcap_client_nodes.upload_user_id IS '客户端当前登录的云端上传账号ID';
COMMENT ON COLUMN mcap_client_nodes.upload_username IS '客户端当前登录的云端上传用户名';
COMMENT ON COLUMN mcap_client_nodes.supplier IS '当前上传账号所属供应商全称';
COMMENT ON COLUMN mcap_client_nodes.supplier_abbr IS '当前上传账号所属供应商目录前缀缩写';
COMMENT ON COLUMN mcap_client_nodes.active_uploads IS '该客户端当前正在并发传输的数据包数量';
COMMENT ON COLUMN mcap_client_nodes.queued_uploads IS '该客户端当前排队等待上传的数据包数量';
COMMENT ON COLUMN mcap_client_nodes.total_speed_bps IS '该客户端当前实测全局总上传速率（字节/秒）';
COMMENT ON COLUMN mcap_client_nodes.last_heartbeat_at IS '客户端最近一次心跳或进度上报时间';
COMMENT ON COLUMN mcap_client_nodes.first_seen_at IS '客户端首次接入云端数据库的时间';
COMMENT ON COLUMN mcap_client_nodes.updated_at IS '节点信息最近更新时间';

-- ============================================================================
-- 2. 单条采集数据全局集中主表：mcap_episodes
-- ============================================================================
CREATE TABLE IF NOT EXISTS mcap_episodes (
    episode_id              TEXT PRIMARY KEY,
    relative_path           TEXT NOT NULL DEFAULT '',
    source_bucket           TEXT NOT NULL DEFAULT '',
    task_dir                TEXT NOT NULL DEFAULT '',
    task_code               TEXT NOT NULL DEFAULT '',
    site_code               TEXT NOT NULL DEFAULT '',
    dir_operator_suffix     TEXT NOT NULL DEFAULT '',
    operate_time            TEXT NOT NULL DEFAULT '',
    operate_unix_ns         BIGINT NOT NULL DEFAULT 0,
    operate_date            TEXT NOT NULL DEFAULT '',
    operate_time_source     TEXT NOT NULL DEFAULT '',
    operator_code           TEXT NOT NULL DEFAULT '',
    operator_source         TEXT NOT NULL DEFAULT '',
    matched_schedule_rule   TEXT NOT NULL DEFAULT '',
    schedule_warning        TEXT NOT NULL DEFAULT '',
    scan_status             TEXT NOT NULL DEFAULT '',
    scan_error              TEXT NOT NULL DEFAULT '',
    primary_fin_file        TEXT NOT NULL DEFAULT '',
    fin_file_size           BIGINT NOT NULL DEFAULT 0,
    fin_mtime_ns            BIGINT NOT NULL DEFAULT 0,
    primary_topic           TEXT NOT NULL DEFAULT '',
    primary_duration_ns     BIGINT NOT NULL DEFAULT 0,
    primary_frame_count     BIGINT NOT NULL DEFAULT 0,
    global_start_ns         BIGINT NOT NULL DEFAULT 0,
    global_end_ns           BIGINT NOT NULL DEFAULT 0,
    global_duration_ns      BIGINT NOT NULL DEFAULT 0,
    total_messages          BIGINT NOT NULL DEFAULT 0,
    video_topic_count       INTEGER NOT NULL DEFAULT 0,
    qc_status               TEXT NOT NULL DEFAULT 'pending',
    qc_status_source        TEXT NOT NULL DEFAULT '',
    has_pass_marker         SMALLINT NOT NULL DEFAULT 0,
    has_fail_marker         SMALLINT NOT NULL DEFAULT 0,
    marker_warning          TEXT NOT NULL DEFAULT '',
    has_qc_record           SMALLINT NOT NULL DEFAULT 0,
    has_meta_json           SMALLINT NOT NULL DEFAULT 0,
    has_meta_before_qc      SMALLINT NOT NULL DEFAULT 0,
    has_metadata_yaml       SMALLINT NOT NULL DEFAULT 0,
    has_upload_receipt      SMALLINT NOT NULL DEFAULT 0,
    uploaded                SMALLINT NOT NULL DEFAULT 0,
    inspector_id            TEXT NOT NULL DEFAULT '',
    inspector_username      TEXT NOT NULL DEFAULT '',
    inspector_supplier      TEXT NOT NULL DEFAULT '',
    collector_id            TEXT NOT NULL DEFAULT '',
    collector_username      TEXT NOT NULL DEFAULT '',
    collector_supplier      TEXT NOT NULL DEFAULT '',
    inspection_started_at   TEXT NOT NULL DEFAULT '',
    inspection_updated_at   TEXT NOT NULL DEFAULT '',
    inspection_ended_at     TEXT NOT NULL DEFAULT '',
    qc_start_time_unix      TEXT NOT NULL DEFAULT '',
    qc_end_time_unix        TEXT NOT NULL DEFAULT '',
    qc_start_time_ns        TEXT NOT NULL DEFAULT '',
    qc_end_time_ns          TEXT NOT NULL DEFAULT '',
    qc_duration_seconds     DOUBLE PRECISION NOT NULL DEFAULT 0,
    qc_timing_source        TEXT NOT NULL DEFAULT '',
    meta_task_id            TEXT NOT NULL DEFAULT '',
    task_name               TEXT NOT NULL DEFAULT '',
    environment_id          TEXT NOT NULL DEFAULT '',
    scene_name              TEXT NOT NULL DEFAULT '',
    meta_operator_id        TEXT NOT NULL DEFAULT '',
    source_recording_id     TEXT NOT NULL DEFAULT '',
    device_sn               TEXT NOT NULL DEFAULT '',
    robot_id                TEXT NOT NULL DEFAULT '',
    robot_model             TEXT NOT NULL DEFAULT '',
    device_kit_id           TEXT NOT NULL DEFAULT '',
    software_baseline       TEXT NOT NULL DEFAULT '',
    sop_version             TEXT NOT NULL DEFAULT '',
    task_list_version       TEXT NOT NULL DEFAULT '',
    city                    TEXT NOT NULL DEFAULT '',
    state_province          TEXT NOT NULL DEFAULT '',
    country                 TEXT NOT NULL DEFAULT '',
    upload_status           TEXT NOT NULL DEFAULT '',
    upload_id               TEXT NOT NULL DEFAULT '',
    upload_prefix           TEXT NOT NULL DEFAULT '',
    upload_completed_at     TEXT NOT NULL DEFAULT '',
    live_status             TEXT NOT NULL DEFAULT 'idle',
    upload_progress         DOUBLE PRECISION NOT NULL DEFAULT 0,
    transferred_bytes       BIGINT NOT NULL DEFAULT 0,
    upload_total_bytes      BIGINT NOT NULL DEFAULT 0,
    upload_speed_bps        DOUBLE PRECISION NOT NULL DEFAULT 0,
    current_upload_file     TEXT NOT NULL DEFAULT '',
    failure_stage           TEXT NOT NULL DEFAULT '',
    failure_reason          TEXT NOT NULL DEFAULT '',
    source_client_id        TEXT NOT NULL DEFAULT '',
    source_hostname         TEXT NOT NULL DEFAULT '',
    source_local_ip         TEXT NOT NULL DEFAULT '',
    source_upload_username  TEXT NOT NULL DEFAULT '',
    live_updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    first_seen_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_seen_at            TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_mcap_episodes_operator ON mcap_episodes(operator_code);
CREATE INDEX IF NOT EXISTS idx_mcap_episodes_operate_date ON mcap_episodes(operate_date);
CREATE INDEX IF NOT EXISTS idx_mcap_episodes_date_op ON mcap_episodes(operate_date, operator_code);
CREATE INDEX IF NOT EXISTS idx_mcap_episodes_qc_uploaded ON mcap_episodes(qc_status, uploaded);
CREATE INDEX IF NOT EXISTS idx_mcap_episodes_task_code ON mcap_episodes(task_code);
CREATE INDEX IF NOT EXISTS idx_mcap_episodes_task_dir ON mcap_episodes(task_dir);
CREATE INDEX IF NOT EXISTS idx_mcap_episodes_live_status ON mcap_episodes(live_status);
CREATE INDEX IF NOT EXISTS idx_mcap_episodes_source_client ON mcap_episodes(source_client_id);
CREATE INDEX IF NOT EXISTS idx_mcap_episodes_operate_unix ON mcap_episodes(operate_unix_ns DESC);
CREATE INDEX IF NOT EXISTS idx_mcap_episodes_failed ON mcap_episodes(failure_stage) WHERE failure_reason <> '';

COMMENT ON TABLE  mcap_episodes IS '单条MCAP采集数据全局集中统计与实时上传状态主表';
COMMENT ON COLUMN mcap_episodes.episode_id IS '单条数据全局唯一主键（数据文件夹名，如 20261216_090552_324_uuid）';
COMMENT ON COLUMN mcap_episodes.relative_path IS '剥离盘符后的正斜杠相对路径';
COMMENT ON COLUMN mcap_episodes.source_bucket IS '数据来源目录桶（data_original/fail_data/upload/custom）';
COMMENT ON COLUMN mcap_episodes.task_dir IS '所属任务目录名（如 PRT-584_site_006_op11）';
COMMENT ON COLUMN mcap_episodes.task_code IS '提取的标准任务编号（如 PRT-584）';
COMMENT ON COLUMN mcap_episodes.site_code IS '提取的采集站点编号（如 site_006）';
COMMENT ON COLUMN mcap_episodes.dir_operator_suffix IS '任务目录名末尾的人员编号后缀（如 op11）';
COMMENT ON COLUMN mcap_episodes.operate_time IS '数据本地操作时间文本（YYYY-MM-DD HH:MM:SS.mmm）';
COMMENT ON COLUMN mcap_episodes.operate_unix_ns IS '操作时间Unix纳秒时间戳（用于精确排序）';
COMMENT ON COLUMN mcap_episodes.operate_date IS '操作日期文本（YYYY-MM-DD）';
COMMENT ON COLUMN mcap_episodes.operate_time_source IS '操作时间提取来源（folder_name/mcap_first_frame/mcap_global_start/qc_record/unknown）';
COMMENT ON COLUMN mcap_episodes.operator_code IS '最终归属采集人员编号（如 op11 或 未分配）';
COMMENT ON COLUMN mcap_episodes.operator_source IS '采集人员归属来源（disk_schedule/db_schedule/dir_suffix/meta_json/unassigned）';
COMMENT ON COLUMN mcap_episodes.matched_schedule_rule IS '历史本地扫描命中的排班规则快照（兼容保留字段）';
COMMENT ON COLUMN mcap_episodes.schedule_warning IS '历史本地排班未覆盖提示（兼容保留字段）';
COMMENT ON COLUMN mcap_episodes.scan_status IS 'MCAP扫描状态（ok/missing_fin/multi_fin/invalid_mcap/no_video_topic）';
COMMENT ON COLUMN mcap_episodes.scan_error IS 'MCAP文件扫描异常详情';
COMMENT ON COLUMN mcap_episodes.primary_fin_file IS '主FIN.mcap文件名';
COMMENT ON COLUMN mcap_episodes.fin_file_size IS '主FIN.mcap文件大小（字节）';
COMMENT ON COLUMN mcap_episodes.fin_mtime_ns IS '主FIN.mcap文件修改时间（Unix纳秒）';
COMMENT ON COLUMN mcap_episodes.primary_topic IS '统计采用的主视频Topic名称（未扫描仅上传直入库时暂为 upload_global）';
COMMENT ON COLUMN mcap_episodes.primary_duration_ns IS '主视频Topic精确时长（纳秒，人员时长统计与Excel报表唯一汇总口径）';
COMMENT ON COLUMN mcap_episodes.primary_frame_count IS '主视频Topic总帧数';
COMMENT ON COLUMN mcap_episodes.global_start_ns IS 'MCAP全局消息最小时间戳（纳秒）';
COMMENT ON COLUMN mcap_episodes.global_end_ns IS 'MCAP全局消息最大时间戳（纳秒）';
COMMENT ON COLUMN mcap_episodes.global_duration_ns IS 'MCAP全局采集时长（纳秒）';
COMMENT ON COLUMN mcap_episodes.total_messages IS 'MCAP总消息条数';
COMMENT ON COLUMN mcap_episodes.video_topic_count IS '识别到的视频Topic总数量';
COMMENT ON COLUMN mcap_episodes.qc_status IS '质检结论状态（pass=合格/fail=不合格/pending=待质检）';
COMMENT ON COLUMN mcap_episodes.qc_status_source IS '质检状态判定来源（fail_dir+.qc_fail/.qc_fail/.qc_pass/qc_record/upload_complete/default_pending）';
COMMENT ON COLUMN mcap_episodes.has_pass_marker IS '是否存在.qc_pass合格标记文件（0否/1是）';
COMMENT ON COLUMN mcap_episodes.has_fail_marker IS '是否存在.qc_fail不合格标记文件（0否/1是）';
COMMENT ON COLUMN mcap_episodes.marker_warning IS '质检标记文件格式告警（如非0字节提醒）';
COMMENT ON COLUMN mcap_episodes.has_qc_record IS '是否存在qc_record.json质检记录文件（0否/1是）';
COMMENT ON COLUMN mcap_episodes.has_meta_json IS '是否存在meta.json采集元数据文件（0否/1是）';
COMMENT ON COLUMN mcap_episodes.has_meta_before_qc IS '是否存在meta.before-qc.json备份文件（0否/1是）';
COMMENT ON COLUMN mcap_episodes.has_metadata_yaml IS '是否存在metadata.yaml辅助文件（0否/1是）';
COMMENT ON COLUMN mcap_episodes.has_upload_receipt IS '是否存在.qc_upload.json上传回执文件（0否/1是）';
COMMENT ON COLUMN mcap_episodes.uploaded IS '是否已完成云端上传确认（0未上传/1已上传）';
COMMENT ON COLUMN mcap_episodes.inspector_id IS '质检员云端账号ID（独立记录，不替代采集人员）';
COMMENT ON COLUMN mcap_episodes.inspector_username IS '质检员登录用户名';
COMMENT ON COLUMN mcap_episodes.inspector_supplier IS '质检员所属供应商名称';
COMMENT ON COLUMN mcap_episodes.collector_id IS '元数据记录的采集员账号ID';
COMMENT ON COLUMN mcap_episodes.collector_username IS '元数据记录的采集员用户名';
COMMENT ON COLUMN mcap_episodes.collector_supplier IS '元数据记录的采集员所属供应商';
COMMENT ON COLUMN mcap_episodes.inspection_started_at IS '质检开始时间（ISO8601文本）';
COMMENT ON COLUMN mcap_episodes.inspection_updated_at IS '质检最近更新时间（ISO8601文本）';
COMMENT ON COLUMN mcap_episodes.inspection_ended_at IS '质检完成时间（ISO8601文本）';
COMMENT ON COLUMN mcap_episodes.qc_start_time_unix IS 'qc_record记录的采集起始Unix秒字符串';
COMMENT ON COLUMN mcap_episodes.qc_end_time_unix IS 'qc_record记录的采集结束Unix秒字符串';
COMMENT ON COLUMN mcap_episodes.qc_start_time_ns IS 'qc_record记录的采集起始纳秒字符串';
COMMENT ON COLUMN mcap_episodes.qc_end_time_ns IS 'qc_record记录的采集结束纳秒字符串';
COMMENT ON COLUMN mcap_episodes.qc_duration_seconds IS 'qc_record记录的采集时长（秒）';
COMMENT ON COLUMN mcap_episodes.qc_timing_source IS 'qc_record采集时间提取来源（statistics/data-records等）';
COMMENT ON COLUMN mcap_episodes.meta_task_id IS 'meta.json中记录的任务ID';
COMMENT ON COLUMN mcap_episodes.task_name IS '采集任务名称';
COMMENT ON COLUMN mcap_episodes.environment_id IS '采集环境或工位编号';
COMMENT ON COLUMN mcap_episodes.scene_name IS '采集场景名称';
COMMENT ON COLUMN mcap_episodes.meta_operator_id IS 'meta.json中记录的操作员ID';
COMMENT ON COLUMN mcap_episodes.source_recording_id IS '源录制会话ID';
COMMENT ON COLUMN mcap_episodes.device_sn IS '采集设备序列号SN';
COMMENT ON COLUMN mcap_episodes.robot_id IS '机器人编号ID';
COMMENT ON COLUMN mcap_episodes.robot_model IS '机器人型号';
COMMENT ON COLUMN mcap_episodes.device_kit_id IS '设备套件编号';
COMMENT ON COLUMN mcap_episodes.software_baseline IS '机器人软件基线版本';
COMMENT ON COLUMN mcap_episodes.sop_version IS '采集作业SOP版本号';
COMMENT ON COLUMN mcap_episodes.task_list_version IS '云端任务清单版本号';
COMMENT ON COLUMN mcap_episodes.city IS '采集所在城市';
COMMENT ON COLUMN mcap_episodes.state_province IS '采集所在省份';
COMMENT ON COLUMN mcap_episodes.country IS '采集所在国家';
COMMENT ON COLUMN mcap_episodes.upload_status IS '上传回执状态（complete等）';
COMMENT ON COLUMN mcap_episodes.upload_id IS '云端分配的上传任务UploadID';
COMMENT ON COLUMN mcap_episodes.upload_prefix IS '阿里云OSS对象存储目标前缀';
COMMENT ON COLUMN mcap_episodes.upload_completed_at IS '上传确认完成时间（ISO8601文本）';
COMMENT ON COLUMN mcap_episodes.live_status IS '实时状态（idle=空闲/queued=排队中/preparing=准备与校验哈希/uploading=正在上传/verifying=完成确认中/paused=已暂停/error=失败异常/completed=上传完成）';
COMMENT ON COLUMN mcap_episodes.upload_progress IS '当前数据包实时传输进度（0.0至1.0）';
COMMENT ON COLUMN mcap_episodes.transferred_bytes IS '当前数据包已传输字节数（含断点续传已确认部分）';
COMMENT ON COLUMN mcap_episodes.upload_total_bytes IS '当前数据包待上传文件总字节数';
COMMENT ON COLUMN mcap_episodes.upload_speed_bps IS '当前数据包滑窗实时上传速度（字节/秒）';
COMMENT ON COLUMN mcap_episodes.current_upload_file IS '当前正在传输的数据包内相对文件名';
COMMENT ON COLUMN mcap_episodes.failure_stage IS '当前未解决失败所属阶段（scan=MCAP扫描异常/validate=目录或元数据校验失败/review_sync=质检云端同步失败/upload=上传授权或传输失败；正常为空字符串）';
COMMENT ON COLUMN mcap_episodes.failure_reason IS '统一失败原因描述（本地与云端同步记录，原地修复重扫通过、重新开传或上传完成后自动清空）';
COMMENT ON COLUMN mcap_episodes.source_client_id IS '最近一次更新该数据的客户端机器唯一标识';
COMMENT ON COLUMN mcap_episodes.source_hostname IS '最近一次更新该数据的客户端主机名';
COMMENT ON COLUMN mcap_episodes.source_local_ip IS '最近一次更新该数据的客户端局域网IP';
COMMENT ON COLUMN mcap_episodes.source_upload_username IS '最近一次更新该数据的客户端登录上传账号';
COMMENT ON COLUMN mcap_episodes.live_updated_at IS '实时状态、速度或心跳最近刷新时间（超过30秒未刷新的在途上传状态在查询时视为连接中断离线）';
COMMENT ON COLUMN mcap_episodes.first_seen_at IS '该条数据首次汇入云端数据库的时间';
COMMENT ON COLUMN mcap_episodes.last_seen_at IS '该条数据最近一次同步更新的时间';

-- ============================================================================
-- 3. 单条数据元数据原文附属表：mcap_episode_metadata
-- ============================================================================
CREATE TABLE IF NOT EXISTS mcap_episode_metadata (
    episode_id                 TEXT PRIMARY KEY REFERENCES mcap_episodes(episode_id) ON DELETE CASCADE,
    fin_files_json             TEXT NOT NULL DEFAULT '[]',
    qc_incomplete_fields_json  TEXT NOT NULL DEFAULT '',
    qc_selected_items_json     TEXT NOT NULL DEFAULT '',
    qc_record_raw              TEXT NOT NULL DEFAULT '',
    task_instruction           TEXT NOT NULL DEFAULT '',
    task_variation             TEXT NOT NULL DEFAULT '',
    collection_items_json      TEXT NOT NULL DEFAULT '',
    versions_json              TEXT NOT NULL DEFAULT '',
    meta_json_raw              TEXT NOT NULL DEFAULT '',
    upload_final_file          TEXT NOT NULL DEFAULT '',
    upload_final_size          BIGINT NOT NULL DEFAULT 0,
    upload_record_sha256       TEXT NOT NULL DEFAULT '',
    upload_receipt_raw         TEXT NOT NULL DEFAULT '',
    metadata_parse_error       TEXT NOT NULL DEFAULT '',
    updated_at                 TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

COMMENT ON TABLE  mcap_episode_metadata IS '单条MCAP采集数据大文本与原始JSON元数据附属表';
COMMENT ON COLUMN mcap_episode_metadata.episode_id IS '关联主表 mcap_episodes.episode_id 的唯一标识（级联删除）';
COMMENT ON COLUMN mcap_episode_metadata.fin_files_json IS '数据目录内FIN.mcap文件名列表（JSON数组文本）';
COMMENT ON COLUMN mcap_episode_metadata.qc_incomplete_fields_json IS 'qc_record中记录的未填写完整字段列表（JSON文本）';
COMMENT ON COLUMN mcap_episode_metadata.qc_selected_items_json IS 'qc_record中选定的采集物品列表（JSON文本）';
COMMENT ON COLUMN mcap_episode_metadata.qc_record_raw IS 'qc_record.json质检记录文件完整原文';
COMMENT ON COLUMN mcap_episode_metadata.task_instruction IS '任务操作指引长文本说明';
COMMENT ON COLUMN mcap_episode_metadata.task_variation IS '任务变体描述说明';
COMMENT ON COLUMN mcap_episode_metadata.collection_items_json IS 'meta.json中的采集物品清单（JSON文本）';
COMMENT ON COLUMN mcap_episode_metadata.versions_json IS 'meta.json中的采集软件与固件版本信息（JSON文本）';
COMMENT ON COLUMN mcap_episode_metadata.meta_json_raw IS 'meta.json采集元数据文件完整原文';
COMMENT ON COLUMN mcap_episode_metadata.upload_final_file IS '.qc_upload.json回执校验的主FIN文件相对路径';
COMMENT ON COLUMN mcap_episode_metadata.upload_final_size IS '.qc_upload.json回执校验的主FIN文件字节大小';
COMMENT ON COLUMN mcap_episode_metadata.upload_record_sha256 IS '.qc_upload.json回执记录的qc_record.json文件SHA256哈希值';
COMMENT ON COLUMN mcap_episode_metadata.upload_receipt_raw IS '.qc_upload.json上传完成回执完整原文';
COMMENT ON COLUMN mcap_episode_metadata.metadata_parse_error IS '质检或采集元数据JSON解析异常信息';
COMMENT ON COLUMN mcap_episode_metadata.updated_at IS '附属元数据最近同步更新时间';

-- ============================================================================
-- 4. 单条数据多视频通道明细表：mcap_episode_video_topics
-- ============================================================================
CREATE TABLE IF NOT EXISTS mcap_episode_video_topics (
    episode_id      TEXT NOT NULL REFERENCES mcap_episodes(episode_id) ON DELETE CASCADE,
    topic           TEXT NOT NULL,
    channel_id      INTEGER NOT NULL DEFAULT 0,
    schema_name     TEXT NOT NULL DEFAULT '',
    first_frame_ns  BIGINT NOT NULL DEFAULT 0,
    end_frame_ns    BIGINT NOT NULL DEFAULT 0,
    duration_ns     BIGINT NOT NULL DEFAULT 0,
    frame_count     BIGINT NOT NULL DEFAULT 0,
    is_primary      SMALLINT NOT NULL DEFAULT 0,
    PRIMARY KEY (episode_id, topic)
);

COMMENT ON TABLE  mcap_episode_video_topics IS '单条MCAP数据内部全部视频Topic通道精确时长与帧数明细表';
COMMENT ON COLUMN mcap_episode_video_topics.episode_id IS '所属单条数据唯一标识（关联 mcap_episodes.episode_id）';
COMMENT ON COLUMN mcap_episode_video_topics.topic IS '视频通道Topic完整名称';
COMMENT ON COLUMN mcap_episode_video_topics.channel_id IS 'MCAP文件内通道Channel ID';
COMMENT ON COLUMN mcap_episode_video_topics.schema_name IS '视频消息Schema类型名称';
COMMENT ON COLUMN mcap_episode_video_topics.first_frame_ns IS '该通道首帧消息纳秒时间戳';
COMMENT ON COLUMN mcap_episode_video_topics.end_frame_ns IS '该通道尾帧消息纳秒时间戳';
COMMENT ON COLUMN mcap_episode_video_topics.duration_ns IS '该通道首尾帧精确录制时长（纳秒）';
COMMENT ON COLUMN mcap_episode_video_topics.frame_count IS '该通道总视频帧数';
COMMENT ON COLUMN mcap_episode_video_topics.is_primary IS '是否为统计口径选定的主视频通道（0否/1是）';

-- ============================================================================
-- 5. 状态变更静默审计表：mcap_episode_status_logs
-- ============================================================================
CREATE TABLE IF NOT EXISTS mcap_episode_status_logs (
    id                 BIGSERIAL PRIMARY KEY,
    client_id          TEXT NOT NULL,
    local_log_id       BIGINT NOT NULL,
    episode_id         TEXT NOT NULL,
    old_qc_status      TEXT NOT NULL DEFAULT '',
    new_qc_status      TEXT NOT NULL DEFAULT '',
    old_operator_code  TEXT NOT NULL DEFAULT '',
    new_operator_code  TEXT NOT NULL DEFAULT '',
    old_relative_path  TEXT NOT NULL DEFAULT '',
    new_relative_path  TEXT NOT NULL DEFAULT '',
    changed_at         TEXT NOT NULL DEFAULT '',
    synced_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (client_id, local_log_id)
);

CREATE INDEX IF NOT EXISTS idx_mcap_episode_status_logs_ep ON mcap_episode_status_logs(episode_id);

COMMENT ON TABLE  mcap_episode_status_logs IS '单条MCAP数据跨批次质检状态、人员归属或路径变更静默审计日志表';
COMMENT ON COLUMN mcap_episode_status_logs.id IS '云端审计记录自增主键';
COMMENT ON COLUMN mcap_episode_status_logs.client_id IS '产生该变更日志的客户端机器唯一标识';
COMMENT ON COLUMN mcap_episode_status_logs.local_log_id IS '客户端本地SQLite episode_status_logs表自增ID（配合client_id幂等防重）';
COMMENT ON COLUMN mcap_episode_status_logs.episode_id IS '所属单条数据文件夹名唯一标识';
COMMENT ON COLUMN mcap_episode_status_logs.old_qc_status IS '变更前质检状态';
COMMENT ON COLUMN mcap_episode_status_logs.new_qc_status IS '变更后质检状态';
COMMENT ON COLUMN mcap_episode_status_logs.old_operator_code IS '变更前归属采集人员编号';
COMMENT ON COLUMN mcap_episode_status_logs.new_operator_code IS '变更后归属采集人员编号';
COMMENT ON COLUMN mcap_episode_status_logs.old_relative_path IS '变更前无盘符相对路径';
COMMENT ON COLUMN mcap_episode_status_logs.new_relative_path IS '变更后无盘符相对路径';
COMMENT ON COLUMN mcap_episode_status_logs.changed_at IS '客户端本地记录变更发生时间（RFC3339文本）';
COMMENT ON COLUMN mcap_episode_status_logs.synced_at IS '该条审计记录同步写入云端的时间';

-- ============================================================================
-- 6. 上传任务全量审计与清单回执表：mcap_upload_records
-- ============================================================================
CREATE TABLE IF NOT EXISTS mcap_upload_records (
    id                BIGSERIAL PRIMARY KEY,
    source_id         TEXT NOT NULL DEFAULT '',
    upload_id         TEXT NOT NULL DEFAULT '',
    episode_id        TEXT NOT NULL,
    task_dir          TEXT NOT NULL DEFAULT '',
    client_id         TEXT NOT NULL DEFAULT '',
    hostname          TEXT NOT NULL DEFAULT '',
    local_ip          TEXT NOT NULL DEFAULT '',
    user_id           TEXT NOT NULL DEFAULT '',
    username          TEXT NOT NULL DEFAULT '',
    review_id         TEXT NOT NULL DEFAULT '',
    bucket            TEXT NOT NULL DEFAULT '',
    region            TEXT NOT NULL DEFAULT '',
    endpoint          TEXT NOT NULL DEFAULT '',
    prefix            TEXT NOT NULL DEFAULT '',
    status            TEXT NOT NULL DEFAULT '',
    resumed           SMALLINT NOT NULL DEFAULT 0,
    file_count        INTEGER NOT NULL DEFAULT 0,
    total_bytes       BIGINT NOT NULL DEFAULT 0,
    duration_seconds  DOUBLE PRECISION NOT NULL DEFAULT 0,
    elapsed_ms        BIGINT NOT NULL DEFAULT 0,
    meta_json         TEXT NOT NULL DEFAULT '',
    qc_record_json    TEXT NOT NULL DEFAULT '',
    manifest_json     TEXT NOT NULL DEFAULT '',
    receipt_json      TEXT NOT NULL DEFAULT '',
    error_message     TEXT NOT NULL DEFAULT '',
    started_at        TEXT NOT NULL DEFAULT '',
    completed_at      TEXT NOT NULL DEFAULT '',
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (source_id, upload_id)
);

CREATE INDEX IF NOT EXISTS idx_mcap_upload_records_episode ON mcap_upload_records(episode_id);
CREATE INDEX IF NOT EXISTS idx_mcap_upload_records_client ON mcap_upload_records(client_id);
CREATE INDEX IF NOT EXISTS idx_mcap_upload_records_updated ON mcap_upload_records(updated_at DESC);

COMMENT ON TABLE  mcap_upload_records IS 'MCAP数据上传任务全量审计、SHA256文件清单与回执历史表';
COMMENT ON COLUMN mcap_upload_records.id IS '云端上传记录自增主键';
COMMENT ON COLUMN mcap_upload_records.source_id IS '归一化数据来源两级标识（task/uuid）';
COMMENT ON COLUMN mcap_upload_records.upload_id IS '业务云端分配的上传授权UploadID（与source_id组成唯一约束）';
COMMENT ON COLUMN mcap_upload_records.episode_id IS '单条数据文件夹名唯一标识';
COMMENT ON COLUMN mcap_upload_records.task_dir IS '所属任务目录名';
COMMENT ON COLUMN mcap_upload_records.client_id IS '发起本次上传的客户端机器唯一标识';
COMMENT ON COLUMN mcap_upload_records.hostname IS '发起本次上传的客户端主机名';
COMMENT ON COLUMN mcap_upload_records.local_ip IS '发起本次上传的客户端局域网IP';
COMMENT ON COLUMN mcap_upload_records.user_id IS '执行上传的云端账号ID';
COMMENT ON COLUMN mcap_upload_records.username IS '执行上传的云端账号用户名';
COMMENT ON COLUMN mcap_upload_records.review_id IS '关联的云端质检记录ReviewID';
COMMENT ON COLUMN mcap_upload_records.bucket IS '上传目标阿里云OSS Bucket名称';
COMMENT ON COLUMN mcap_upload_records.region IS '上传目标阿里云OSS Region区域';
COMMENT ON COLUMN mcap_upload_records.endpoint IS '实际传输采用的OSS Endpoint地址（内网或公网）';
COMMENT ON COLUMN mcap_upload_records.prefix IS '授权写入的OSS对象路径前缀';
COMMENT ON COLUMN mcap_upload_records.status IS '本次上传任务状态（authorized/uploading/completed/error）';
COMMENT ON COLUMN mcap_upload_records.resumed IS '本次上传是否命中云端断点续传授权（0否/1是）';
COMMENT ON COLUMN mcap_upload_records.file_count IS '上传清单包含的文件总个数';
COMMENT ON COLUMN mcap_upload_records.total_bytes IS '本次上传数据包总字节数';
COMMENT ON COLUMN mcap_upload_records.duration_seconds IS '数据包采集时长（秒）';
COMMENT ON COLUMN mcap_upload_records.elapsed_ms IS '本次OSS实际传输耗时（毫秒）';
COMMENT ON COLUMN mcap_upload_records.meta_json IS '上传授权时冻结的meta.json原文';
COMMENT ON COLUMN mcap_upload_records.qc_record_json IS '上传授权时冻结的qc_record.json原文';
COMMENT ON COLUMN mcap_upload_records.manifest_json IS '上传文件相对路径、字节数与SHA256清单JSON';
COMMENT ON COLUMN mcap_upload_records.receipt_json IS '上传完成后生成的.qc_upload.json回执原文';
COMMENT ON COLUMN mcap_upload_records.error_message IS '上传失败时的错误详情（成功后为空）';
COMMENT ON COLUMN mcap_upload_records.started_at IS '上传授权或传输开始时间（RFC3339文本）';
COMMENT ON COLUMN mcap_upload_records.completed_at IS '上传确认完成时间（ISO8601文本）';
COMMENT ON COLUMN mcap_upload_records.updated_at IS '该条上传审计记录最近同步时间';

-- ============================================================================
-- 7. 网盘内网线路分布式互斥租约表：mcap_netdisk_route_leases
-- ============================================================================
CREATE TABLE IF NOT EXISTS mcap_netdisk_route_leases (
    route_key          TEXT PRIMARY KEY,
    holder_client_id   TEXT NOT NULL DEFAULT '',
    holder_hostname    TEXT NOT NULL DEFAULT '',
    holder_local_ip    TEXT NOT NULL DEFAULT '',
    acquired_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    renewed_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_mcap_netdisk_route_leases_expires ON mcap_netdisk_route_leases(expires_at);

COMMENT ON TABLE  mcap_netdisk_route_leases IS '网盘内网1G出口带宽分布式分流槽位表（确保同一时间仅1台上传走1G内网，其余自动分流2G公网以充分利用3G总出口带宽）';
COMMENT ON COLUMN mcap_netdisk_route_leases.route_key IS '互斥路由槽位键（如 netdisk_intranet）';
COMMENT ON COLUMN mcap_netdisk_route_leases.holder_client_id IS '当前持有内网独占租约的客户端机器唯一标识';
COMMENT ON COLUMN mcap_netdisk_route_leases.holder_hostname IS '当前持有者的操作系统主机名';
COMMENT ON COLUMN mcap_netdisk_route_leases.holder_local_ip IS '当前持有者的局域网IPv4地址';
COMMENT ON COLUMN mcap_netdisk_route_leases.acquired_at IS '本次连续持有租约的首次抢占时间';
COMMENT ON COLUMN mcap_netdisk_route_leases.renewed_at IS '最近一次续租心跳时间';
COMMENT ON COLUMN mcap_netdisk_route_leases.expires_at IS '租约自动过期时间（超时未续租将自动释放供其他客户端接管）';
```

---

## 多客户端防退化合并与实时心跳超时规则

### 多客户端并发上报合并策略

当同一块移动硬盘或同一条 `episode_id` 先后在不同电脑上执行扫描、手动质检或挂载上传时，`mcap_episodes` 的 `ON CONFLICT (episode_id) DO UPDATE` 严格执行以下防退化规则：

- **主视频精确时长防退化**：若云端库内已有精确视频 Topic 扫描结果（`mcap_episodes.primary_topic NOT IN ('', 'upload_global') AND mcap_episodes.primary_duration_ns > 0`），而新上报来自仅挂载上传页尚未执行视频 Topic 扫描的客户端（`EXCLUDED.primary_topic IN ('', 'upload_global')`），则保留云端原有的 `primary_topic`、`primary_duration_ns`、`primary_frame_count`、`video_topic_count`、`scan_status`，且不清空 `mcap_episode_video_topics` 明细。
- **采集人员归属防退化**：若新上报的 `operator_code` 为空或 `未分配`，而云端已有明确归属人员，则保留原 `operator_code` 与 `operator_source`。
- **已上传完成单向防回退**：一旦任一客户端已确认上传完成（`mcap_episodes.uploaded = 1`），后续其他电脑若扫到未带 `.qc_upload.json` 的旧备份盘（`EXCLUDED.uploaded = 0`），绝不将 `uploaded` 冲回 `0`，并继续保留原 `upload_id`、`upload_prefix`、`upload_completed_at`、`has_upload_receipt = 1` 及 `live_status = 'completed'`。
- **同账号多机并发处理同一 `episode_id`**：即使多台电脑登录同一个上传账号，`mcap_episodes` 仍严格按全局唯一主键 `episode_id` 合并（保留精确主视频时长与 `uploaded = 1` 单向锁），同时将 `source_client_id`、`source_hostname`、`source_local_ip` 更新为最近上报节点；不同授权批次的上传审计记录在 `mcap_upload_records` 中按 `(source_id, upload_id)` 分别留存。
- **失败原因记录与修复清空**：不删除任何已入库记录；当客户端原地修复文件重扫通过、重新进入上传传输或上传确认完成时，新上报的 `failure_stage = ''` 且 `failure_reason = ''` 直接覆盖清空云端原有的失败原因。

### 在途上传心跳与超时离线转换

- 客户端在上传状态发生跃迁时立即同步；处于传输进行中（`preparing` / `uploading` / `verifying`）时，每 **3 秒** 批量向 `mcap_episodes` 与 `mcap_client_nodes` 刷新进度、实时上传速度及心跳时间戳 `live_updated_at = NOW()`。
- 云端统计查询与导出统一在 SQL 层计算有效实时状态：当 `live_status IN ('preparing', 'uploading', 'verifying')` 且 `live_updated_at < NOW() - INTERVAL '30 seconds'` 时，自动在查询结果中映射为 `offline`（界面与导出报表显示为「连接中断/离线」），同时将该条记录展示的 `upload_speed_bps` 置为 `0`，防止客户端断电、强关进程或断网后永久残留虚假的正在上传状态与速率。

### 网盘 1G 内网 / 2G 公网带宽分流与 PG 离线/高负载抗拥塞容错

- **仅在上传网盘时占槽（单 RTT 原子 SQL）**：客户端默认采用 `auto` 自动分流模式。仅当本机真正处于网盘上传状态时，才通过单条 CTE SQL（`WITH attempt AS (INSERT ... ON CONFLICT ... RETURNING) SELECT ... UNION ALL SELECT ...`，无论成功与否仅需 **1 次网络 RTT**）抢占/续租 `mcap_netdisk_route_leases` 中的唯一 1G 内网槽位（**90 秒 TTL**，常规每 **15 秒** 续租/探测）；空闲、暂停、传完或安全退出时立即主动删除本机租约，让出 1G 内网供其他正在上传的机器使用。
- **1G 网卡跑满抗延迟抖动**：
  - 连接池保持 `MinConns = 1` 常驻长连接 + `15s` TCP KeepAlive，避免满载时反复新建连接；在线状态偶发 `DeadlineExceeded` 需连续 3 次失败才熔断为离线，防止满载毛刺误判整个 PG 离线。
  - **本地租约宽限期保留**：若本机已持有 1G 内网租约且距本地过期时间仍大于 12 秒，单次续租因带宽跑满超时时**继续保持 1G 内网不回切公网**，并在 5 秒后加快重试续租，避免线路乒乓抖动和白白浪费已占槽位；仅当宽限期耗尽或 PG 在线确认归属他人时才退让至 2G 公网。
  - **开传零阻塞与离线 0ms 回落**：前台开传抢锁限时 `1.8s`（PG 极慢时立即先走 2G 公网起传，不阻塞开传）；当 PG 已处于离线/禁用态时，`currentPool()` **0ms 立即返回** 并自动走 2G 公网，同时异步唤醒后台退避重连。
