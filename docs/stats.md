# 质检元数据、排班归属与人员时长统计

本文档描述 `mcap-time` 的质检元数据解析、人员排班归属、人员时长统计看板（含本地统计与云端 PostgreSQL 汇总子 Tab）与多 Sheet Excel 导出逻辑（后端对应 [qcmeta.go](../internal/qcmeta/qcmeta.go)、[schedule.go](../internal/schedule/schedule.go)、[ingest.go](../internal/statsdb/ingest.go)、[cloud_sync_store.go](../internal/statsdb/cloud_sync_store.go)、[query.go](../internal/statsdb/query.go)、[export.go](../internal/statsdb/export.go)、[stats_api.go](../internal/server/stats_api.go)、[cloud_stats_api.go](../internal/server/cloud_stats_api.go) 及 [internal/cloudpg/](../internal/cloudpg/)，前端对应 [stats.js](../web/js/stats.js)；云端数据库表结构见 [postgres.md](postgres.md)）。

该模块对采集目录**严格保持只读**，不会修改或生成采集目录内的任何文件。

---

## 1. 质检状态判定优先级与元数据提取

`internal/qcmeta` 从单条数据目录 `<uuid>/` 只读提取质检状态、质检账号、采集元数据与上传回执：

### 1.1 质检状态判定优先级（对齐 MCAP Inspector）

1. **位于 `fail_data` 桶下**（无论是否存在标记文件）或存在 `.qc_fail` 文件 -> **`fail`**（`qc_status_source` 为 `fail_dir+.qc_fail` / `fail_dir` / `.qc_fail`）。
2. 存在 `.qc_pass` 文件 -> **`pass`**（`qc_status_source = ".qc_pass"`）。
3. 读取 `qc_record.json` 中合法的 `status`（`pass` / `fail` / `pending`） -> 采用该值（`qc_status_source = "qc_record"`）。
4. 以上均不存在 -> 回退 **`pending`**（`qc_status_source = "default_pending"`）。

> 说明：规范要求 `.qc_pass` 与 `.qc_fail` 为 **0 字节普通文件**；若统计阶段发现标记文件非空，仅记录 `marker_warning` 告警而不篡改磁盘文件。

### 1.2 元数据与上传回执提取清单

- **`qc_record.json`**：提取 `inspector`（质检员 ID、用户名、供应商，独立字段保存，**绝不替代采集人员**）、`collector`、质检起止时间（`inspection_started_at` / `updated_at` / `ended_at`）、记录采集时间（Unix / NS / `qc_duration_seconds` / `timing_source`）与原始 JSON（`qc_record_raw`）。
- **`meta.json`**：提取 `task-id`、`task_name`、`environment-id`、`scene_name`、`operator-id`、`device-sn`、`robot-id`、`robot-model`、`software-baseline`、`sop-version`、`collection_items`、`versions` 及原文（`meta_json_raw`）。
- **`.qc_upload.json`**：仅当 `status == "complete"` 且 `uploadId` 与 `prefix` 均非空时判定为 `uploaded = 1`，同步提取 `upload_final_file`、`upload_final_size`、`upload_record_sha256` 及 `upload_receipt_raw`。
- **存在性标志位**：同时检测 `meta.before-qc.json` 与 `metadata.yaml` 是否存在。

---

## 2. 操作时间提取与采集人员归属规则

### 2.1 操作时间提取优先级

1. 优先解析数据文件夹名前缀 `YYYYMMDD_HHMMSS[_mmm]`（`operate_time_source = "folder_name"`），支持带毫秒或 6 位日期后缀。
2. 文件夹名不包含时间戳时，依次回退主视频 Topic 首帧时间（`mcap_first_frame`）、MCAP 全局起始时间（`mcap_global_start`）、`qc_record.json` 起止时间（`qc_record`）。

### 2.2 `人员.txt` 解析格式

扫描时按如下顺序查找磁盘 `人员.txt`：**扫描目录所在磁盘根目录（如 `E:\人员.txt`）-> 扫描目录自身 -> 逐级父目录**；未找到磁盘文件时自动使用 SQLite `schedule_rules` 表中维护的排班规则。

`人员.txt` 支持注释行（`#` 或 `//`）、行尾 `#` 注释、多时间段逗号分隔及跨午夜时段（如 `22:00-02:00`）：

```text
# 默认排班（不带日期，对所有未配置专属日期排班的日子生效）
op01  8:00-12:00
op02  13:00-18:00,19:00-21:30

# 指定日期覆盖（YYYY-MM-DD / YYYY/MM/DD / YYYYMMDD 均可）
2026-12-16 op11 08:00-15:00
2026-12-16 op01 15:00-22:00
```

### 2.3 人员归属三层优先级与未覆盖告警

1. **第一优先（排班时段匹配）**：
   - 若数据操作日期在当前生效规则中存在「指定日期规则」，优先匹配该日期下的时间段；未命中时匹配不限日期的「默认规则」。
   - 时间匹配优先使用半开区间 `[start, end)`，若跨午夜（`end <= start`）则拆分为当日 `[start, 24:00)` 与次日凌晨 `[00:00, end)` 校验。
   - 规则来源标记为 `disk_schedule`（磁盘 `人员.txt`）或 `db_schedule`（数据库 `schedule_rules`）。
2. **第二优先（目录后缀回退）**：未命中任何排班时段时，提取任务目录名结尾人员编号（如 `PRT-584_site_006_op11` 中的 `op11`，`operator_source = "dir_suffix"`）。
3. **第三优先（未分配）**：仍无有效编号时记为 `未分配`（`operator_source = "unassigned"`）。

> **排班未覆盖提醒（`schedule_warning`）**：只要当前存在任何生效排班规则，而某条数据的操作时间未落入排班范围（或无法解析操作时间），即使回退到目录后缀或 `未分配`，系统仍会记录 `schedule_warning` 并在前端 KPI、数据明细行及导出 Excel 中高亮警示，且支持一键筛选「仅看排班未覆盖」。

---

## 3. 统计口径与本次实际上传完成直入库规则

### 3.1 唯一汇总口径

- 数据库同时保存 `primary_duration_ns`（主视频 Topic 精确时长）、`global_duration_ns`（MCAP 全局消息时长）、`qc_duration_seconds`（质检记录时长）以及全量 `episode_video_topics`。
- **人员时长统计看板（`QuerySummary`）、每日统计（`QueryDailyOperatorSummary`）与 Excel 导出报表严格仅按 `primary_duration_ns` 汇总**，界面不提供口径切换选项，保证多人统计口径唯一。

### 3.2 「实际上传完成」计入人员时长统计

为了在「不强迫用户重扫目录」的前提下让上传产出实时反映在人员统计中，[manager.go](../internal/uploader/manager.go) 与 [ingest.go](../internal/statsdb/ingest.go) 约定严格区分**本次实际上传**与**云端历史对账**：

| 触发场景 | 数据库动作 | 时长与人员处理原则 |
| --- | --- | --- |
| **本工具实际完成 OSS 上传并成功调用 `POST /api/uploads/:id/complete`** | `OnActualUploadCompleted` -> `UpsertUploadedEpisode` | **零额外磁盘 I/O**：<br>1. 若 `episode_id` **已在 `episodes` 中**（此前已扫描过）：严格保留原 `primary_duration_ns`、`primary_topic`、`operator_code`、排班字段与 `episode_video_topics`，仅更新 `qc_status='pass'`、`has_pass_marker=1`、`has_upload_receipt=1`、`uploaded=1`、`live_status='completed'` 并清空失败原因。<br>2. 若 `episode_id` **尚不在库中**：直接按 `FIN.mcap` `global_duration_ns` 作为初始 `primary_duration_ns`（`primary_topic = "upload_global"`），采集员按 `dir_operator_suffix -> meta.json operator-id -> 未分配` 归属（若后续用户执行了目录扫描，`SaveScanBatch` 会将其平滑升级为精确主视频 Topic 时长与排班规则匹配人员）。 |
| **手动质检判定合格 / 不合格 / 撤销及上传目录挂载刷新** | `SyncManualReviewState` / `SyncUploadLibraryBatch` / `UpdateEpisodeLiveUploadState` | 实时同步质检状态、目录桶（`data_original` / `fail_data`）、上传实时阶段与统一失败原因（`scan`/`validate`/`review_sync`/`upload`）至本地 SQLite 并异步补推至云端 PostgreSQL；修复重扫或重新开传后自动清空失败原因。 |
| **仅云端对账确认（`Reconcile` 命中 `/api/uploads/status` 历史记录，或 `/authorize` 直接返回 `complete`）** | `OnUploaded` -> `MarkEpisodeUploaded` | 仅当 `episode_id` 已存在于 `episodes` 时同步更新其 `uploaded=1` 与回执字段，**不向统计表新增未扫描条目**。 |

---

## 4. Excel（`.xlsx`）4-Sheet 报表导出规范

仅保留 `.xlsx` 导出（已移除 CSV 导出），由 [export.go](../internal/statsdb/export.go) 生成以下 4 个 Sheet：

| Sheet 名称 | 核心内容与样式要求 |
| --- | --- |
| **人员汇总** | 按当前筛选条件展示每位采集人员的总条数、总时长（`[h]:mm:ss` 原生 Excel 数值）、合格/不合格/待质检/已上传拆分条数与时长、合格率（`0.00%`）、出勤天数与涉及任务数 |
| **每日人员统计** | 按「采集人员 + 操作日期」二维聚合每天工作量，日期列使用 `yyyy-mm-dd` 原生日期类型，时长使用 `[h]:mm:ss` 与小时（`0.0`）双列呈现 |
| **每日时长柱状图** | 专门汇总并绘制各采集人员**每日合格/不合格堆积柱状图**：数值统一采用小时（保留 `1` 位小数），仅绘制合格与不合格（保留合格绿色与不合格红色语义区分，待质检不计入图表），X 轴显式设置 `yyyy-mm-dd` 日期格式 |
| **数据明细** | 导出筛选范围内的逐条明细（本地导出固定 36 列，云端导出在第 37~41 列追加「实时上传状态」「上传进度」「实时上传速度(MB/s)」「失败原因」「来源客户端」）；**严禁包含「相对路径」「来源桶」「时间来源」「归属来源」四列**；所有日期/时间列均使用 Excel 原生日期时间格式（`yyyy-mm-dd hh:mm:ss`），时长使用 `[h]:mm:ss` |

---

## 5. 排班归属与统计入库流程图

```mermaid
flowchart TD
    Ep["单条数据目录 <uuid>"] --> OpTime["解析操作时间: 文件夹前缀 -> 主视频首帧 -> 全局起始 -> qc_record"]
    OpTime --> ReadSched{"检查磁盘根目录及父目录 人员.txt"}
    ReadSched -->|"存在"| UseDisk["加载磁盘排班规则 (disk_schedule)"]
    ReadSched -->|"不存在"| UseDB["加载 SQLite schedule_rules (db_schedule)"]

    UseDisk --> MatchRule["先匹配指定日期规则, 未命中再匹配默认规则 (支持跨午夜)"]
    UseDB --> MatchRule
    MatchRule -->|"命中时段"| HitOp["归属命中人员"]
    MatchRule -->|"未命中"| HasRules{"生效规则非空?"}
    HasRules -->|"是"| MarkWarn["设置 schedule_warning 未覆盖提示"]
    HasRules -->|"否"| SuffixCheck
    MarkWarn --> SuffixCheck{"任务目录末尾含人员后缀?"}
    SuffixCheck -->|"是"| HitSuffix["回退目录后缀 (dir_suffix)"]
    SuffixCheck -->|"否"| Unassigned["记为 未分配 (unassigned)"]

    HitOp --> StoreStats["统计主表 episodes 严格按 primary_duration_ns 汇总"]
    HitSuffix --> StoreStats
    Unassigned --> StoreStats

    ActualUp["上传模块 /complete 确认成功"] --> ExistsDB{"episode_id 是否已在库?"}
    ExistsDB -->|"已存在"| KeepScanned["保留原主视频时长与排班人员, 仅刷新 pass 与 uploaded=1"]
    ExistsDB -->|"不存在"| DirectInsert["按 global_duration_ns 与后缀/meta 采集员直接入库统计"]
```
