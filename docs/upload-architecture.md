# mcap-time 模块架构与上传业务全流程文档

本文档基于 `MCAP-Inspector-1.2.16-win32-x64.exe` 解包源码与 `mcap-time` 现行 Go 实现整理，明确三大功能模块的职责与读写边界，并详细说明 MCAP 合格判定、元数据维护、云端接口交互、五层查重及纯 Go 高并发上传流程。

---

## 1. 功能模块划分与职责边界（mcap-time Go）

`mcap-time` 将采集数据管理划分为三个独立、解耦的功能页签与后端子系统，各自保持清晰的读写边界：

| 功能模块 | 前端入口 | 后端核心包 / 接口 | 对采集目录的权限 | 核心职责 |
| --- | --- | --- | --- | --- |
| **目录扫描** | [scan.js](../web/js/scan.js)<br>[directory-browser.js](../web/js/app/directory-browser.js) | `internal/scanner`<br>`internal/mcap`<br>`POST /api/scan`<br>`GET /api/video` | **严格只读**<br>（仅用户显式点击删除时触发目录删除） | 自动识别多级目录并联动 `data_original` 与 `fail_data`（任意层级自动跳过 `yujian`），解析主视频 Topic 精确时长、按统计日期分组汇总与明细过滤，支持 H.264/H.265 视频播放 |
| **人员时长统计** | [stats.js](../web/js/stats.js) | `internal/statsdb`<br>`internal/schedule`<br>`internal/qcmeta`<br>`/api/stats/*` | **严格只读** | 以 `episode_id` 为 SQLite 主键持续累加、保存剥离盘符的正斜杠相对路径、复用未变更 `FIN.mcap` 解析缓存、`人员.txt`/库内排班时间段匹配与未覆盖提醒、4-Sheet `.xlsx`（含堆积柱状图）导出 |
| **独立数据上传** | [upload.js](../web/js/upload.js) | `internal/uploader`<br>`internal/server/upload_api.go`<br>`/api/upload/*` | **受控写入**<br>（仅写 `.qc_upload.json` 原子回执；自动验收或云端异常恢复时先备份原文件再修复元数据与标记） | 完全对齐 MCAP Inspector 1.2.16 云端认证、租约、两级目录与 SHA-256 校验、`/api/uploads/status` 对账、STS 授权、元数据异常恢复；选目录后仅核对状态不自动开传，支持查看/按需获取并复制完整 AK/SK/SecurityToken |
| **公共基础设施** | [context.js](../web/js/app/context.js)<br>[dom.js](../web/js/core/dom.js)<br>[format.js](../web/js/core/format.js) | `main.go`<br>`internal/server/server.go`<br>`internal/fsbrowse` | 本地配置目录与目录浏览 | HTTP 服务启停（`127.0.0.1:0` 动态端口）、安全退出、静态资源嵌入（`//go:embed web/*`）、磁盘目录浏览与系统资源管理器拉起 |

### 已移除与不实现的功能边界

- **已从 Go 上传模块移除**：动态带宽调优控制器（`BandwidthController`、`AutoTune`、`TargetMbps`、`PartParallel` 手动调节）。分片大小（4~64 MiB）与单文件分片并发（1~12 路）现按文件大小自动计算分配。
- **已从扫描与统计模块移除**：CSV 导出（仅保留 `.xlsx` 多 Sheet 导出）、目录扫描页视频 Topic 手动下拉（统一按默认主视频 Topic 统计与播放）。
- **定位差异（不实现桌面质检交互）**：`mcap-time` 定位为视频时长统计、人员工时核算与合格数据高效上传工具，不包含 `MCAP-Inspector` 中的 Foxglove 布局质检回放器、人工点检打标（`pass`/`fail`/`undo`/`reinspect`）以及 Electron 桌面端 OTA 自更新功能。

```mermaid
flowchart LR
    UI["Web 前端 (Native ES Modules)"]
    Scan["目录扫描模块 (internal/scanner + internal/mcap)"]
    Stats["人员时长统计模块 (internal/statsdb + internal/schedule + internal/qcmeta)"]
    Upload["独立数据上传模块 (internal/uploader + upload_api.go)"]
    Disk["采集数据目录 (data_original / fail_data)"]
    DB[("本地 SQLite (mcap-time.db)")]
    Cloud["云端调度服务 (MCAP Inspector API)"]
    OSS[("阿里云 OSS (cn-beijing)")]

    UI -->|"/api/scan, /api/video"| Scan
    UI -->|"/api/stats/*, /api/schedule"| Stats
    UI -->|"/api/upload/* + SSE /api/upload/events"| Upload

    Scan -->|"严格只读 (mcap 解析与流式读取)"| Disk
    Stats -->|"严格只读 (qcmeta 元数据与 人员.txt)"| Disk
    Scan -->|"同步入库 Upsert"| DB
    Stats -->|"看板聚合与 Excel 导出"| DB

    Upload -->|"只读扫描 + 受控回执/备份恢复"| Disk
    Upload -->|"单条完成联动 MarkEpisodeUploaded"| DB
    Upload <-->|"HTTPS 认证/策略/状态对账/STS 授权"| Cloud
    Upload -->|"纯 Go SDK 直传/自适应分片续传"| OSS
```

---

## 2. MCAP-Inspector 1.2.16（exe）MCAP 处理与合格判定机制

### 2.1 目录层级与唯一录制文件约束

1. **两级目录结构**：打开采集根目录 `<root>`（禁止直接选中 `fail_data` 作为原始根目录）后，仅识别 `<root>/<task>/<uuid>/` 两级目录结构（忽略 `.` 开头目录及符号链接）。直接散落在 `<task>/` 下的 `FIN.mcap` 跳过并告警。
2. **唯一 `FIN.mcap` 校验**：递归扫描 `<uuid>/` 下的 `*FIN.mcap`（忽略隐藏目录与符号链接）：
   - 每个 `<uuid>/` 必须存在且**仅存在 1 个** `*FIN.mcap`；
   - 若存在多个 `FIN.mcap`，标记 `error` 阻塞质检完成与上传，提示用户整理后再操作。
3. **跨目录归档并存保护**：若同一个 `<task>/<uuid>` 同时出现在 `<root>` 与同级 `fail_data` 下，发出告警且拒绝合并，保留现场供人工核对。

### 2.2 MCAP 文件结构校验与三级时长提取

`mcap.cjs` 解析单个 `*FIN.mcap` 时严格校验结构完整性（`mcap-time` 的 `internal/uploader/mcap_timing.go` 对齐该逻辑）：

1. **头部与尾部校验**：文件大小至少 37 字节；验证文件头 8 字节魔数 `[137, 77, 67, 65, 80, 48, 13, 10]`（`\x89MCAP0\r\n`）及文件尾 37 字节 Footer（`opcode = 2`、记录长度 `20`、`summaryStart` 偏移、尾 8 字节魔数）。缺少有效 Footer 视为写入未完成或损坏。
2. **优先读取 Summary（`summaryStart != 0`）**：
   - Summary 区域小于等于 8 MiB 时一次性读入内存，否则流式顺序读取；
   - 提取 `Channel` 记录（`opcode = 4`）中的全部 Topic 列表；
   - 优先级 1：**`Statistics`（`opcode = 11`）**：当 `messageCount > 0` 时直接取 `messageStartTime` 与 `messageEndTime`（`source = "statistics"`）；
   - 优先级 2：**`ChunkIndex`（`opcode = 8`）**：汇总所有 ChunkIndex 的最小起始时间与最大结束时间（`source = "chunk-index"`）。
3. **数据区顺序扫描回退（无 Summary 或未得时间时）**：
   - 从第 8 字节起顺序遍历至 `summaryStart`（或 Footer 前），遇 `DataEnd`（`opcode = 15`）停止；
   - 收集 `Message`（`opcode = 5`）和 `Chunk`（`opcode = 6`）的起止时间戳（`source = "data-records"`）。
4. **时长合法性**：要求 `endTimeNs >= startTimeNs`，并生成纳秒字符串及 `s.nnnnnnnnn` 秒级 Unix 时间；自动验收模式额外校验 `0 < durationSeconds <= 604800`（不超过 7 天）。

### 2.3 质检状态判定优先级与落盘动作

1. **状态读取优先级（`episode-state.cjs` `readStatus`）**：
   - 所有 `.qc_pass` / `.qc_fail` 必须是 **0 字节普通文件**（非空文件直接抛错阻止误判）。
   - 第一优先：存在 `.qc_fail`（或位于 `fail_data`） -> **`fail`**；
   - 第二优先：存在 `.qc_pass` -> **`pass`**；
   - 第三优先：读取 `qc_record.json` 中合法的 `status`（`pass` / `fail` / `pending`），若为 `pass` 或 `fail` 则自动补写对应的 0 字节标记文件；
   - 第四优先：回退 **`pending`**。
2. **人工判定流程（`automaticAcceptance = false`）**：
   - 先校验未处于上传队列且未获云端上传授权；读取 MCAP 真实起止时间（判定 `fail` 时允许缺时间）；
   - 以独占目录队列落盘 `meta.json` 与 `qc_record.json`（首次修改前先备份 `meta.before-qc.json`）；
   - 若判 **`pass`**：写入 0 字节 `.qc_pass`（清除 `.qc_fail`），记录本地历史与 review 缓存，异步上报 `POST /api/reviews` 并自动入队上传；
   - 若判 **`fail`**：写入 0 字节 `.qc_fail`，写入待恢复事务日志（`reviews.pending`）并创建排他锁 `<dest>.qc-moving`，原子 `rename` 目录至同级 `fail_data/<task>/<uuid>`，失败时回滚状态；
   - 支持 **撤销（`undo`）**（上传授权前把 `fail_data` 移回原处或恢复原状态）及 **重检（`reinspect`）**（先中断上传、调用 `POST /api/reinspect`、备份当前状态至 `.qc-history/`、移回原目录、重置为 `pending` 并删除 `.qc_upload.json`）。
3. **自动验收流程（`automaticAcceptance = true`）**：
   - 仅当云端策略下发 `automaticAcceptance: true` 时激活；针对待处理（`pending`）条目自动完成验收；
   - 先按 `collection-form.cjs` 规则从目录名（`PRT-xxx`、`site_x`、`op_xx`）或现有 `meta.json` 解析并唯一匹配云端 `tasks` 中的任务，补齐 `environment-id` 与 `operator-id`；
   - 校验 `FIN.mcap` 时长有效（`0 < duration <= 604800`）后，验证写入静止（对比 `size`、`mtimeMs`、`ino` 一致）并调用云端 `POST /api/reviews`（`method = "automatic"`），**云端确认成功后再落盘 `meta.json`、`qc_record.json` 并写入 `.qc_pass`**，避免本地已变绿但云端未入账。

```mermaid
flowchart TD
    Start["扫描目录 root/task/uuid"] --> CheckDir{"校验两级结构且唯一 FIN.mcap?"}
    CheckDir -->|"否 (多文件或目录越级)"| MarkErr["标为 error 并阻塞上传"]
    CheckDir -->|"是"| CheckMcap["校验 MCAP 头尾魔数并提取时间"]
    CheckMcap --> ReadState["读取状态: .qc_fail -> .qc_pass -> qc_record.json -> pending"]

    ReadState -->|"fail / 位于 fail_data"| ArchiveFail["仅统计与归档展示 (禁止上传)"]
    ReadState -->|"pending"| ModeCheck{"automaticAcceptance?"}
    ModeCheck -->|"false (人工模式)"| WaitManual["保持 pending 等待人工质检"]
    ModeCheck -->|"true (自动验收)"| AutoCheck["匹配云端任务 + 校验 FIN.mcap 时长与静止状态"]
    AutoCheck -->|"通过"| CloudAuto["POST /api/reviews (method=automatic)"]
    CloudAuto -->|"成功"| WritePass["备份后落盘 meta.json + qc_record.json + .qc_pass"]

    ReadState -->|"pass"| ReadyPass["标记为合格 (pass) 进入上传候选"]
    WritePass --> ReadyPass
```

---

## 3. 元数据维护、云端接口交互与查重机制

### 3.1 元数据文件体系与防损保护机制

单条 `<uuid>/` 目录下涉及的文件与保护目录：

| 文件 / 目录 | 生成时机与保护机制 | 核心内容 |
| --- | --- | --- |
| `meta.json` | 采集生成 / 质检补齐；修改前先写入 `pending-save.json` 两阶段日志，支持断点自动回滚 | `episode-uuid`、`task-id`、`environment-id`、`scene_name`、`operator-id`、采集起止 Unix/时长、设备基线信息、`collector`、`collection_items` |
| `qc_record.json` | 质检落盘；随 `meta.json` 成对原子替换 | `schema_version`、`episode_uuid`、`status`、`acceptance_method`、质检时间戳、`start_time_ns`/`end_time_ns`、`inspector`、`collector`、`task_id` |
| `meta.before-qc.json` | 首次改动 `meta.json` 前创建（`wx` 排他持久化）；若目录不可写则写入本地 `metadata-recovery/<sha256>/original-meta.json` | 质检前的原始 `meta.json` 字节快照，清单生成时自动跳过不上传 |
| `.qc_upload.json` | 上传并在云端 `/complete` 确认后原子写入 | `status: "complete"`、`uploadId`、`prefix`、`completedAt`、录制指纹 `identity` |
| `.qc-cloud-recovery/` | 遇 `RESUME_METADATA_MISMATCH` 或云端质量记录恢复时创建 | 替换前的原文件 SHA-256 备份 + `recovery-*.json` / `quality-recovery-*.json` 审计记录 |
| `.qc_pass` / `.qc_fail` | 0 字节普通空文件，代表磁盘最终生效的质检结论 | 无内容（`size == 0`） |

### 3.2 云端 HTTP 接口交互清单

所有请求统一附带 `X-Client-Version`、`X-Client-Platform`、`X-Client-Arch` 请求头；受保护接口附加 `Authorization: Bearer <token>`。`CloudClient` 通过 `10~60s`（默认 `25s`）动态租约锁定保证在线权威性：

| 接口 | 方法 / 鉴权 | exe 超时 | 职责与交互细节 |
| --- | --- | --- | --- |
| `/api/policy` | `GET` / 可选 Token | `12s` | 每 `3s` 轮询获取版本强制要求、设备锁定状态、租约秒数（钳位 `10~60s`）、供应商列表及统计 |
| `/api/register` | `POST` / 无 | `15s` | 注册账号并返回 `token` 与 `user`，凭据编码持久化到 `device.json` |
| `/api/login` | `POST` / 无 | `15s` | 登录并切换会话纪元（`sessionEpoch`），按 `account-<userId>.json` 恢复该账号本地缓存 |
| `/api/logout` | `POST` / Bearer | `15s` | 先冲刷待同步 `pendingReviews`（有未同步记录禁止退出），备份账号状态并删除本机凭据 |
| `/api/bootstrap` | `GET` / Bearer | `15s` | 登录后首次及每 `60s` 刷新任务清单 `tasks`、物品登记表 `items`、`metaDefaults` 与累计合格时长 |
| `/api/reviews` | `POST` / Bearer | `15s` | 提交质检记录（人工模式或 `method="automatic"`）；`400/409/422` 隔离至 `reviewSyncFailures` 并置状态锁定 |
| `/api/reinspect` | `POST` / Bearer | `15s` | exe 端重检时带幂等 `requestId` 请求云端解锁原质检/上传记录 |
| `/api/packages` | `POST` / Bearer | `15s` | 每 `15s`（或目录变化时）按 `500` 条分批上报本地磁盘采集清单与汇总状态 |
| `/api/uploads/status` | `POST` / Bearer | `15s` | 按 `100` 条分批发送 `{sourceId, identity}`，批量查询云端已上传确认与有效质检记录 |
| `/api/uploads/authorize` | `POST` / Bearer | `60s` | 携带 `reviewId`、`relativeDirectory`、完整 `manifest`（含 SHA-256）、`meta`、`metadataPolicy: "cloud-original"` 申请 STS 凭据或确认已完成 |
| `/api/uploads/progress` | `POST` / Bearer | `15s` | 上传过程中按 `sourceId` 每 `5s` 节流异步上报进度、字节数、状态及错误信息 |
| `/api/uploads/:id/complete` | `POST` / Bearer | `60s` | 所有文件传至 OSS 且本地二次 Manifest 校验未变后调用，完成云端归档并获 `completedAt` |
| `/api/uploads/recover-record` | `POST` / Bearer | `15s` | 当本地缺失/被改导致 `PASS_REQUIRED` / `REVIEW_NOT_FOUND` 等错误时，依据 `manifest` 与 MCAP 时间从云端拉取原合格记录恢复 |

### 3.3 五层查重与一致性判定机制

1. **本地上传回执指纹查重（`readUploadReceipt`）**：
   - 读取 `.qc_upload.json`，必须同时满足 `status == "complete"`、`uploadId` 与 `prefix` 非空，且当前磁盘的 `recordingIdentity`（`{finalFile, size, mtimeMs, recordSha256}` 四元组——含 `FIN.mcap` 路径、大小、修改时间及 `qc_record.json` 的 SHA-256）与回执中记录完全一致，才认为“已上传”；若文件或质检记录被修改，回执自动失效。
2. **目录清单上报签名去重（`syncInventory` / `SyncPackages`）**：
   - 以 `diskId = sha256(root)` 标识当前磁盘目录，计算 `(ownerId, diskId, packages)` 的 `inventorySignature = sha256(...)`，若目录内数据包名称、质检状态与采集时间未发生变化，后台轮询不再重复调用 `/api/packages`。
3. **云端批量状态对账（`/api/uploads/status`）**：
   - 每次按 `100` 条向云端提交 `{sourceId, identity}`；云端返回 `uploads` 列表中命中的条目，说明该版本录制数据已在云端归档，本地直接补写 `.qc_upload.json` 并标记 `uploaded = true`（若为自动验收模式且本地仍为 `pending` 同步补 `.qc_pass`），跳过重复上传。
4. **跨账号防重复计工时校验**：
   - 当本地存在 `qc_record.json`（`pass`）但云端对账未返回当前账号可用 review 时，严格校验 `qc_record.json` 中的 `inspector.id`（或 `inspector.username`）；若非当前登录账号，拒绝以当前账号代为重提 review，明确报错要求使用原质检账号登录。
5. **授权期完整性校验与自动修复（`createManifest` + `/authorize`）**：
   - 为 `<uuid>/` 内全部有效文件计算 SHA-256（过滤 `.` 开头、`meta.before-qc.json`、`thumbs.db`/`desktop.ini`/`__macosx`/`node_modules`/`logs`/`cache`/`tmp` 等，若存在 `.qc_fail`、符号链接或未知文件类型直接中断）；
   - 若 `/api/uploads/authorize` 返回 `status == "complete"`，立即补写本地回执并直接结束；
   - 若返回 `409 RESUME_METADATA_MISMATCH` 且附带 `original-pass-metadata`，校验 `episode-uuid` 一致后，在 `.qc-cloud-recovery/` 备份现网 `meta.json` 并按云端原合格记录覆盖修复，确保非 `meta.json` 文件清单完全一致后重试授权；
   - 全部文件上传完毕后，重新扫描目录计算 `afterManifest`，与上传前 `diskManifest` 逐项比对，完全一致才调用 `POST /api/uploads/:id/complete`。

```mermaid
sequenceDiagram
    autonumber
    participant UI as "前端数据上传页签"
    participant Go as "Go 上传引擎 (internal/uploader)"
    participant Disk as "采集目录 (<uuid>/)"
    participant Cloud as "MCAP Inspector 云端"
    participant OSS as "阿里云 OSS"

    UI->>Go: "POST /api/upload/auth/login"
    Go->>Cloud: "POST /api/login -> GET /api/policy -> GET /api/bootstrap"
    Cloud-->>Go: "token + 租约(10~60s) + tasks/items/policy"

    UI->>Go: "POST /api/upload/root (选目录)"
    Go->>Disk: "扫描两级目录 + 检查唯一 FIN.mcap + .qc_upload.json 指纹"
    Go-->>UI: "立即返回列表 (不自动入队上传)"
    Go->>Cloud: "后台只读对账: POST /api/packages + /api/uploads/status(Enqueue=false)"
    Cloud-->>Go: "已上传确认 uploads[] 与 reviews[]"
    Go->>Disk: "已上传条目补写 .qc_upload.json"

    alt "用户打开【查看 OSS 配置】且尚无 STS 凭据"
        UI->>Go: "POST /api/upload/oss/credentials"
        Go->>Disk: "校验 Manifest + SHA-256"
        Go->>Cloud: "POST /api/uploads/authorize (不上传文件)"
        Cloud-->>Go: "Bucket / Prefix / STS AK / SK / SecurityToken"
        Go->>Go: "持久化至 last-oss-auth.json 并返回展示"
    end

    UI->>Go: "用户点击【开始上传】(/reconcile Enqueue=true 或 /enqueue)"
    Go->>Cloud: "POST /api/uploads/authorize (metadataPolicy=cloud-original)"
    alt "RESUME_METADATA_MISMATCH"
        Cloud-->>Go: "409 + original-pass-metadata"
        Go->>Disk: "备份至 .qc-cloud-recovery/ 并修复 meta.json 后重授权"
    else "PASS_REQUIRED / REVIEW_NOT_FOUND"
        Go->>Cloud: "POST /api/uploads/recover-record"
        Go->>Disk: "备份并恢复 meta.json + qc_record.json + .qc_pass"
    end
    Cloud-->>Go: "200 authorized (STS AK/SK/SecurityToken)"

    Go->>OSS: "HeadObject 秒跳检验 / PutObject 直传 / Multipart 自适应分片断点续传"
    OSS-->>Go: "ETag & SHA-256 元数据上传成功"
    Go->>Disk: "二次校验 Manifest 与上传前完全一致"
    Go->>Cloud: "POST /api/uploads/{uploadId}/complete"
    Cloud-->>Go: "200 completedAt"
    Go->>Disk: "原子写入 .qc_upload.json 并同步更新 SQLite"
```

---

## 4. 上传执行逻辑对比（exe vs `mcap-time` Go 高效引擎）

`mcap-time` 保留了 `MCAP-Inspector` 的全部云端业务规则与数据安全性校验，同时针对交互控制、凭据可见性与传输性能进行了工程化升级：

| 对比维度 | MCAP-Inspector 1.2.16（exe） | mcap-time（Go `internal/uploader`） |
| --- | --- | --- |
| **触发方式** | 打开根目录或对账完成后**自动入队并立即开始上传** | 选择目录后**仅只读对账状态，不自动开传**；由用户点击「开始上传全部合格数据」或单行「上传」触发 |
| **OSS 配置与凭据** | 临时写入 `ossutilconfig` 文件，界面无法直接查看凭据 | 已登录状态下可随时查看完整 OSS 配置；弹框置顶展示并持久化最近 STS `AccessKeyId`、`AccessKeySecret`、`SecurityToken`，支持未开传前**按需申请凭据**及**一键复制单项或 `ossutil` 配置片段** |
| **传输底层实现** | 每次每文件启动外部子进程 `ossutil cp`，临时目录销毁 | 纯 Go `github.com/aliyun/alibabacloud-oss-go-sdk-v2`，零子进程开销，共享全局 `HTTP/1.1 Keep-Alive` 连接池（`MaxIdleConns=256`, `MaxIdleConnsPerHost=128`） |
| **分片与并发计算** | 固定 `--bigfile-threshold 16Mi --part-size 8Mi --parallel 12` | 参考 `umi_upload`：`< 16 MiB` 单请求直传（带 `x-oss-meta-sha256`）；`>= 16 MiB` 按文件大小动态对齐计算分片 `4~64 MiB`（1 MiB 对齐），按分片数阶梯分配 `1~12` 路并发 |
| **秒跳与断点续传** | 依赖 `ossutil` 自身 checkpoint 文件 | 基于 `{Prefix}/{Object}` + `PartSize` 生成稳定 `.ucp` 断点文件；传输前 `HeadObject` 校验服务端大小与 `x-oss-meta-sha256` 一致直接秒跳；大文件自动触发分片断点续传 |
| **并发控制与容错** | 包并发（1~6），每文件无进度看门狗 180s | 包并发（1~6）+ `DynamicLimiter` 文件槽流控（4~12 路）+ 无字节进展看门狗（180s）+ STS 凭据过期自动重授权重试 + 断网自动等待恢复（默认 30 分钟可配） |

```mermaid
flowchart TD
    Sched["Manager.wake 按包并发上限 1~6 调度合格数据包"] --> MetaCheck["加载与校验元数据 (缺失或不一致时 recoverCloudRecord)"]
    MetaCheck --> Manifest["构建全量文件 Manifest 与 SHA-256 (禁止符号链接与 .qc_fail)"]
    Manifest --> Auth["POST /api/uploads/authorize"]
    Auth --> IsDone{"status == complete?"}
    IsDone -->|"是"| Receipt["补写 .qc_upload.json + 更新 SQLite"]
    IsDone -->|"否"| CacheCred["保存完整 STS 凭据至内存与 last-oss-auth.json"]
    CacheCred --> FileSlots["DynamicLimiter 申请包内文件槽位并并发遍历文件"]

    FileSlots --> PreCheck["路径逃逸校验 + HeadObject 比对 Size 与 x-oss-meta-sha256"]
    PreCheck -->|"云端已一致"| SkipFile["秒跳完成并计入进度"]
    PreCheck -->|"需要上传"| SizeBranch{"文件大小 <= 16 MiB?"}
    SizeBranch -->|"是"| DirectPut["PutObject 单请求直传 (附带 sha256 元数据)"]
    SizeBranch -->|"否"| PartPlan["CalcAdaptivePartSize (4~64 MiB) + CalcAdaptiveParallel (1~12 路)"]
    PartPlan --> Multipart["Multipart Uploader + .ucp 分片断点续传 + 无进展看门狗"]

    DirectPut --> HandleErr{"传输结果"}
    Multipart --> HandleErr
    HandleErr -->|"ErrCredentialsExpired"| ReAuth["重新 AuthorizeUpload 刷新 STS 凭据并重试当前文件"]
    ReAuth --> PreCheck
    HandleErr -->|"网络中断且在等待预算内"| NetWait["指数探测等待网络恢复后从断点续传"]
    NetWait --> PreCheck
    HandleErr -->|"成功"| SkipFile

    SkipFile --> AllDone{"全部文件结束?"}
    AllDone -->|"是"| ReVerify["二次重算目录 Manifest 校验上传期间未变动"]
    ReVerify --> Complete["POST /api/uploads/{uploadId}/complete"]
    Complete --> Receipt
```
