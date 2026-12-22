# 独立数据上传引擎与云端 / OSS 协议

本文档描述 `mcap-time` 独立「数据上传」模块的完整业务逻辑、MCAP Inspector `1.2.19` 云端交互协议、多目录挂载调度、本地防损恢复机制与纯 Go OSS 高效传输架构（后端对应 `internal/uploader/` 与 [upload_api.go](../internal/server/upload_api.go)，前端对应 [upload.js](../web/js/upload.js) 与独立日志模块 [upload-log.js](../web/js/upload-log.js)）。

---

## 1. 模块边界与与桌面端定位差异

- **交互控制策略（手动触发优先）**：用户登录并选择上传根目录（如 `E:\rosbagdata` 或 `E:\rosbagdata\data_original`）后，`OpenRoot` 仅完成两级结构扫描、`FIN.mcap` 校验与本地 `.qc_upload.json` 校验，并在后台执行只读对账（`SyncPackages` + `Reconcile(Enqueue=false)`），**绝不会自动加入队列开传**；需由用户点击「开始上传全部合格数据」或单行「上传」手动发起传输。
- **凭据透明可见与按需申请**：已登录状态随时可打开「查看 OSS 配置」弹框，展示生效 Bucket、Region、Endpoint（公网/内网切换）、自适应分片与并发规则；支持在未开传前点击**按需获取 OSS 临时凭据**（内部执行轻量预校验并调用一次 `/api/uploads/authorize`，不开始传输任何文件），并在弹框内**明文展示并一键复制** `AccessKeyId`、`AccessKeySecret`、`SecurityToken` 及完整 `ossutil` 配置片段。
- **版本号与热更新**：默认上报 `ClientVersion = "1.2.19"`，并在设置弹框提供可配置的 `clientVersion` 输入框（保存至 SQLite `upload_settings` 表并实时调用 `m.cloud.SetAppVersion` 生效）。
- **多目录并发挂载与去重（对齐 1.2.18）**：支持通过 `POST /api/upload/roots/add` / `POST /api/upload/roots/remove` 同时挂载多个采集根目录并持久化至 SQLite `upload_directories` 表；自动拒绝 `fail_data` 及相互包含的重叠目录，按挂载顺序对跨盘相同的 `task/uuid` 去重（先挂载目录优先），单个离线盘异常不影响其他盘，候选上传队列在多盘之间轮询交错排布以均衡 I/O。同名多盘目录会自动附带盘符/上级目录区分展示名称。
- **启动秒开异步恢复、分盘顺序扫描与安全退出**：启动时仅先登记挂载目录占位（不阻塞 HTTP 服务与浏览器启动），随后在后台按挂载磁盘分组（Windows 盘符/UNC 卷、Linux `Stat_t.Dev`）执行**同盘内单线程顺序扫描、不同物理盘独立并行**，单个目录扫完立即增量刷新快照与分盘进度；扫描进行中拦截 15s 后台清单同步避免误报空盘，空闲期按 `(userID, library.Version())` 与 `2 分钟` 兜底节流；安全退出时先调用 `uploadMgr.Cancel()` 断开 SSE 长连接与在途扫描，再在 5s 超时内关闭 HTTP 服务。
- **已剔除的旧机制**：Go 引擎已彻底移除 `BandwidthController` / `AutoTune` / `TargetMbps` 动态带宽调优与手动分片并发配置，分片尺寸与并发路数全部按文件字节大小自适应计算；另外不包含 Foxglove 回放质检器、人工点检打标（`pass`/`fail`/`undo`/`reinspect`）与 Electron OTA 更新。

---

## 2. 数据校验、自动验收与防损持久化

### 2.1 目录校验与 MCAP 三级时间提取

1. **严格两级目录**：仅识别 `<root>/<task>/<uuid>/`（禁止直接选择 `fail_data` 作为上传根目录；选中含 `data_original` 的父目录时自动切入 `data_original`），自动忽略 `.` 开头隐藏目录、`yujian`（不区分大小写）目录与符号链接；同 `<task>/<uuid>` 同时出现在 `<root>` 与同级 `fail_data` 时直接拦截告警。
2. **唯一 `FIN.mcap` 与目录 UUID 一致性**：每个 `<uuid>/` 下必须且仅存在 1 个 `*FIN.mcap` 文件（`0` 个或多个直接阻塞上传）；本地 `meta.json`（`episode-uuid`）、`qc_record.json`（`episode_uuid`）及云端恢复记录均需与当前 `<uuid>` 文件夹名一致。
3. **三级采集时间提取（[mcap_timing.go](../internal/uploader/mcap_timing.go)）**：
   - 验证最小文件体积 37 字节、头尾 8 字节魔数及 Footer `op=2`。
   - 优先读取 Summary `Statistics (op=11)`（`source = "statistics"`），其次汇总 `ChunkIndex (op=8)`（`source = "chunk-index"`），最后回退顺序扫描数据区 `Message (0x05)` / `Chunk (0x06)`（`source = "data-records"`）；要求 `endTimeNs >= startTimeNs`，自动验收模式校验 `0 < durationSeconds <= 604800`（7 天）。

### 2.2 云端自动验收模式（`automaticAcceptance = true`）与必填限制

当云端 `/api/policy` 返回 `automaticAcceptance = true` 时，面对本地仍为 `pending` 的采集包，必须依次通过以下**强制校验（任一项不满足即阻断单条验收与入队）**：

1. **任务号（`task-id`）必填且必须唯一匹配云端任务**：
   - 优先从任务目录名提取任务号（支持 `PRT-xxx` / `PRT_xxx` / `PRTxxx`、`PTR` / `RPT` 容错、开头 1~3 位数字；无数字时按任务名称包含匹配），并与 `/api/bootstrap` 返回的本供应商 `tasks` 列表精确比对。
   - **回退限制**：仅当任务目录名**未以 `PRT-` 开头**时，才允许回退读取已有 `meta.json` 中的 `task-id`；若目录名以 `PRT-` 开头但任务号写错（云端无匹配或匹配出多个），**不会回退**，直接报错 `任务目录无法唯一匹配本供应商的云端任务`。
2. **目录 UUID 与原 `meta.json` 一致**：
   - 若目录内已有 `meta.json` 且 `episode-uuid` 非空，必须与当前 `<uuid>` 文件夹名完全一致，否则报错 `目录 UUID 与原 meta.json 不一致，请核对数据目录`。
3. **场景编号（`environment-id`）与采集员（`operator-id`）必填**：
   - 优先读取已有 `meta.json` 中的 `environment-id` / `operator-id`（采集员次优读取 `collector.username`），缺失时从任务目录名提取（场景编号支持 `site_xxx` / `siet_xxx` / `场景xxx` 或三段式数字，拼装为 `site_<数字>`；采集员支持 `op` / `operator` / `collector` / `采集员` 后接数字或三段式数字）。
   - **任一项为空直接拦截**，报错 `缺少场景编号或采集员，请在 meta.json 或任务目录名中补齐`。
   - **场景编号校验边界**：客户端本地对 `environment-id` **仅做非空校验，无云端白名单校验**（`/api/bootstrap` 下发的 `tasks` 仅包含 `sceneName` 场景名称，不含场景编号白名单）；该字段会随 `meta` 原样提交至 `/api/reviews` 与 `/api/uploads/authorize`，是否进一步校验以云端服务端规则为准。
4. **时长合法与文件静止校验**：
   - 校验 `FIN.mcap` 满足 `0 < durationSeconds <= 604800`，并在落盘前复核 `size` 与 `mtime` 确认文件写入已完全静止。
5. **先云端入账再落盘 & 单条隔离**：
   - 校验全部通过后，记录防损两阶段日志并调用 `POST /api/reviews`（`method = "automatic"`），**云端确认入账成功后再落盘写入新版 `meta.json`、`qc_record.json` 及 0 字节 `.qc_pass`**，防止本地已合格但云端无 review 的不一致。
   - **失败隔离与分级重试**：上述任一确定性校验失败（任务号不匹配、缺场景编号/采集员、目录 UUID 不一致、跨账号质检、`FIN.mcap` 时长无效等）时，不写本地质检文件（保持 `pending`）、不加入上传队列，将该条标记为 `error` 且 `manualRetryOnly = true`（**不自动定时重试**，需人工修正后点击「重试」或改名重扫），**不影响同批其他正常数据的验收与上传**；仅网络波动、文件仍在写入等临时故障走指数退避自动重试（`30s → 60s → 120s → 240s → 5min`）。

### 2.3 SQLite 全面持久化（仅留存 `checkpoints/` 在磁盘）

除采集目录自身合规文件（`.qc_upload.json`、修复场景下的 `.qc_pass`/`meta.json`/`qc_record.json`/`.qc-cloud-recovery/`）外，上传管理器的全部运行状态已全面迁入 SQLite：

- `upload_settings`：全局设置（云端 URL、`clientVersion` 默认 `1.2.19`、内网开关、数据包并发数 1~6、断网等待上限）。
- `upload_directories`：持久化已挂载的多目录上传根目录列表（按添加顺序，启动时自动恢复）。
- `upload_accounts`：轻量账号会话表（登录账号、供应商信息、编码设备凭据、`review_count`、统计 JSON）。
- `upload_tasks`：行级上传任务状态表（主键 `(user_id, source_id)`，对应 exe `cloud-state.json` 的 `local.uploads[id]`，仅状态跃迁时单行 `UPSERT`，高频进度仅写内存）。
- `upload_reviews`：行级质检同步状态表（主键 `(user_id, source_id)`，按 `sync_status`=`pending|synced|failed` 合并对应 exe 的 `pendingReviews`/`reviews`/`reviewSyncFailures`）。
- `upload_sts_credentials`：当前登录账号最近获取的 AK/SK/SecurityToken 与授权前缀。
- `upload_records`：每条任务授权与完成时的全量元数据文本（`meta_json`、`qc_record_json`、`manifest_json`、`receipt_json`）、字节数与耗时。
- `upload_metadata_backups`：替代旧版 `metadata-recovery/` 散落 JSON 文件，持久化 `pending_save` 两阶段防损事务日志、`before_qc` 原始快照与云端恢复审计。
- **磁盘唯一保留子目录**：`mcap-time-upload/checkpoints/<sha256(dir/uploadId)>/`，用于存储 OSS SDK 分片断点续传文件（`.ucp`）。

---

## 3. 云端 HTTP 接口契约与五层查重

所有云端请求统一附加 `X-Client-Version`、`X-Client-Platform`、`X-Client-Arch` 请求头；鉴权接口附加 `Authorization: Bearer <token>`，并受控于 `10~60s`（默认 `25s`）的在线策略租约（租约过期或版本不达标时自动锁定上传能力）。

| 接口 | 方法 | 作用与核心字段 |
| --- | --- | --- |
| `/api/policy` | `GET` | 每 3s 刷新版本策略（如 `requiredVersion=1.2.19`）、`leaseSeconds`、`automaticAcceptance`、`suppliers`、`locked` |
| `/api/register` / `/api/login` | `POST` | 注册/登录并返回 `token` 与 `user`，切换 `sessionEpoch` 并在 SQLite 恢复该账号历史缓存 |
| `/api/logout` | `POST` | 若存在未冲刷 `pendingReviews` 则拒绝退出；否则安全停用活跃会话并删除 `upload_sts_credentials` |
| `/api/bootstrap` | `GET` | 登录后及周期刷新 `tasks`、`items`、`metaDefaults` 与累计统计 |
| `/api/reviews` | `POST` | 上报质检记录（含 `method="automatic"`）；`400/409/422` 隔离至 `upload_reviews`（`sync_status='failed'`） |
| `/api/packages` | `POST` | 按 `500` 条分批上报磁盘采集目录状态与清单摘要 |
| `/api/uploads/status` | `POST` | 按 `100` 条分批发送 `{sourceId, identity}`，检索云端已完成归档与有效 `pass` review |
| `/api/uploads/authorize` | `POST` | 携带 `reviewId`、`relativeDirectory`、全量 SHA-256 `manifest`、`meta`、`metadataPolicy: "cloud-original"` 申请上传目标与凭据 |
| `/api/uploads/progress` | `POST` | 每 5s 节流异步上报传输百分比、已完成字节与异常说明 |
| `/api/uploads/:id/complete` | `POST` | 全部文件落桶且本地二次 Manifest 一致后调用，完成云端归档并触发本地 `.qc_upload.json` + 统计直入库 |
| `/api/uploads/recover-record` | `POST` | 当发生 `PASS_REQUIRED` / `REVIEW_NOT_FOUND` 或本地文件损坏/被改时，用 `manifest` + MCAP 时间拉取云端原质检快照恢复 |

### 五层查重与一致性校验

1. **本地 `.qc_upload.json` 四元组指纹查重**：同时要求 `status == "complete"`、`uploadId`/`prefix` 非空，且 `{finalFile, size, mtimeMs, recordSha256}` 与当前磁盘完全一致，否则自动失效。
2. **清单签名去重（`inventorySigs`）**：按 `diskID` 独立缓存 `sha256(ownerId + sha256(root) + packages)` 签名，多盘交替同步时互不覆写，目录未变更时不重复上报 `/api/packages`；切换地址或账号时清空签名缓存并取消在途旧 `Refresh`。
3. **云端 100 条批量对账（`/api/uploads/status`）**：命中云端 `uploads[]` 确认记录时直接本地补写 `.qc_upload.json` 并标记已完成（同步更新已有扫描库状态，不触发实际上传统计新增）。
4. **跨账号防重复计工时校验**：本地存在 `qc_record.json` 但云端对账未赋予当前账号可恢复 `review` 时，严格比对 `qc_record.json` 内 `inspector.id`/`username`，禁止由非原质检账号代提 review。
5. **授权期完整性校验与二次校验**：
   - 计算 `<uuid>/` 全部合法文件 SHA-256（仅保留满足校验规则的 `*FIN.mcap`，排除 `*.SYNC.mcap` 等其他 `.mcap` 文件以及 `.` 开头文件、`meta.before-qc.json`、系统缩略图/临时目录；若遇 `.qc_fail`、符号链接或未知非常规文件直接中止）。
   - `/authorize` 返回 `409 RESUME_METADATA_MISMATCH` 且附带 `original-pass-metadata` 时，校验 UUID 一致后备份本地 `meta.json` 至 `.qc-cloud-recovery/` + `upload_metadata_backups` 表，覆写修复后保持其余文件清单完全一致再重试授权。
   - **授权凭据兼容性**：同时支持带 `SecurityToken` 的临时 STS Token 与 `SecurityToken` 为空的云端直发子账号 AK/SK。
   - **二次 Manifest 校验**：全部文件上传完毕后重算 `afterManifest`，确认与上传前 `diskManifest` 一字不差，才调用 `/api/uploads/:id/complete`。

---

## 4. 纯 Go 高效 OSS 传输层设计

参考 `umi_upload_go` 的高吞吐架构，基于纯 Go `github.com/aliyun/alibabacloud-oss-go-sdk-v2` 实现（见 [oss_transfer.go](../internal/uploader/oss_transfer.go)、[bandwidth.go](../internal/uploader/bandwidth.go)）：

- **共享连接池与 socket 级防卡死**：全局复用 `HTTP/1.1 Keep-Alive` `http.Transport`（`MaxIdleConns = 256`、`MaxIdleConnsPerHost = 128`、`IdleConnTimeout = 60s`、`TLSHandshakeTimeout = 10s`、`ExpectContinueTimeout = 1s`、`ResponseHeaderTimeout = 45s`），在 `DialContext` 包装 `deadlineConn` 施加 `35s` 读 / `30s` 写空闲超时防止半开死连接久挂；并在 `progressRoundTripper` 拦截 `UploadPart` 请求体实现实时流式字节统计、单片失败进度回滚与重传诊断日志。
- **8 MiB 标准分片与总流数预算控制**：
  - 文件大小 `<= 16 MiB`：单次 `PutObject` 直传（Header 携带 `x-oss-meta-sha256` 校验元数据）。
  - 文件大小 `> 16 MiB`：`CalcAdaptivePartSize` 采用 `8 MiB` 标准分片以加快尾片收敛与单片快速重试（仅超大文件逼近 OSS `10000` 分片硬限制时按 `8 MiB` 步长自动抬升）。
  - `CalcPerFileParallelLimit` 按当前数据包并发数与 `32` 路总流预算自动计算单文件并发上限（单包最高 `12` 路，4 包时每包 `8` 路，6 包时每包 `5` 路），避免连接过度膨胀。
- **流水线收尾解耦、可让路预哈希与多盘均衡调度**：
  - 同物理盘通过 `diskHashGates` 串行执行 SHA-256 计算；后台持续预哈希（`runPrehashLoop`）在读块循环（每 `4 MiB`）内支持实时检测 `activeHashWaiters` 立即中断释放盘锁，并在活跃传输期间轻度 I/O 礼让防抢占 SSD 读队列；`wake()` 与预哈希统一按各物理盘当前负载最少优先轮询调度（同盘保留 FIFO 入队顺序），日志标注 `预哈希命中`。
  - OSS 文件传输全部完成后，条目原子移交独立收尾队列（`finalizing`）异步执行二次 `CreateManifest`、`/api/uploads/{id}/complete`、`.qc_upload.json` 刷盘及 SQLite 统计入库，同时立即释放传输槽开传下一包，消除包切换空窗期。
- **首次跳过 HEAD、完整校验秒跳与断点续传**：
  - 首次非续传上传（`!authResp.Resumed && !hasCheckpoint`）直接跳过 `HeadObject` 减少云端往返；续传或存在 `.ucp` 断点时先执行 `HeadObject`，仅当远端 `ContentLength == file.Size` **且** `Metadata["x-oss-meta-sha256"] == entry.SHA256` 时才秒跳。
  - 分片上传依托稳定键生成 `.ucp` 文件（附带目录分隔符并兼容扫描子目录与父目录），中断后恢复可秒级续传已完成分片。
- **三重容错、云端心跳加固、内网自动回退与实时看板**：
  - **云端心跳加固**：严格保留 `25s` 租约到期锁定规则不变，将 `/api/policy` 单次超时收敛至 `6s` 并在瞬时传输失败时立即重试一次，同时限制并发 `/api/uploads/progress` 上报最多 `4` 路避免争抢控制面连接。
  - **OSS 内网自动探测与回退（对齐 1.2.18）**：启用内网上传时，上传前通过单飞无签名 `HEAD` 请求（4s 超时、禁止重定向、校验 `2xx/403` 且存在 `X-Oss-Request-Id`）探测 `oss-cn-beijing-internal.aliyuncs.com` 可达性，成功结果缓存 `60s`；探测失败或传输期触发网络错误时，自动标记内网进入 `10m` 冷却期（并发失败优先于探测成功）并即时切换公网 `oss-cn-beijing.aliyuncs.com` 重试当前文件。
  - **STS 过期自愈与断网恢复探测**：捕获 `ErrCredentialsExpired` 后自动重新 `AuthorizeUpload` 获取新凭据并原地重试该文件；断网等待恢复（`NetWaitMinutes` 默认 `30` 分钟）采用无签名 `HEAD` 端点探测（首次退避 `1s`，上限 `30s`），兼容前缀受限临时 STS 凭据避免无桶级 `ListObjects` 权限返回 `403` 误判持续断网。
  - **流式无进展看门狗、实时指标与四通道 SSE 推送**：基于 `UploadPart` 流式字节回调实时刷新速率、进度条与 `60s`（`StallTimeout`）无进展看门狗；单实例 `Meter`（30s 窗口、`SpeedWindow(5.0)` 实时速率、`SpeedWindow(30.0)` 平滑 ETA）在单文件主传/内网回退/STS 重传间复用同一 `UploadFileRequest`。`GET /api/upload/events`（SSE）拆分为四路独立事件：`event: state` 仅在建连与低频结构变更（登录/退出/配置/目录增删/批量核对）时推送，且当 `Library.Version` / `TasksVersion` 未变时分别省略 `episodes`（`episodesOmitted: true`）与 `tasks`（`tasksOmitted: true`）；`event: patch`（250ms 合并脏 ID）由 `UploadLibrary.mutateEpisode` 与 `CloudClient.OnTaskChange` 统一收口触发，仅推送本轮变更的完整单条 `EpisodeRow` / `UploadTaskState` 与最新 `summary`；`event: progress`（500ms 高频，通过 `UploadLibrary.VisitEpisodes` 零切片拷贝汇总）仅推送 `summary`、`scanProgress` 与当前活跃任务（`activeTasks`），单帧约 1–2 KB；独立 `logBuffer` 通过 `event: log` 增量推送日志。前端由 [upload-log.js](../web/js/upload-log.js) 独立管理 5 行可视日志区（`300` 行上限、`DocumentFragment` 增量 rAF 渲染、`contain: strict`），[upload.js](../web/js/upload.js) 在 `event: progress` 下对活跃行做 O(1) 原位 `scaleX` patch（跳过全表遍历），在 `event: patch` 下通过 `liveEpisodeIndexMap` / `liveTaskIndexMap` O(1) 原地替换对象并复用行 DOM，在 `event: state` 下按 `structSig`/`liveSig` 复用行 DOM 并缓存 OSS 配置弹窗。

---

## 5. 全链路时序图与传输执行图

```mermaid
sequenceDiagram
    autonumber
    participant UI as "前端数据上传页签"
    participant Mgr as "Go 上传总控 (Manager)"
    participant DB as "SQLite (v3 upload_* + stats)"
    participant Disk as "采集目录 (<uuid>/)"
    participant Cloud as "MCAP Inspector 云端"
    participant OSS as "阿里云 OSS (cn-beijing)"

    UI->>Mgr: "POST /api/upload/auth/login"
    Mgr->>Cloud: "POST /api/login -> GET /api/policy (1.2.19) -> GET /api/bootstrap"
    Cloud-->>Mgr: "token + 租约(10~60s) + tasks/items/policy"
    Mgr->>DB: "持久化账号至 upload_accounts 并恢复 upload_tasks/upload_reviews"

    UI->>Mgr: "POST /api/upload/root (选定目录)"
    Mgr->>Disk: "扫描两级结构 + 唯一 FIN.mcap + .qc_upload.json 指纹"
    Mgr-->>UI: "立即返回待传列表 (绝不自动开始上传)"
    Mgr->>Cloud: "后台只读对账: POST /api/packages + /api/uploads/status"
    Cloud-->>Mgr: "已上传确认 uploads[] 与 reviews[]"
    Mgr->>Disk: "已确认条目补写 .qc_upload.json (只刷新已扫描状态)"

    alt "用户点击【查看 OSS 配置】按需申请凭据"
        UI->>Mgr: "POST /api/upload/oss/credentials"
        Mgr->>Disk: "校验 Manifest 与 SHA-256"
        Mgr->>Cloud: "POST /api/uploads/authorize (不上传文件)"
        Cloud-->>Mgr: "Bucket / Prefix / AK / SK (+可选 SecurityToken)"
        Mgr->>DB: "持久化至 upload_sts_credentials 并明文返回展示"
    end

    UI->>Mgr: "用户点击【开始上传】(/reconcile Enqueue=true 或 /enqueue)"
    opt "automaticAcceptance=true 且本地为 pending（自动验收必填校验）"
        Mgr->>Mgr: "校验任务目录名唯一匹配云端 tasks（PRT- 写错不回退 meta.json）"
        Mgr->>Mgr: "校验目录 UUID 一致 & environment-id（仅本地非空）/operator-id 非空 & FIN.mcap 有效静止"
        alt "任一必填校验失败"
            Mgr-->>UI: "单条标为 error（不自动重试，需修正后手动重试），不写本地标记、不影响其他条目"
        else "校验通过"
            Mgr->>Cloud: "POST /api/reviews (method=automatic, 携带完整 meta 含 environment-id)"
            Cloud-->>Mgr: "200 入账成功（若云端拒绝则标为 error 阻断）"
            Mgr->>Disk: "原子写入 meta.json + qc_record.json + .qc_pass"
        end
    end
    Mgr->>Cloud: "POST /api/uploads/authorize (metadataPolicy=cloud-original)"
    alt "RESUME_METADATA_MISMATCH"
        Cloud-->>Mgr: "409 + original-pass-metadata"
        Mgr->>DB: "写 upload_metadata_backups 审计并备份修复本地 meta.json 后重授权"
    else "PASS_REQUIRED / REVIEW_NOT_FOUND"
        Cloud-->>Mgr: "POST /api/uploads/recover-record"
        Mgr->>DB: "写恢复审计并恢复本地 meta.json + qc_record.json + .qc_pass"
    end
    Cloud-->>Mgr: "200 authorized (AK/SK/SecurityToken)"
    Mgr->>DB: "写 upload_records (status=uploading + 冻结 meta/qc_record/manifest JSON)"

    Mgr->>OSS: "HeadObject 秒跳检验 / PutObject 直传 / 自适应分片 .ucp 断点续传"
    OSS-->>Mgr: "上传完成 (x-oss-meta-sha256)"
    Mgr->>Disk: "二次校验 Manifest 与上传前一致"
    Mgr->>Cloud: "POST /api/uploads/{uploadId}/complete"
    Cloud-->>Mgr: "200 completedAt"
    Mgr->>Disk: "原子写入 .qc_upload.json"
    Mgr->>DB: "更新 upload_records (receipt_json) + 调用 UpsertUploadedEpisode 计入人员统计"
```
