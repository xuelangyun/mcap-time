# AGENTS.md

本文件为 `mcap-time` 仓库的工程规范与架构约定，供后续开发者与 AI 代理遵循。

## 1. 项目概述与技术栈

- **定位**：MCAP 采集数据视频时长统计与人员工时入库分析工具（本地单文件 Web 服务）。
- **语言与运行时**：Go `1.27.0`（见 [go.mod](go.mod)），全量支持 `CGO_ENABLED=0` 静态打包。
- **核心依赖**：
  - `github.com/foxglove/mcap/go/mcap`：MCAP 底层协议支持。
  - `modernc.org/sqlite`：纯 Go SQLite 驱动（驱动名 `"sqlite"`，严禁引入需要 CGO 的 `go-sqlite3`）。
  - `github.com/jackc/pgx/v5`：纯 Go PostgreSQL 驱动与 `pgxpool` 连接池，用于云端集中同步与实时监控查询（全量兼容 `CGO_ENABLED=0`）。
  - `github.com/xuri/excelize/v2`：纯 Go Excel `.xlsx` 导出与图表生成。
  - `github.com/aliyun/alibabacloud-oss-go-sdk-v2`：纯 Go 阿里云 OSS SDK，用于独立「数据上传」模块的直传与分片断点续传。
- **前端**：原生 HTML / CSS / JavaScript（位于 `web/`），通过 `//go:embed web/*` 嵌入可执行文件，无前端构建步骤。

## 2. 目录结构与模块职责

- `main.go`：CLI 参数解析（`-addr`、`-root`、`-workers`、`-db`、`-pg-dsn`）、SQLite 初始化、云端 PostgreSQL 同步器（`internal/cloudpg`）与上传引擎组装、HTTP 服务启停、优雅退出及系统浏览器拉起。
- `internal/mcap/`：基于 Footer / Summary / MessageIndex 的高速 MCAP 解析器，提取各视频 Topic 精确时长、帧数与全局起止时间。
- `internal/scanner/`：
  - `scanner.go`：多层级目录自动识别（`root` / `batch` / `item`）、顺序/并发扫描、MCAP 特征缓存复用及主视频 Topic 选择。
  - `discover.go`：目录联动展开，识别父目录下的 `data_original` 与 `fail_data`（自动忽略 `yujian` 等无关目录），支持选 `data_original` 时自动联动同级 `fail_data`。
- `internal/qcmeta/`：只读解析单条数据目录内的 `.qc_pass`、`.qc_fail`、`qc_record.json`、`meta.json`、`.qc_upload.json`、`meta.before-qc.json`、`metadata.yaml`，提取操作时间与任务目录结构。
- `internal/schedule/`：解析 `人员.txt`（支持默认时段、按日期排班与跨午夜时段），按优先规则匹配采集人员，提供 `StripDriveToRelativePath` 剥离盘符生成相对路径。
- `internal/statsdb/`：SQLite v3 持久化与统计查询导出（`store.go`、`upload_store.go`、`cloud_sync_store.go`、`ingest.go`、`query.go`、`export.go`），保持全量 15 张表 DDL 中文注释与无损平滑补列迁移（`ensureCloudSyncColumns`），支持全生命周期实时状态/失败原因/增量同步水位（`sync_seq` + `schema_meta`）、上传域 8 张表 CRUD（含行级 `upload_tasks` / `upload_reviews`）、上传直入库与手动质检实时同步、MCAP 缓存查询、看板聚合与多 Sheet Excel（`.xlsx`）报表导出（本地 36 列 + 云端扩展 41 列）。
- `internal/cloudpg/`：纯 Go PostgreSQL 云端集中同步与实时统计引擎（`config.go`、`schema.go`、`identity.go`、`machine_id_windows.go`、`machine_id_other.go`、`syncer.go`、`query.go`、`export.go`），内置 `10.20.100.10:5432/prt_galbot_task` 默认连接（支持 `-pg-dsn` / `MCAP_PG_DSN` 覆写），启动幂等执行 6 张 `mcap_*` 表及全字段中文注释 DDL，基于操作系统机器指纹稳定生成 `client_id` 并自动采集主机名与局域网 IP，后台独立协程指数退避离线无感同步存量与增量变更（多客户端防退化 `UPSERT`），每 3 秒批量刷新在途上传速度与节点心跳（超过 30 秒无心跳查询自动映射 `offline` 并归零速率）。
- `internal/fsbrowse/`：跨平台目录浏览、打开文件夹及带严格边界校验的目录删除。
- `internal/uploader/`：独立「数据上传」业务引擎与高效纯 Go OSS 传输器，业务逻辑对齐 MCAP Inspector `1.2.19`（可配置客户端版本号、云端账号登录/注册/租约、多目录并发挂载与防重叠/跨盘去重、按盘串行 SHA-256 哈希门控与活跃任务优先后台预哈希、两级目录与清单 SHA-256 校验、`/api/uploads/status` 对账、`/api/uploads/authorize` 授权与 `RESUME_METADATA_MISMATCH` / `PASS_REQUIRED` / `REVIEW_NOT_FOUND` 自动恢复、`.qc_upload.json` 原子回执、自动验收与错误分级重试、定时 `/api/packages` 按盘清单同步与进度上报、阶段耗时日志与独立 `logBuffer` / SSE `event: log` 通道、OSS 内网端点 60s 自动探测与 10m 失败回退公网；配置、多目录列表、账号、行级任务/质检同步状态、STS/AK 凭据、全量上传 JSON 记录与元数据防损备份全部写入 SQLite，磁盘仅留 `checkpoints/`；添加目录后仅核对状态、由用户手动触发上传，已登录状态可查看完整 OSS 配置与授权凭据，支持未开传前按需获取并复制；实际上传完成经 `/complete` 后直接计入人员时长统计），传输层采用共享 Keep-Alive 连接池、自适应分片（4~64 MiB）与分片并发阶梯分配（1~12 路）、`.ucp` 断点续传、首次非续传跳过 `HeadObject` 与续传完整校验秒跳、`DynamicLimiter` 并发控制、断网等待恢复及无进展看门狗。
- `internal/netdisk/`：独立「网盘上传」引擎（参考 `mcap-time-upload` / SiMiYun `file-sync` v8.3.0）：封装本机 `file-sync` 守护进程托管（默认低本地盘写入 + 纯上传低 I/O 模式）、内置 `127.0.0.1:0` 路由热切换代理（公网 DNS 绕过系统 hosts vs 内网 Hosts）、零依赖 RFC 6455 WebSocket 实时订阅与纯内存监控 Hub、SiMiYun v8.3.0 直连云端多空间目录浏览与 `EnsureSubdir` 精确绑定 `FileId`、多账号 AES-256-GCM 加密存储及安全退出断点续传。
- `internal/qcmedia/`：独立的同时质检媒体协调器（`coordinator.go`、`memory_windows.go`、`memory_other.go`、`buffered_reader.go`），按物理总内存动态计算 MP4 缓存上限（1/16，钳制 `[384 MiB, 1.5 GiB]`，支持 `MCAP_QC_CACHE_MB` 覆写，最多 16 条）、Singleflight 单飞去重、前台优先让路、SSD 2 路后台预热与 Windows `EvictPath` 句柄安全释放。
- `internal/server/`：HTTP 路由与接口处理（`server.go`、`stats_api.go`、`cloud_stats_api.go`、`upload_api.go`、`update_api.go`、`video.go`、`qc_prefetch.go`、`mp4mux.go`），支持扫描入库、本地与云端集中统计筛选/导出、排班管理、独立数据上传、批量质检预热及视频流/MP4 播放。
- `web/`：`index.html`、`style.css` 与原生 ES Modules；`app.js` 负责应用启动、扫描请求和控制器编排；`js/app/context.js` 集中共享状态、配置及 DOM 引用，`js/app/directory-browser.js` 管理目录浏览、请求取消与目录列表事件委托；`js/scan.js` 负责扫描结果计算、分组汇总、明细筛选和渲染，明细表分批构建并采用行级事件委托；`js/video.js` 负责视频探测、播放、H.265 回退及资源释放；`js/stats.js` 按需加载人员统计页（含「本地统计 / 云端汇总」子 Tab、云端同步状态与 5 秒静默保滚动位置刷新、实时传输概览条、客户端筛选与失败原因/来源节点展示）；`js/upload.js` 按需加载独立「数据上传」页签与 SSE 实时看板（支持行内进度原位 `scaleX` patch 与 OSS 弹窗 diff 缓存）；`js/upload-log.js` 独立管理实时日志面板（监听 SSE `event: log`、300 行上限增量 rAF 渲染与 `contain: strict`）；`js/upload-qc.js` 与 `js/qc/`（`queue.js`、`slot-player.js`、`prefetch.js`）实现独立 2/3/4 路同时手动质检工作台（按目录名时间从早到晚排序、任务筛选、倍速与单路放大、循环一轮提示、Enter 防连按保护及下一批 SSD 预热）；`js/core/format.js`、`js/core/dom.js` 提供共享格式化与安全 DOM 构建函数。页面资源由 Go embed 内嵌，无需前端构建步骤。
- `docs/`：按模块拆分为独立技术文档——[scan.md](docs/scan.md)（目录扫描与视频播放）、[stats.md](docs/stats.md)（质检排班与统计导出）、[upload.md](docs/upload.md)（独立上传引擎与云端/OSS 协议）、[database.md](docs/database.md)（SQLite Schema v3 架构与 exe 对照迁移）、[postgres.md](docs/postgres.md)（PostgreSQL 云端集中库 6 张 `mcap_*` 表架构、防退化合并与心跳超时规则）、[cloud-pg-implementation-plan.md](docs/cloud-pg-implementation-plan.md)（云端 PG 改造实施蓝图）及 [data-fixtures.md](docs/data-fixtures.md)（脱敏样本格式规范与离线构造基准）。

## 3. 核心业务规则与防回归红线

1. **目录联动与过滤**
   - 选中父目录（如 `E:\rosbagdata`）时，仅展开存在的 `data_original` 与 `fail_data`，自动忽略 `yujian` 等无关子目录；无论 `yujian` 位于根目录、`data_original`、`fail_data` 或任意子目录下（亦含直接传入 `yujian` 路径），目录展开与扫描均自动跳过且不处理。
   - 选中 `data_original` 或其下单个任务目录时，默认联动扫描对应的 `fail_data`（可通过界面开关或 `autoIncludeFail=false` 关闭）。

2. **质检状态与元数据解析（对齐 MCAP Inspector）**
   - 质检状态判定优先级：位于 `fail_data` 下或存在 `.qc_fail` -> `fail`；否则存在 `.qc_pass` -> `pass`；否则采用 `qc_record.json` 合法 `status`；否则 `pending`。
   - 必须完整入库 `qc_record.json`（含 `inspector` 质检员、`collector`、起止时间等）、`meta.json` 与 `.qc_upload.json`（`status=="complete"` 且 `uploadId`/`prefix` 非空判定为 `uploaded=1`）。
   - 统计与入库过程**严格保持只读**，禁止修改采集目录内任何文件。

3. **采集人员归属优先级**
   - 第一优先：优先读取扫描路径所在磁盘根目录的 `人员.txt`（如 `E:\人员.txt`），再顺次检查扫描目录及逐级父目录；若未找到磁盘文件则使用 SQLite 中的 `schedule_rules`（指定日期规则优先于默认规则），匹配该条数据的操作时间（优先取文件夹名前缀 `YYYYMMDD_HHMMSS[_mmm]`，无则回退 MCAP/qc_record）。
   - 第二优先：未命中任何排班时段时，回退提取任务目录名后缀（如 `PRT-544_site_001_op02` -> `op02`）。
   - 第三优先：仍无有效编号时记为 `未分配`。
   - **排班未覆盖提示**：当已配置排班规则但数据操作时间未落入任何排班时间段（或无法解析操作时间）时，记录 `schedule_warning` 并在扫描页、统计页、明细表及导出 Excel 中提示。
   - `qc_record.json` 中的 `inspector`（质检员账号）单独记录，不替代采集人员。

4. **时长统计唯一口径与 Excel 导出约定**
   - 数据库同时保存主视频 Topic 时长、所有视频 Topic 明细、MCAP 全局采集时长与 `qc_record.json` 时长；
   - **人员统计看板、汇总接口与 Excel 报表严格仅按 `primary_duration_ns`（主视频 Topic 精确时长）汇总，不提供口径切换**。
   - **Excel 导出规范**（[internal/statsdb/export.go](internal/statsdb/export.go)）：仅导出 `.xlsx`（不导出 CSV），包含「人员汇总」「每日人员统计」「每日时长柱状图」「数据明细」4 个 Sheet；所有日期/时间/时长列必须使用 Excel 原生日期时间与 `[h]:mm:ss` 时长格式；「数据明细」**严禁**包含「相对路径」「来源桶」「时间来源」三列，且「每日时长柱状图」必须保留按采集人员每日合格/不合格时长的柱状图。

5. **数据唯一性与多盘持续累加**
   - 数据文件夹名（`episode_id`）具有全局唯一性，直接作为 `episodes` 表主键执行 Upsert。
   - **不记录磁盘卷标识与变动盘符**：仅保存剥离盘符后的正斜杠相对路径 `relative_path`（及批次表 `scan_relative_path`）；同一块硬盘统计完格式化清空后，写入下一批数据直接继续扫描入库即可实现持续累加。
   - 同条数据重扫时，若唯一 `*.FIN.mcap` 文件名、字节数、修改时间未变，直接复用数据库缓存的 MCAP 解析结果加速，但每次均会刷新质检标记、元数据与上传回执。

6. **SQLite Schema 中文注释要求**
   - [internal/statsdb/store.go](internal/statsdb/store.go) 中的 `schemaDDL` 必须为每张表及每一个字段保留 `-- 中文注释`，以便在数据库客户端或 `.schema` 中直接查看字段含义。

## 4. 编码规范与验证命令

- **注释规范**：所有新增函数、方法、结构体字段与复杂逻辑必须有简明简体中文注释；不要逐行加无意义注释。
- **参数规范**：禁止在 Go 函数签名中使用 `map` 作为入参，参数必须定义为具名结构体或基础类型。
- **格式与变更范围**：仅格式化修改的代码块，不自动格式化无关文件。
- **前端开发规范（参考 [Chrome Modern Web Guidance](https://developer.chrome.com/docs/modern-web-guidance)）**：
  - 优先采用原生 Web 平台能力（`<dialog>` + `@starting-style`/`allow-discrete` 过渡动画、`<details>`/`::details-content`、`Container Queries`、`Popover API`、`scrollbar-gutter: stable`、`color-mix()`、原生 ES Modules），不引入前端框架或构建工具链；
  - 遵循 Baseline 渐进增强与 `@supports` 回退，所有过渡/动画必须包裹在 `@media (prefers-reduced-motion: no-preference)` 中；
  - 聚焦 Core Web Vitals（LCP / CLS / INP）：长表格行使用 `content-visibility: auto` + `contain-intrinsic-size`，卡片容器使用 `contain: layout style`，高频 SSE/输入更新通过 `requestAnimationFrame` 合并并复用表格骨架与滚动位置，避免 layout thrashing 与折叠区域的无效 DOM 写入；大数据列表采用事件委托与 `scheduler.yield()` 分批构建。
- **常用验证命令**：
  ```powershell
  Get-ChildItem -Path web -Recurse -Filter *.js | ForEach-Object { Get-Content -Raw -Encoding UTF8 $_.FullName | node --check --input-type=module; if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE } }
  go test -count=1 ./...
  $env:CGO_ENABLED="0"; go build -trimpath -buildvcs=false -ldflags="-s -w -buildid=" -o mcap-time.exe .
  $env:CGO_ENABLED="0"; $env:GOOS="linux"; $env:GOARCH="amd64"; go build -trimpath -buildvcs=false -ldflags="-s -w -buildid=" -o mcap-time .
  ```

## 5. 持续改进记录

- **2026-12-31**：完善网盘上传登录路由、文件清单对齐与守护进程稳定性（[route_proxy.go](internal/netdisk/route_proxy.go)、[cloud_client.go](internal/netdisk/cloud_client.go)、[manager.go](internal/netdisk/manager.go)、[manifest_filter.go](internal/netdisk/manifest_filter.go)、[assigned.go](internal/netdisk/assigned.go)、[daemon_manager.go](internal/netdisk/daemon_manager.go)、[daemon_client.go](internal/netdisk/daemon_client.go)、[netdisk_test.go](internal/netdisk/netdisk_test.go)、[main.go](main.go)）：网盘全部登录入口（`InitAuth`/`ActivateAccount`/`AutoLoginAndResume`/`ensureDaemonReadyForHandoff`）及 `CloudClient` 密码登录与「测试连接」默认优先走内网 Hosts，2.5s 不可达自动回退公网（`UploadRouteProxy` 带 30s 不可达负缓存且不影响 `oss.simiyun.cn` 数据面 1G/2G 分流），并补齐切号自动拉起守护进程与登录后路由/限速同步；新增 `manifest_filter.go` 严格对齐 `internal/uploader/manifest.go`（顶层白名单 + 递归文件级排除与 `FilterByNames` 双保险，排除非 `*FIN.mcap`、隐藏/临时文件、`yujian`、散落文件及 `.qc_fail`）；同步落地单条 OSS 完成后 2s 防抖增量接力、默认并发改 2 以及守护进程单飞防重入与端口在线复用检测。
- **2026-12-30**：升级网盘上传界面对齐与 PostgreSQL 1G 内网 + 2G 公网自动带宽分流（[internal/cloudpg/schema.go](internal/cloudpg/schema.go)、[netdisk_lease.go](internal/cloudpg/netdisk_lease.go)、[config.go](internal/cloudpg/config.go)、[syncer.go](internal/cloudpg/syncer.go)、[intranet_lease.go](internal/netdisk/intranet_lease.go)、[manager.go](internal/netdisk/manager.go)、[assigned.go](internal/netdisk/assigned.go)、[web/css/netdisk.css](web/css/netdisk.css)、[web/js/netdisk.js](web/js/netdisk.js)、[docs/postgres.md](docs/postgres.md)、[docs/netdisk-upload.md](docs/netdisk-upload.md)）：修复 `.netdisk-panel[hidden]` 被 `display: flex` 覆盖导致「历史记录」子视图切换失效问题；新增 PostgreSQL 第 7 张表 `mcap_netdisk_route_leases`（含全字段中文注释）与单 RTT CTE 原子抢占/续租 SQL，默认 `auto` 自动分流确保同一时间仅 1 台正在上传网盘的机器占用 1G 内网出口、其余机器自动走 2G 公网合计跑满 3G 带宽（空闲/暂停/传完/安全退出立即释放，重启续传前自动抢占）；加固 1G 网卡打满抗拥塞与 PG 离线容错（`MinConns=1` + `15s` KeepAlive 常驻保活、在线 `DeadlineExceeded` 连续 3 次才熔断、90s TTL + 本地 `>12s` 宽限期保活与 5s 加快续租、前台开传 1.8s 限时抢锁、PG 离线 `currentPool()` 0ms 零阻塞回落 2G 公网）。
- **2026-12-30**：新增「网盘上传」全自动接力与零阻塞缓存去重模块（参考 `mcap-time-upload/file-sync-web` 与 `file-sync-bundle`，涉及 [internal/netdisk/](internal/netdisk/)、[netdisk_store.go](internal/statsdb/netdisk_store.go)、[netdisk_api.go](internal/server/netdisk_api.go)、[web/css/netdisk.css](web/css/netdisk.css)、[web/js/netdisk.js](web/js/netdisk.js)、[web/js/netdisk-settings.js](web/js/netdisk-settings.js)、[docs/netdisk-upload.md](docs/netdisk-upload.md)）：在 `mcap-time.db` 无损新增 5 张 `netdisk_*` 表（含 AES-256-GCM 多账号加密存储、安全退出续传点与 `netdisk_file_hashes` 哈希去重表）；移除手动本地/云端目录选择与创建任务，由「数据上传」扫描自动识别已上传 OSS 条目分配至网盘队列；采用**上传优先零预哈希阻塞策略**——扫描与开传前仅零 I/O 复用 OSS `upload_records` 已有 SHA-256 与本地 `netdisk_file_hashes` 跳过已知重复项，其余立即交给 `file-sync` 守护进程上传与原生秒传（避免重复读盘算大文件哈希拖慢速度），并保留按需手动哈希核对与 `(path, size, mtime)` 内存防重算缓存；全部网盘账号、目标路径选择器、线路热切换与守护进程设置收口至紧凑美化 `<dialog id="netdiskSettingsDialog">`（无独立设置 Tab）。
- **2026-12-30**：新增严格任务目录命名校验与云端任务编号查询（[task_dir_naming.go](internal/uploader/task_dir_naming.go)、[task_query.go](internal/uploader/task_query.go)、[task_dir_naming_test.go](internal/uploader/task_dir_naming_test.go)、[library.go](internal/uploader/library.go)、[manager.go](internal/uploader/manager.go)、[upload_api.go](internal/server/upload_api.go)、[web/index.html](web/index.html)、[web/js/upload.js](web/js/upload.js)、[web/js/upload-qc.js](web/js/upload-qc.js)）：按严格规则 `PRT-数字_site_数字_op数字`（强制小写 `site_` 下划线）在目录加载与刷新时识别 `sitte`/`sisse`/`siet`、缺下划线及格式错误并通过 `LibrarySnapshot.TaskDirIssues` 给出建议目录名与一键打开根目录提示（仅提示、不自动改名）；点击「手动质检」或列表单条「合格/不合格」涉及异常目录时弹出质检影响说明框，明确告知带错名质检上传会绑定云端 `sourceId`/OSS 路径并影响后续改名、云端恢复与撤销，批量质检顶部同步保留告警条；扩展 `GET /api/upload/tasks` 支持 `?all=1&q=` 按任务编号/名称/场景检索云端任务清单，并在「数据上传」顶栏新增「任务编号查询」弹窗及批量质检右侧「云端任务清单」内嵌编号搜索框。
- **2026-12-24**：接入云端 PostgreSQL 集中同步引擎（[internal/cloudpg/](internal/cloudpg/)、[cloud_sync_store.go](internal/statsdb/cloud_sync_store.go)、[cloud_stats_api.go](internal/server/cloud_stats_api.go)、[web/js/stats.js](web/js/stats.js)）与全生命周期状态实时同步：引入纯 Go `github.com/jackc/pgx/v5`（`DefaultMaxConns = 2` 低连接预算）并初始化线上 `10.20.100.10:5432/prt_galbot_task` 全部 6 张 `mcap_*` 表与全字段中文注释；本地 SQLite 维持 v3 15 张表不变，通过 `ensureCloudSyncColumns` 无损补齐 `live_status`/`failure_stage`/`failure_reason`/`sync_seq` 与行级云端同步标记 `pg_synced`/`pg_synced_seq`/`pg_synced_at`（支持按批次防竞态回写与历史水位回填）；打通目录扫描、上传目录挂载/刷新、手动质检（合格/不合格/撤销）与上传任务跃迁全链路落库及修复自动清空失败原因；后台协程按水位异步补推（多客户端精确时长/排班人员/`uploaded=1` 防退化合并）、每 3 秒上报在途速度与心跳（超 30 秒查询自动映射 `offline` 并归零速率）；前端「人员时长统计」新增「本地统计 / 云端汇总」子 Tab、本地单条「云端已同步 / 待同步」徽标与筛选、5 秒静默保滚动位置刷新、实时传输概览条、客户端筛选与 41 列云端 `.xlsx` 报表导出。
- **2026-12-21**（`338269d`、`5cc32fa`、`d256be3`、`257f9fa`、`23c548f`、`f1d769a`）：完善并模块化拆分「数据上传」2/3/4 路同时手动质检工作台与 SSD 媒体缓存（[internal/qcmedia/](internal/qcmedia/)、[qc_prefetch.go](internal/server/qc_prefetch.go)、[library.go](internal/uploader/library.go)、[manager.go](internal/uploader/manager.go)、[upload-qc.js](web/js/upload-qc.js)、[web/js/qc/](web/js/qc/)）：MP4 缓存改为紧凑工作集（最多 16 条，字节上限按物理总内存 1/16 钳制于 `[384 MiB, 1.5 GiB]` 并支持 `MCAP_QC_CACHE_MB` 覆写）；质检队列按目录名时间戳从早到晚零 I/O 排序，新增多任务下拉筛选（含剩余条数）、`Enter` 防连按保护（`mediaReady` + `500ms` 冷却）、`· 已看1轮` 播放提示、`R` 同步重播、`Z` 撤销（含跨任务隔离与并发互斥）以及轻量 `LivePatchSnapshot` 质检回包与 `timingCache` 复用/迁移；前端拆分为 `web/js/qc/{queue,slot-player,prefetch}.js` 与总控 `web/js/upload-qc.js`，后端将预热端点抽离至 `internal/server/qc_prefetch.go`。
- **2026-12-19**（`ddc4924`、`8326c2a`、`15988fc`、`b8bdf6b`）：升级 `/api/upload/events` 为四通道极简推送（[events.go](internal/uploader/events.go)、[types.go](internal/uploader/types.go)、[library.go](internal/uploader/library.go)、[cloud.go](internal/uploader/cloud.go)、[manager.go](internal/uploader/manager.go)、[web/js/upload.js](web/js/upload.js)、[events_test.go](internal/uploader/events_test.go)）：拆分为低频结构状态（`event: state`，`Library.Version`/`TasksVersion` 未变时分别省略 `episodes`/`tasks`）、单条状态增量补丁（`event: patch`，250ms 合并脏 ID，由 `UploadLibrary.mutateEpisode` 与 `CloudClient.OnTaskChange` 统一收口触发）、500ms 高频轻量进度（`event: progress`）与独立日志（`event: log`），上传期流量压降至 2–5 KB/s；同步修复 OSS SDK 内部并发分片连带 `context.Canceled` 误判跳过文件内重试及暂停残留错误串问题（[oss_transfer.go](internal/uploader/oss_transfer.go)、[manager.go](internal/uploader/manager.go)），并将人员统计明细表「帧数」列替换为「上传时间」（[store.go](internal/statsdb/store.go)、[query.go](internal/statsdb/query.go)、[stats.js](web/js/stats.js)）。
- **2026-12-18**（`c50eaaa`）：优化前端高频状态渲染与弹窗重绘（[web/js/upload.js](web/js/upload.js)、[web/style.css](web/style.css)）：任务行区分结构签名（`structSig`）与实时签名（`liveSig`），仅进度/阶段变化时通过 `patchEpisodeRowLive` 原位更新文本与 GPU 合成 `scaleX` 进度条，避免整行重建；统一 rAF 合批与 `setText` 写前去重，并为 OSS 配置弹窗新增 `ossConfigDialogKeyCache` diff 缓存。
- **2026-12-18**（`e6d98e5`）：解耦实时日志流与前端增量渲染（[events.go](internal/uploader/events.go)、[manager.go](internal/uploader/manager.go)、[web/js/upload-log.js](web/js/upload-log.js)、[web/js/upload.js](web/js/upload.js)、[web/style.css](web/style.css)）：后端拆出独立 `logBuffer` 与 SSE `event: log` 通道（`event: state` 不再携带日志数组）；前端拆出独立 `upload-log.js`，采用 `<div role="log">`、`300` 行上限、`DocumentFragment` 增量 rAF 批量追加与 `contain: strict` 隔离重排，并移除旧折叠态死代码。
- **2026-12-18**（`0b9cccb`、`ca2833d`）：按盘串行哈希、阶段耗时日志与 5 行日志面板（[manifest.go](internal/uploader/manifest.go)、[manager.go](internal/uploader/manager.go)、[web/style.css](web/style.css)）：引入按物理盘分组的串行 SHA-256 门控（`diskHashGates`）与活跃任务优先让路（`activeHashWaiters`），避免同盘外接 SSD 并发哈希争抢；日志补充 `CreateManifest`、`AuthorizeUpload`、传输、确认及总计耗时；在不增加首屏高度的前提下通过压缩顶部卡片垂直边距将日志可视区扩展至 5 行（`86px`）。
- **2026-12-18**（`1031e01`、`279aa69`）：优化扫描/上传磁盘 I/O 与包体积口径（[library.go](internal/uploader/library.go)、[manifest.go](internal/uploader/manifest.go)、[manager.go](internal/uploader/manager.go)、[oss_transfer.go](internal/uploader/oss_transfer.go)）：复用目录遍历结果避免重复 `ReadDir`，列表统计包体积与上传清单口径一致（排除 `SYNC.mcap`）；新增后台顺序预哈希，并在首次非续传上传（`!authResp.Resumed && !hasCheckpoint`）时跳过冗余 `HeadObject`。
- **2026-12-18**：限定「数据上传」单条数据目录内的 `.mcap` 文件仅保留满足校验规则的 `*FIN.mcap`（[manifest.go](internal/uploader/manifest.go)、[library.go](internal/uploader/library.go)、[manager.go](internal/uploader/manager.go)）：统一 `isFinMcapName` 判定，在 `CreateManifest` 排除 `*.SYNC.mcap` 等其他 `.mcap` 文件，确保非 `*FIN.mcap` 文件不参与 SHA-256 清单、OSS 上传与二次一致性校验。
- **2026-12-18**（`34dcda5`）：重构上传速率计量与传输请求复用（[bandwidth.go](internal/uploader/bandwidth.go)、[manager.go](internal/uploader/manager.go)）：移除冗余 `etaMeter`，统一由 30 秒窗口 `Meter.SpeedWindow(winSec)` 提供 5s 实时速率与 30s 平滑 ETA；单文件主传、内网回退公网与 STS 过期重传复用同一 `UploadFileRequest`，避免回调埋点遗漏。
- **2026-12-18**（`0b273df`）：新增上传总剩余时间与预计完成时刻（[bandwidth.go](internal/uploader/bandwidth.go)、[types.go](internal/uploader/types.go)、[manager.go](internal/uploader/manager.go)、[web/js/upload.js](web/js/upload.js)）：支持 `Meter.Reset()`、高频采样合并与批次级 `remainingBytes` / `etaFinishUnixMs` 估算，在总进度条主标题与速率 KPI 副文本展示中文剩余时长与预计完成时间。
- **2026-12-18**（`1310222`）：修复启动恢复阻塞、外接盘扫描竞态、安全退出卡死与云端刷新竞态（[library.go](internal/uploader/library.go)、[manager.go](internal/uploader/manager.go)、[cloud.go](internal/uploader/cloud.go)、[main.go](main.go)、[disk_key_windows.go](internal/uploader/disk_key_windows.go)、[disk_key_unix.go](internal/uploader/disk_key_unix.go)）：启动先登记占位后后台异步恢复；按挂载磁盘分组执行同盘单线程顺序扫描与增量刷新，多盘同名目录自动区分盘符；复用现有 `episodes` 表全局起止时间缓存（保持 15 张表不变）；`inventorySigs` 按 `diskID` 独立去重；`SetAPIURL`/`Login`/`Register`/`Logout` 取消旧 `Refresh`；安全退出先 `uploadMgr.Cancel()` 释放 SSE 与扫描再关闭 HTTP 服务；收敛 15s 后台对账节流。

- **2026-12-17**：完成 SQLite Schema v3 行级重构（[internal/statsdb](internal/statsdb)、[internal/uploader/cloud.go](internal/uploader/cloud.go)）：业务表由 13 张升级为 15 张，将 `upload_accounts` 中整块覆写的 4 个大 JSON 列拆分为行级表 `upload_tasks`（对应 exe `cloud-state.json` `local.uploads[id]`，仅状态跃迁单行 `UPSERT`，高频进度纯内存）与 `upload_reviews`（按 `sync_status`=`pending|synced|failed` 与 `seq` FIFO 合并对应 exe 的 `pendingReviews`/`reviews`/`reviewSyncFailures`）；同步 `upload_settings.client_version` 默认值至 `1.2.19`，补充 `episodes`/`upload_records` 高频组合索引，并在 [docs/database.md](docs/database.md) 新增与 MCAP-Inspector（exe）持久化逻辑 1:1 对照表便于后续 AI 对比升级。

- **2026-12-17**：遵循 [Chrome Modern Web Guidance](https://developer.chrome.com/docs/modern-web-guidance) 优化前端整体布局、视觉层次与运行性能，并将该指南固化进 `AGENTS.md`：启用 `scrollbar-gutter: stable` 消除切页布局抖动，升级吸顶毛玻璃顶栏、胶囊分段页签、KPI 卡片容器查询自适应（`@container`）及 `<dialog>` 原生 `@starting-style` 进出场过渡；为数据表格行与卡片启用 `content-visibility: auto` 与 `contain: layout style`；重构「数据上传」列表渲染为复用表格骨架与保留滚动位置，并将折叠态实时日志改为按需展开渲染以显著降低高频 SSE 下的主线程开销。

- **2026-12-17**：升级模块目标版本至 Go `1.27.0` 并执行 `go fix ./...` 现代化重构（`errors.AsType`、`WaitGroup.Go`、结构体提升字段字面量、`slices.Contains`、`strings.SplitSeq`、`maps.Copy`、`min`/`max`）；新增上传设置「自动跟随云端版本策略（`autoFollowVersion`）」开关，并补全 `docs/database.md` 实体关系图中文注释。

- **2026-12-17**：同步对齐 MCAP Inspector `1.2.18`：默认兼容客户端版本升级为 `1.2.18`；新增 OSS 内网端点无签名 `HEAD` 自动探测（60s 健康缓存 TTL）与运行期网络失败自动回退公网（10m 冷却期，并发失败优先）；接入多目录上传管理（新增 SQLite `upload_directories` 表与 `/api/upload/roots/add`、`/api/upload/roots/remove` 接口，支持多盘同时挂载、防目录重叠、跨盘按 `task/uuid` 去重、按盘轮询交错调度与前端多目录标签条管理）。

- **2026-12-17**：完成 SQLite Schema v2 架构重构（[internal/statsdb](internal/statsdb)），业务表由 5 张扩展为 12 张并补全每列中文 DDL 注释：核心域拆出 `episode_metadata`、`schema_meta` 附属/版本表，上传域新增 `upload_settings`、`upload_accounts`、`upload_sts_credentials`、`upload_records`（存每次上传全量 `meta_json`/`qc_record_json`/`manifest_json`/`receipt_json`）、`upload_metadata_backups`（替代原 `metadata-recovery/` 散落 JSON）；检测到非 v2 旧库时启动自动备份为 `<db>.bak.<timestamp>` 并重建，首次迁移兼容导入旧状态文件（磁盘仅保留 `mcap-time-upload/checkpoints/`）；默认兼容版本升级为可在设置弹框调整的 `1.2.17`；本工具实际上传完成（经 `/complete`）后通过 `UpsertUploadedEpisode` 零额外磁盘 I/O 直接计入人员时长统计（已扫描条目保留精确主视频时长与排班人员，历史对账仅更新已扫描上传状态）；并将架构文档拆分为 [docs/scan.md](docs/scan.md)、[docs/stats.md](docs/stats.md)、[docs/upload.md](docs/upload.md)、[docs/database.md](docs/database.md) 与 [docs/data-fixtures.md](docs/data-fixtures.md)（删除旧 `docs/upload-architecture.md`）。

- **2026-12-17**：新增独立「数据上传」页签与 `internal/uploader` 纯 Go 高效上传引擎：完整对齐 MCAP Inspector 业务逻辑（云端登录/注册/租约、两级目录校验与 SHA-256 清单、`/api/uploads/status` 对账、STS/子账号 AK 授权与 `x-oss-meta-sha256` 元数据透传、`RESUME_METADATA_MISMATCH`/质检记录云端恢复、`.qc_upload.json` 原子回执与 SQLite 同步更新），支持已登录后查看 OSS 配置与完整授权凭据（含按需申请凭据接口、SQLite 持久化恢复与前端弹框直接查看/复制 AK、SK、SecurityToken 及 ossutil 片段），选择目录后不自动开传（由用户手动触发单条或批量上传）；底层采用 `alibabacloud-oss-go-sdk-v2` 共享 Keep-Alive 连接池、按文件大小自适应分片（4~64 MiB）与 1~12 路并发分配、`.ucp` 断点续传与 SSE 实时看板。

- **2026-12-17**：在「选择目录」按钮右侧新增行内「统计日期」标签区（仅展示日期与天数，悬停显示当天条数/时长/质检分布，支持点击按天过滤下方明细，日期较多时工具栏内自然折行）。
- **2026-12-17**：将「目录扫描」顶部汇总栏统一为与「人员时长统计」一致的五卡片 KPI 布局（总采集时长、合格时长、不合格时长、待质检时长、已上传时长，含各自条数与已质检合格率）。
- **2026-12-17**：完善目录扫描 `yujian` 忽略逻辑：`DiscoverScanTargets` 与 `Scan`/`inspectDir` 均跳过任意层级的 `yujian` 目录（含 `data_original\yujian`、`fail_data\yujian` 及直接传入 `yujian` 路径）。
- **2026-12-15**：修复扫描结果重复渲染时分组计数引用块级作用域变量导致的 `groups is not defined`，改为使用已缓存的 `groupMetrics.length`。
- **2026-12-15**：修复目录扫描「分组汇总」列宽不稳定：改为固定表格布局并显式分配七列比例，分组名称在单元格内省略，避免时长/大小拆分项按内容挤压其他列。
- **2026-12-15**：修复「按人员时长汇总」列宽不稳定：11 列改为固定比例布局，取消数值列的 `1%` 宽度竞争，增加表格最小宽度并在采集人员名称过长时省略显示。
- **2026-12-15**：继续精简 `app.js`：共享状态与 DOM 引用移至 `js/app/context.js`，目录浏览移至独立控制器；目录请求采用 `AbortController` 取消过期响应，目录列表改为事件委托和 `DocumentFragment` 批量渲染；修正配置接口失败时路径区域未初始化的问题。
- **2026-12-15**：优化目录扫描明细大数据渲染：按每 50 行分批构建 DOM，使用 `scheduler.yield()`（不支持时回退 `setTimeout`）让出主线程；新筛选/新渲染会使旧渲染失效；播放、打开和删除操作改为 tbody 事件委托，减少每行闭包监听器。
- **2026-12-15**：进一步优化扫描指标与明细筛选：构建分组指标时直接收集全量明细，移除额外 `flatMap` 中间数组；同一遍历完成合格/异常计数和多条件筛选；排序直接处理本次新建的数组，避免重复复制大数组。
- **2026-12-15**：前端切换为原生 ES Modules，人员统计模块延迟加载；扫描结果计算、分组汇总、明细筛选和表格渲染移至 `js/scan.js`；视频播放令牌、H.265 回退和媒体资源释放移至 `js/video.js`；共享 DOM 构建函数移至 `js/core/dom.js`；app.js 使用原生模块作用域，不再套用冗余 IIFE/严格模式声明；扫描指标按结果缓存并合并高频时长输入事件；人员统计筛选及视频探测请求在被新请求替代或弹窗关闭时主动取消。未引入前端框架或运行时依赖。

后续每次重要架构调整、Bug 修复或功能迭代，请同步在本节与 [README.md](README.md) 中补充记录：

- **2026-12-15**：
  - 分组汇总新增「合格率」列（按已质检条数统计并支持与「累计时长」独立点击排序），同时将分组汇总、目录扫描数据明细、人员汇总及单条数据明细表全部调整为基于内容与容器的自适应列宽。
  - 优化目录扫描「分组汇总」排版：对齐「累计时长」排序表头与数值列，采用右对齐紧凑网格展示合格/不合格/合计拆分项并区分零值与语义色，支持整行点击下钻及分组总数提示。
  - 目录扫描数据明细新增「质检与上传」列，并将质检徽章与上传状态从「状态」列独立拆分展示，同时新增具体状态、质检状态与上传状态过滤并支持与正常/异常快捷按钮联动。
  - 升级统计导出与排班提示：移除 CSV 导出，改用 `excelize` 导出 4-Sheet `.xlsx` 报表（支持 Excel 原生日期/时间/`[h]:mm:ss` 时长类型、裁剪「相对路径/来源桶/时间来源」三列，并单独 Sheet 绘制各采集人员每日合格/不合格时长柱状图）；新增排班时段未覆盖检测与前后端告警；移除扫描栏手动输入框并重构多路径标签对齐布局。
  - 优化 Excel「每日时长柱状图」：合格与不合格时长改为同一根堆积柱，图表数值统一使用小时，保留合格/不合格颜色区分及分人员每日图；待质检时长不计入该图，统计口径与原始时长列不变。
  - 目录扫描分组汇总按「分组名称 + 采集员」聚合，同名同采集员的重复扫描路径合并；点击汇总行时按对应采集员下钻明细，时长与大小各拆分项数值右对齐。
  - 每日时长图表的小时数值及数据标签统一保留 1 位小数；人员每日图的 X 轴显式设置 `yyyy-mm-dd` 日期格式，避免 Excel 将日期显示为序列号；扫描页移除「视频 Topic」下拉控件，仍按默认主视频 Topic 自动统计，不改变自动选流与播放能力。
  - 分组汇总的累计时长、总大小均拆分合格/不合格/合计；人员统计明细新增 MCAP 数据状态筛选，独立于质检状态。
  - 新增「人员时长统计与 SQLite 持续入库」完整链路：支持多目录/多硬盘格式化后持续新增统计（以 `episode_id` 唯一去重、保存不含盘符的正斜杠相对路径）、MCAP 缓存复用加速二次扫描、为 SQLite 全部 5 张表及字段补齐 DDL 中文注释。
  - 新增 `data_original` / `fail_data` 自动联动扫描（自动忽略 `yujian` 等无关目录），解析 `.qc_pass`/`.qc_fail`、`qc_record.json`、`meta.json`、`.qc_upload.json` 全量信息。
  - 新增 `人员.txt` 排班解析与数据库排班管理（支持时间段匹配 -> 目录后缀回退 -> 未分配），前端新增双页签、人员下钻、单条全量详情弹窗。
- **2026-12-14**：
  - 优化 MCAP 索引顺序读取与单遍 MP4 采样，支持请求取消感知与有界目录分批扫描以降低内存峰值。
  - 完善浏览器多路径标签编辑器、安全退出按钮与 Ubuntu 独立终端窗口启动支持。
