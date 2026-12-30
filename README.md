# MCAP Time

MCAP 文件视频时长统计、人员工时分析与合规数据上传工具（本地单文件 Web 服务）。各独立模块架构与测试基准文档：

| 文档 | 内容说明 |
| --- | --- |
| [目录扫描与视频播放](docs/scan.md) | 目录展开与 `yujian` 忽略、MCAP Footer/Summary 零解压解析、特征缓存、MP4 封装与 H.265 转码播放 |
| [质检排班与人员统计](docs/stats.md) | 质检状态优先级、`人员.txt`/库内排班归属、唯一统计口径、实际上传直计入库与 4-Sheet `.xlsx` 导出 |
| [独立数据上传引擎](docs/upload.md) | MCAP Inspector `1.2.19` 云端协议、多目录挂载去重、OSS 内网自动探测回退、错误分级与指数退避重试、纯 Go 自适应分片断点续传与全流程时序图 |
| [网盘上传模块](docs/netdisk-upload.md) | SiMiYun `file-sync` 守护进程托管、默认 `auto` 1G 内网 + 2G 公网自动带宽分流、上传优先零预哈希去重、行内进度速率与安全退出断点续传 |
| [SQLite v3 数据库](docs/database.md) | Schema v3 核心 15 张业务表 + 5 张无损扩展 `netdisk_*` 表（含 `netdisk_file_hashes` 哈希去重表）、与 exe 持久化对照表、ER 图、旧库自动 `.bak` 重建与无盘符累加 |
| [PostgreSQL 云端集中库](docs/postgres.md) | 云端集中统计、实时状态监控与网盘 1G 内网分流槽位 7 张 `mcap_*` 表完整 DDL 与全字段中文注释、防退化合并及离线/满载容错规则 |
| [离线开发与数据基准](docs/data-fixtures.md) | 脱敏实测数据集规模（304 条 / 584 GiB）、JSON/YAML 样例与无实盘数据时的单测构造指南 |

## 功能划分与读写边界

系统按功能划分为四个独立页签，严格区分对采集目录的读写权限：

| 模块 | 核心能力 | 采集目录权限 |
| --- | --- | --- |
| **目录扫描** | 多层级目录识别、`data_original`/`fail_data` 自动联动（任意层级跳过 `yujian`）、主视频 Topic 精确时长统计、日期标签筛选、H.264/H.265 在线视频播放 | **严格只读**（仅用户显式确认删除时删除目录） |
| **人员时长统计** | SQLite v3 持续累加（以 `episode_id` 为主键、存相对路径、MCAP 特征缓存、兼容实际上传直计入库）、`人员.txt` 与库内排班时间段匹配（含未覆盖提醒）、多维筛选与 4-Sheet `.xlsx` 报表导出（含每日堆积柱状图） | **严格只读** |
| **独立数据上传** | 完全对齐 MCAP Inspector `1.2.19` 云端业务规则（可配置客户端版本号、认证/租约、多目录并发挂载与防重叠/跨盘去重/轮询调度、OSS 内网 60s 自动探测与 10m 失败回退公网、SHA-256 清单、`/api/uploads/status` 对账、STS/子账号 AK 授权、元数据异常恢复与错误分级重试），设置/多目录/账号/行级任务与质检同步状态/STS/全量上传 JSON 全部存入 SQLite（磁盘仅留 `checkpoints/`），添加目录仅核对不自动开传，支持查看/按需获取与复制完整 OSS 凭据，纯 Go OSS SDK 自适应分片断点续传；实际上传经 `/complete` 后直接计入人员时长统计 | **受控写入**（仅写 `.qc_upload.json` 原子回执，或在自动验收/云端异常恢复时先备份原文件再修复元数据） |
| **网盘上传** | 参考 `mcap-time-upload`（SiMiYun `file-sync` v8.3.0）集成全自动归档流水线：「数据上传」扫描自动分配已上传 OSS 条目至网盘队列，采用**上传优先零预哈希阻塞策略**（零 I/O 复用已有 SHA-256 与去重库，其余直交 `file-sync` 原生秒传）；OSS 队列结束后自动上传至网盘设定路径（未传条目自动排除），并借助 PostgreSQL `mcap_netdisk_route_leases` 默认执行 **1G 内网 + 2G 公网自动带宽分流**（仅上传时占槽、抗满载抖动、PG 离线 0ms 回落 2G 公网），支持数据列表行内进度/速率、紧凑设置弹框及安全退出守护进程并关闭页面 | **只读上传**（由 `file-sync` 守护进程单向读取本地文件同步至云端，不改写原始 MCAP） |

## 核心特性

- 扫描 MCAP 文件并按目录层级分组汇总，自动识别 `data_original` 与 `fail_data` 并联动统计（任意层级自动跳过 `yujian` 等无关子目录）。
- 统计视频 Topic 的精确时长和帧数；人员统计看板严格按主视频 Topic 精确时长汇总。
- 持续入库 SQLite：以数据文件夹名作为全局唯一标识增量更新、保存不含盘符的相对路径，支持多块硬盘或同一硬盘格式化后持续新增统计，并复用未变更 `FIN.mcap` 的已解析缓存加速重扫。
- 支持解析 `人员.txt` 工作时间段与界面维护排班规则，自动匹配采集人员并独立记录 `qc_record.json` 中的质检员、设备 `meta.json` 与上传回执 `.qc_upload.json`。
- 支持按日期、人员、任务、质检状态、数据状态、上传状态及关键字多维筛选与下钻查看单条全量详情，支持导出多 Sheet Excel 报表（`.xlsx`，含原生日期时间/时长格式及单独 Sheet 的每日合格/不合格时长柱状图）。
- 当存在排班规则但数据操作时间未落入排班时间段时，界面与导出报表自动提示。
- 自动识别并统计默认主视频 Topic，支持按状态筛选明细、按时长排序过滤、在线播放视频、打开数据目录及安全删除目录。
- 独立「数据上传」页签：支持云端账号登录/注册与租约同步；已登录后可查看完整 OSS 配置并在弹框内直接查看、按需申请及一键复制 `AccessKeyId`、`AccessKeySecret`、`SecurityToken` 及 `ossutil` 配置片段；选目录后仅做只读对账而不自动开传，由用户手动启动单条或批量上传；底层采用 `alibabacloud-oss-go-sdk-v2` 共享 Keep-Alive 连接池，支持 `< 16 MiB` 直传与 `>= 16 MiB` 4~64 MiB 自适应分片并发（1~12 路）、`HeadObject` 完整校验秒跳、`.ucp` 断点续传、断网等待恢复与 SSE 实时看板。
- 前端采用原生 JavaScript ES Modules（按模块按需加载），后端由 Go 1.27 纯 Go 编写并通过 `//go:embed web/*` 将静态资源与页面内嵌为单文件程序（`CGO_ENABLED=0`），默认仅监听本机回环地址并由系统分配空闲端口。

## 下载

前往 [Releases](https://github.com/xuelangyun/mcap-time/releases) 下载对应平台的压缩包：

- **Windows amd64**：`mcap-time-windows-amd64.zip`
- **Linux amd64**：`mcap-time-linux-amd64.tar.gz`

解压后运行程序即可。启动后会自动打开默认浏览器；如果未自动打开，请查看终端日志中的本机访问地址。

## 使用

### Windows

解压后双击 `mcap-time.exe`。

### Linux

在 Ubuntu 桌面环境中双击 `mcap-time`，程序会在独立终端窗口中运行，并自动打开默认浏览器显示操作界面。关闭该终端窗口会向程序发送退出信号，程序随后关闭本机 HTTP 服务。

也可以在已有终端中执行（不会再打开额外终端窗口）：

```bash
tar -xzf mcap-time-linux-amd64.tar.gz
chmod +x mcap-time
./mcap-time
```

程序启动时会自动分配一个空闲端口，并在日志中输出访问地址，例如：

```text
MCAP Time 已启动: http://127.0.0.1:53182
```

端口由操作系统动态分配，不固定占用某个常用端口。

## 多目录统计

目录路径使用独立标签栏管理，避免多路径长文本错位：

1. 点击「选择目录」，在目录浏览弹窗中选定目录并确认添加（可多次添加多个目录）。
2. 每个目录会显示为独立标签，点击标签上的「×」即可移除单个路径，或点击「清空」一键清空。
3. 添加完成后点击「开始统计」，所有目录会一起扫描并合并汇总。

重复路径会自动去重。移除标签只会将路径从本次统计列表中移除，不会删除磁盘上的文件。

## 人员时长统计与 SQLite 持续入库

1. **目录与状态识别**：
   - 选父目录（如 `E:\rosbagdata`）时自动识别其下 `data_original` 与 `fail_data`，忽略 `yujian` 等无关目录；选 `data_original` 或单个任务目录时默认联动扫描同级 `fail_data`（可在扫描栏关闭）。
   - 根据 `fail_data`/`.qc_fail`、`.qc_pass`、`qc_record.json` 判定 `fail` / `pass` / `pending`，并完整读取 `meta.json` 与 `.qc_upload.json`。
2. **人员归属与排班文件**：
   - 扫描时优先读取当前磁盘根目录下的 `人员.txt`（如 `E:\人员.txt`，亦支持扫描目录及父目录），找不到时使用界面中保存的数据库排班规则（支持默认时段与指定日期覆盖）。
   - `人员.txt` 示例：
     ```text
     # 人员编号 工作时间
     op01  8:00-12:00
     op02  13:00-18:00
     2026-12-09 op03 09:00-12:00,13:30-18:00
     ```
   - 归属优先级：先按操作时间（优先从文件夹名前缀 `YYYYMMDD_HHMMSS_mmm` 解析）匹配排班时段 -> 未命中时回退任务目录名后缀（如 `PRT-544_site_001_op02` 中的 `op02`） -> 仍无则记为 `未分配`。
3. **持续新增与统计口径**：
   - 扫描栏默认开启「同步入库」，数据以单条数据文件夹名作为唯一主键写入 SQLite（仅存无盘符相对路径）。数据统计完成并格式化硬盘后，接入下一批新数据继续扫描即可持续累加，不覆盖历史记录。
   - 若数据操作时间未落入排班工作时间段，界面与导出明细会显示「排班提醒」并支持一键筛选。
   - 人员统计看板、汇总表格与 Excel 报表均严格按**主视频 Topic 精确时长**汇总；点击「导出 Excel」可下载包含「人员汇总」「每日人员统计」「每日时长柱状图」「数据明细」的 `.xlsx` 文件（采用 Excel 原生日期/时间/`[h]:mm:ss` 时长格式）。

## 独立数据上传（MCAP Inspector 兼容）

1. **云端登录与 OSS 凭据查看**：在「数据上传」页签登录或注册云端账号；点击「查看 OSS 配置」可直接在弹框内查看存储桶、端点、策略、并发规则及完整的 STS 凭据（`AccessKeyId`、`AccessKeySecret`、`SecurityToken`），支持未开传前一键向云端申请临时凭据、持久保留并复制单项或 `ossutil` 配置片段。
2. **选目录核对与手动触发上传**：选择采集根目录（或 `data_original`）后仅扫描两级结构、校验唯一 `FIN.mcap` 与 `.qc_upload.json` 指纹并在后台只读核对云端状态，**不会自动开始上传**；核对无误后点击「开始上传全部合格数据」或单行「上传」触发传输。
3. **高效传输、SQLite 全量留存与统计联动**：传输前计算全量 SHA-256 清单与 `HeadObject` 秒跳检验；`< 16 MiB` 直传，`>= 16 MiB` 按 4~64 MiB 自适应分片并发（1~12 路）并支持 `.ucp` 断点续传（磁盘仅留 `checkpoints/`，设置、账号、STS 凭据、每次上传的全量 `meta`/`qc_record`/`manifest`/`receipt` JSON 与两阶段恢复审计均存入 SQLite）；遇 `RESUME_METADATA_MISMATCH` 或云端记录缺失时自动先备份原文件再修复；完成后原子写入 `.qc_upload.json` 并直接将本次实际上传完成条目计入人员时长统计。详见 [独立数据上传引擎](docs/upload.md) 与 [SQLite v3 数据库](docs/database.md)。

## 网盘上传 SDK（`file-sync`）放置说明

`mcap-time` 发行包与自我更新**仅包含主程序本身，不包含网盘 SDK（`file-sync`）**；未放置 SDK 时扫描、统计与 OSS 上传均不受影响。如需启用「网盘上传」自动托管，请将对应平台的 `file-sync` 可执行文件放入以下任一位置（程序启动时按优先级自动探测，基准目录为**程序所在目录**及当前工作目录）：

### Windows（amd64）

最简单的方式是直接放在 `mcap-time.exe` 同目录，或保留 `file-sync-bundle` 目录结构：

```text
<mcap-time.exe 所在目录>/
├── mcap-time.exe
└── file-sync-windows-amd64.exe        # 推荐：与主程序同目录
```

按探测优先级依次支持：
1. `windows/file-sync-windows-amd64.exe`
2. `file-sync-windows-amd64.exe`
3. `file-sync-bundle/windows/file-sync-windows-amd64.exe`
4. `mcap-time-upload/file-sync-bundle/windows/file-sync-windows-amd64.exe`
5. `../file-sync-bundle/windows/file-sync-windows-amd64.exe`

### Linux（amd64 / arm64）

放置后需赋予可执行权限（`chmod +x`）：

```text
<mcap-time 所在目录>/
├── mcap-time
└── file-sync-linux-amd64              # 推荐：与主程序同目录（ARM64 为 file-sync-linux-arm64）
```

```bash
chmod +x file-sync-linux-amd64
```

按探测优先级依次支持（ARM64 对应 `file-sync-linux-arm64`）：
1. `linux/file-sync-linux-amd64`
2. `file-sync-linux-amd64`
3. `file-sync-bundle/linux/file-sync-linux-amd64`
4. `mcap-time-upload/file-sync-bundle/linux/file-sync-linux-amd64`
5. `../file-sync-bundle/linux/file-sync-linux-amd64`

### 自定义路径或连接外部守护进程

- **指定绝对路径**：启动时传入 `-netdisk-daemon-bin`，优先级高于自动探测，例如：
  ```bash
  ./mcap-time -netdisk-daemon-bin "/opt/file-sync/file-sync-linux-amd64"
  ```
- **复用已运行的外部守护进程**：若本机已有手动启动的 `file-sync`（Windows 默认端口 `23998`，Linux 默认 `63998`），`mcap-time` 会直接连接复用，无需重复放置。

详见 [网盘上传模块](docs/netdisk-upload.md)。

## 命令行参数

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `-addr` | `127.0.0.1:0` | HTTP 监听地址。端口 `0` 表示由操作系统分配空闲端口。 |
| `-root` | 空 | 启动后自动加载的默认目录。 |
| `-workers` | CPU 核心数（4~8） | MCAP 扫描并发协程数；设为 `1` 可切回顺序扫描。 |
| `-db` | 程序同目录 `mcap-time.db` | SQLite 统计数据库文件路径（`go run` 运行时落在当前目录）。 |
| `-pg-dsn` | 内置 PG 配置 | PostgreSQL 云端集中库连接串；设为 `off` 或 `disabled` 可关闭云端同步。 |
| `-netdisk-daemon-bin` | 空（自动探测） | 指定网盘 `file-sync` 守护进程二进制路径。 |
| `-update-proxy` | 空（内置镜像列表） | GitHub 自我更新优先使用的加速地址前缀。 |

示例：

```bash
./mcap-time -root "/data/mcap" -workers 4
```

如需从局域网访问，可自行指定监听地址和端口，例如：

```bash
./mcap-time -addr 0.0.0.0:18080
```

将服务监听到局域网或所有网卡会扩大访问范围，请仅在可信网络环境中使用，并自行配置防火墙访问规则。

## 安全退出与数据删除

- 使用页面右上角的「安全退出」关闭程序；扫描过程中需要等待扫描结束。
- 删除数据目录属于永久删除操作，执行前会显示确认信息。请核对目录路径后再确认。
- 默认仅允许本机访问页面的客户端触发安全退出。

## 从源码构建

需要 Go 1.27 或更新版本（纯 Go 构建，无需 CGO）：

```bash
go mod download
CGO_ENABLED=0 go build -o mcap-time .
```

前端脚本检查、Go 测试及 Windows/Linux amd64 构建由 GitHub Actions 自动执行。

## 持续改进记录

- **2026-12-30**：新增严格任务目录命名校验与云端任务编号查询：按 `PRT-数字_site_数字_op数字`（强制 `site_` 下划线）在加载目录时提示拼写/格式错误与建议修改名（仅提示、不自动改名），并在质检前弹出影响说明（提示带错名质检对云端 `sourceId`、OSS 路径及后续恢复/撤销的影响）；扩展 `GET /api/upload/tasks` 支持按任务编号/名称/场景检索，在「数据上传」页顶栏与批量质检右侧「云端任务清单」均新增任务编号即时查询能力。
- **2026-12-19**：升级 `/api/upload/events` SSE 为四通道增量推送（低频 `event: state` 同时省略未变更的 `episodes`/`tasks`、250ms 脏 ID 合并 `event: patch` 仅推单条状态跃迁、500ms 高频 `event: progress` 仅推汇总与活跃任务进度、`event: log` 独立推送日志），并裁剪 `EpisodeRow` 冗余 JSON 字段、前端 O(1) 原位更新活跃行与增量合并，上传期流量降至 2–5 KB/s；修复 OSS SDK 内部并发分片 `context.Canceled` 误判不重试及暂停残留错误提示；人员统计明细表将「帧数」列替换为「上传时间」。
- **2026-12-18**：全面优化上传前后端性能与日志独立性：后端拆出独立 `logBuffer` 与 SSE `event: log` 通道，新增按盘串行 SHA-256 哈希门控与活跃任务优先后台预哈希、首次非续传跳过 `HeadObject`、目录遍历复用与包体积口径对齐，以及 `CreateManifest` / `AuthorizeUpload` / 传输 / 确认 / 总计阶段耗时日志；前端拆出独立日志模块 `web/js/upload-log.js`（5 行可视区、300 行增量 rAF 渲染、`contain: strict`），并在 `web/js/upload.js` 实现行内进度原位 `scaleX` patch、统一 rAF 合批与 OSS 配置弹窗 diff 缓存。
- **2026-12-18**：新增上传总剩余时间与预计完成时刻估算（单实例 30s 窗口 `Meter` 同时提供 5s 实时速率与 30s 平滑 ETA）；修复启动恢复阻塞、外接盘扫描竞态与安全退出卡死；限定「数据上传」单条数据目录内的 `.mcap` 文件仅保留 `*FIN.mcap`，排除 `*.SYNC.mcap` 等其他非 `*FIN.mcap` 文件进入上传清单与 OSS 传输。
- **2026-12-17**：完成 SQLite Schema v3 行级重构与 MCAP Inspector `1.2.19` 对齐：业务表扩展为 15 张，将 `upload_accounts` 中的大 JSON 状态拆分为行级表 `upload_tasks` 与 `upload_reviews`（仅状态跃迁单行 `UPSERT`，高频进度纯内存），同步默认客户端版本号至 `1.2.19`，新增确定性校验错误不自动重试（`manualRetryOnly`）与临时错误 `30s → 5min` 指数退避，并在 `docs/database.md` 固化与 exe 持久化逻辑的 1:1 对照表。
- **2026-12-17**：同步对齐 MCAP Inspector `1.2.18`：默认客户端版本升级至 `1.2.18`；新增 OSS 内网端点 60s 自动探测与 10m 失败自动回退公网；接入多目录并发上传管理（SQLite `upload_directories` 表持久化、防重叠、跨盘去重与多盘轮询交错调度，前端支持多目录挂载与一键移除）。
- **2026-12-17**：重构 SQLite 为 Schema v2（12 张业务表，`upload_*` 五张表全面接管上传配置、账号会话、STS/子账号 AK 凭据、全量上传 JSON 记录与防损备份，磁盘仅保留 `.ucp` 断点目录；旧版库启动时自动 `.bak` 备份重建），默认兼容客户端版本升级为可配置的 `1.2.17`，本次实际上传经 `/complete` 确认后零额外磁盘 I/O 直接计入人员时长统计（已扫描条目保留精确主视频时长与排班人员，历史对账仅刷新上传状态），并将文档拆分为 `docs/` 下 5 份独立专题文档（含脱敏实测数据集与接口基准）。
- **2026-12-17**：新增独立「数据上传」功能页签与纯 Go 高效 OSS 上传引擎（`internal/uploader`、`internal/server/upload_api.go`、`web/js/upload.js`），完整对齐 MCAP Inspector 云端认证、状态对账、自动恢复与回执落盘逻辑，支持已登录查看与按需获取/复制完整 OSS 凭据及选目录后手动上传，并基于 `alibabacloud-oss-go-sdk-v2` 提供共享连接池、自适应分片并发分配、`.ucp` 断点续传与 SSE 实时进度监控。

- **2026-12-15**：修复扫描结果重复渲染时报错 `groups is not defined`，分组数量改为读取已缓存的分组指标。
- **2026-12-15**：调整目录扫描「分组汇总」七列固定比例，避免长内容导致列宽失衡，分组名称超长时在列内省略显示。
- **2026-12-15**：修复「按人员时长汇总」表列宽：按字段内容固定分配 11 列比例，确保时长、数量、已上传和天数/任务数列不再互相挤压。
- **2026-12-15**：拆分应用共享上下文与目录浏览控制器；目录切换取消旧请求、目录列表使用事件委托和 `DocumentFragment` 批量渲染，并修复配置加载失败时路径区域不显示的问题。
- **2026-12-15**：优化目录扫描明细的大数据渲染：每 50 行分批构建，支持 `scheduler.yield()` 主线程让出和过期渲染失效，并将行内播放、打开、删除按钮改为事件委托。
- **2026-12-15**：减少扫描统计与明细筛选的重复遍历和中间数组：全量明细在指标生成时直接收集，计数与筛选合并单遍完成，排序复用本次生成的数组。
- **2026-12-15**：新增人员时长统计与 SQLite（`modernc.org/sqlite`）持续入库能力，支持 `data_original`/`fail_data` 自动联动、`人员.txt` 与库内排班时间段归属（含时段未覆盖提醒）、全量质检/设备/上传元数据解析、MCAP 缓存加速重扫、看板多维筛选下钻与多 Sheet Excel（`.xlsx`）报表导出（含每日合格/不合格时长柱状图），并优化纯浏览多路径标签布局与补齐数据库中文注释。
- **2026-12-15**：改进 Excel 每日时长图表，合格与不合格时长采用堆积柱形图合并为每日单柱，统一以小时展示，保留总览及人员独立图；待质检时长不纳入图表。
- **2026-12-15**：每日时长图表的小时数值、坐标轴和数据标签统一保留 1 位小数；修正人员每日图 X 轴日期格式，避免显示 Excel 日期序列号；扫描页移除「视频 Topic」选择控件，继续自动使用默认主视频流。
- **2026-12-15**：分组汇总中的累计时长与总大小分别拆分合格、不合格及合计；人员统计明细增加 MCAP 数据状态筛选，与质检状态筛选独立。
- **2026-12-15**：前端改为原生 ES Modules，人员统计模块延迟加载；扫描计算、分组汇总和明细表渲染拆分到独立模块；视频播放令牌、H.265 回退与媒体释放拆分到播放器控制器；入口利用 ES Module 默认严格模式去除冗余 IIFE；统计查询与视频探测增加 AbortController，避免过期请求继续占用资源；共享安全 DOM 构建函数集中管理；扫描指标按结果缓存，时长过滤合并到浏览器下一帧执行，减少重复计算和 DOM 重建。
- **2026-12-14**：优化 MCAP 索引顺序读取与单遍 MP4 播放采样，新增多路径标签编辑、安全退出入口与 Ubuntu 独立终端启动支持。

## 项目地址

https://github.com/xuelangyun/mcap-time
