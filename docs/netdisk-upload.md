# 网盘上传模块架构与维护文档（全自动接力 + 哈希去重）

本文档说明 `mcap-time` 的**全自动网盘上传**模块设计与实现细节，便于后续维护与二次迭代。上传内核、守护进程托管、本地线路热切换与 SiMiYun v8.3.0 云端协议均参考 `mcap-time-upload/`（`file-sync-bundle` 与 `file-sync-web`）并针对 MCAP 采集归档场景完成自动化收敛。

---

## 1. 全自动工作流（无手动选目录 / 无手动建任务）

```text
「数据上传」添加/刷新目录或对账/完成 OSS 上传
        │
        ├─▶ 1. 自动识别已上传 OSS 的条目（Uploaded == true）
        │      → 自动分配到「网盘上传」队列，并登记同任务目录下未上传条目为 ExcludePaths
        │
        ├─▶ 2. 零磁盘 I/O 快速缓存去重（绝不阻塞上传，不重复读盘算哈希）
        │      → 优先零 I/O 复用 upload_records.manifest_json 中已算好的 SHA-256
        │      → 校验本地 SQLite netdisk_file_hashes（已知重复项直接跳过，未知项立即放行由 file-sync 原生秒传）
        │
        └─▶ 3. 当前批次 OSS 上传队列全部结束（active == 0 && finalizing == 0 && queue == 0）
               → 若网盘未启动/未登录且开启自动托管，自动拉起 file-sync 并登录已保存活跃账号
               → 自动排除未传 OSS 条目与已命中去重条目，零等待立即交给 file-sync 单向备份（SDK 原生秒传）
               → （可选）自动切换至「网盘上传 → 自动队列与监控」实时查看进度
               → 同步 100% 完成后零 I/O 自动登记哈希/去重指纹至 netdisk_file_hashes
```

---

## 2. 模块架构与文件职责

```text
浏览器前端（web/）
  ├── index.html                   # 「网盘上传」自动队列与监控 + 紧凑设置弹框 (#netdiskSettingsDialog) + 数据上传顶栏快捷开关
  ├── css/netdisk.css              # 自动队列、哈希去重徽标、内嵌目标目录选择器与紧凑弹框样式
  ├── js/netdisk.js                # 懒加载工作区：自动分配队列（按状态筛选/哈希展示）、实时目录进度、历史记录
  ├── js/netdisk-settings.js       # 紧凑设置弹框控制器（账号登录 / 路径与接力+哈希去重 / 守护进程与高级）
  └── js/upload.js                 # 顶栏「传完自动传网盘」快捷开关 + 监听 SSE event: netdisk_handoff 自动切页与兜底提示
        │
        ▼ HTTP REST + SSE (/api/netdisk/* & /api/upload/events)
HTTP 路由层（internal/server/netdisk_api.go）
        │
        ▼
网盘核心引擎（internal/netdisk/）
  ├── assigned.go                  # 自动分配队列、单遍流式 SHA-256+MD5 计算、本地+云端双重哈希去重、自动提交与完成登记
  ├── manager.go                   # 统一编排：启动自动托管、OSS 批次接力入口、增量 ExcludePaths 更新、安全退出
  ├── daemon_manager.go            # 托管同平台 file-sync 二进制（低本地盘写入 + 纯上传低 I/O 参数）
  ├── daemon_client.go             # 本机 127.0.0.1 HTTP 客户端（显式禁用系统代理，含 Add/DelExcludePaths 与 4s 防 created 重唤醒）
  ├── wsclient.go                  # 零依赖 RFC 6455 WebSocket 订阅客户端（/ws 实时速率与活跃文件）
  ├── route_proxy.go               # 内置 127.0.0.1:0 HTTP/CONNECT 路由代理（公网 DNS 绕过 hosts vs 内网 Hosts 秒切）
  ├── cloud_client.go              # SiMiYun v8.3.0 直连 REST 客户端（RSA+AES 登录、HMAC-SHA1、NeedHash=1、EnsureSubdir）
  ├── hub.go                       # WebSocket 优先的纯内存实时聚合、SSE 广播与同步完成回调
  └── types.go                     # 协议结构体、自动分配队列结构与 FlexString 兼容枚举
        │
        ▼ SQLite 持久化（复用 mcap-time.db，共 5 张 netdisk_* 表）
持久化层（internal/statsdb/netdisk_store.go + store.go）
  ├── netdisk_settings             # 全局配置 JSON、AES-256-GCM 主密钥、SDK 凭据与安全退出续传点
  ├── netdisk_accounts             # 多网盘账号（密码与 SecretKey 密文存储，留空更新不覆盖）
  ├── netdisk_bookmarks            # 常用云端目录书签
  ├── netdisk_task_records         # 网盘上传历史任务记录
  └── netdisk_file_hashes          # 已上传主文件 SHA-256 + MD5 内容哈希去重库
```

---

## 3. 核心设计要点与防回归红线

1. **零手动建任务，所有配置收口紧凑弹框**
   - 「网盘上传」主视图不保留本地源目录浏览、云端目的目录多选及手动创建任务表单；主视图仅聚焦「自动队列与监控」与「历史记录」。
   - 所有网盘账号、默认上传目标路径（含弹框内嵌多空间云端目录选择器）、哈希去重开关、上传线路与守护进程控制统一收口在 `<dialog id="netdiskSettingsDialog">`（3 段微型导航，无独立设置 Tab）。

2. **上传优先 + 零 I/O 去重**
   - **绝不读盘算哈希阻塞上传**：`SyncAssignedEpisodes` 与 `StartAutoUploadAssigned` 仅执行零 I/O 缓存检查（OSS `upload_records` 已有 SHA-256 + 本地 `netdisk_file_hashes`），立即将待传目录交给 `file-sync` 守护进程上传，由 `file-sync` 原生 MD5 秒传兜底，避免重复读盘争抢 I/O。
   - **同任务目录与单条文件严格对齐 `manifest.go`**：`manifest_filter.go` 严格适配 `file-sync` 的底层分工——`ExcludePaths` 仅负责目录级排除（白名单仅放行待传/在途单条子目录，排除未传/已传/重复/含 `.qc_fail` 条目及 `yujian`/`temp`/隐藏/废目录），`FilterByNames` 严格遵循 `file-sync` `newIgnoreFileJudge` 正则编译规范（不含裸 `*` / `.*`，以 `(?i)[^/]*SYNC.mcap`、单后缀 `.tmp`/`.log`/`.qc_pass` 及精确文件名过滤 `*.SYNC.mcap`、非常规 `.mcap`、隐藏/临时文件与根目录非核心散落文件）；复用已有目录时通过 `AddExcludePaths`/`DelExcludePaths` + `/api/folder/setting` 增量更新后调用 `StartFolder` 补传。

3. **1G 内网 + 2G 公网自动带宽分流（PostgreSQL 分布式槽位）与登录优先 Hosts**
   - 守护进程流量经本机 `127.0.0.1:0` 路由代理转发：`public` 模式通过公共 UDP DNS（223.5.5.5 等）走 2G 公网出口，`hosts` 模式直连配置的内网 IP（默认 `10.200.100.61` / `10.200.100.200`）走 1G 内网出口并保持 TLS SNI，秒切无需重启守护进程。
   - **网盘登录、连通性测试与云端目录查询均优先走内网 Hosts（不可达自动回退，绝不走系统代理）**：守护进程全部登录初始化入口（手动登录、一键切号、启动自动登录、OSS 接力自动登录）在调用 `/api/init` 期间通过 `UploadRouteProxy.BeginPreferHostsForEndpoint` 对 Endpoint 域名（如 `disk.simiyun.cn`）优先走内网 Hosts（2.5s 短超时 + 30s 不可达负缓存，不可达自动回退公网直连，不影响 `oss.simiyun.cn` 数据面 1G/2G 分流）；`CloudClient` 密码登录、「测试连接」与云端目录浏览/新建同步优先走内网 Hosts（2.5s 超时 + 30s 负缓存 + 直连 DNS 回退）；全链路显式禁用系统代理，且托管启动 `file-sync` 时自动剥离 `HTTP_PROXY`/`HTTPS_PROXY`/`ALL_PROXY`/`NO_PROXY` 环境变量。
   - **默认 `auto` 自动分流（吃满 1G + 2G = 3G 总带宽，抗网卡满载抖动）**：借助云端 PostgreSQL `mcap_netdisk_route_leases` 表维护唯一的 1G 内网槽位（单 RTT CTE SQL、90s TTL、常规 15s 续租）。仅当本机**正在上传网盘**时才抢占 1G 内网槽位（前台开传限时 1.8s 不阻塞），第 1 台上传跑满 1G 内网，其余同时上传的机器自动分流走 2G 公网；持有有效租约期间若因 1G 网卡打满导致 PG 偶发慢/超时，本地宽限期（距过期 >12s）内继续保持 1G 内网不抖动并每 5s 加快续租；空闲、暂停或传完后立即释放槽位让其他正在上传的机器接管；PG 离线或禁用时 0ms 自动走 2G 公网。

4. **低本地盘写入、安全退出与优雅降级**
   - 托管 `file-sync` 默认附加 `-logtostderr`、限制并发遍历并关闭拉取轮询；安全退出按 `检查本地编辑锁 → 暂停活跃目录/队列 → 保存 resume_state → 排空分片 → /api/logout → StopGraceful → WAL 截断` 执行。
   - 未放置 `file-sync` 二进制时优雅降级，不阻塞 `mcap-time` 扫描、统计与 OSS 上传。

---

## 4. 网盘 SDK（`file-sync`）放置方式

发行版压缩包与客户端自更新**不包含 `file-sync` 二进制**。需手动将对应平台的 `file-sync` 放置到程序可探测的目录中（`DetectBinary()` 会依次检查 **`mcap-time` 可执行文件所在目录** 和 **当前工作目录**）：

| 平台 | 推荐最简放置路径 | 完整自动探测顺序（从高到低） |
| :--- | :--- | :--- |
| **Windows (amd64)** | 与 `mcap-time.exe` 同目录放置 `file-sync-windows-amd64.exe` | 1. `windows/file-sync-windows-amd64.exe`<br>2. `file-sync-windows-amd64.exe`<br>3. `file-sync-bundle/windows/file-sync-windows-amd64.exe`<br>4. `mcap-time-upload/file-sync-bundle/windows/file-sync-windows-amd64.exe`<br>5. `mcap-time-upload/file-sync-web/dist/file-sync-web-win-amd64/windows/file-sync-windows-amd64.exe`<br>6. `../file-sync-bundle/windows/file-sync-windows-amd64.exe` |
| **Linux (amd64)** | 与 `mcap-time` 同目录放置 `file-sync-linux-amd64`（需 `chmod +x`） | 1. `linux/file-sync-linux-amd64`<br>2. `file-sync-linux-amd64`<br>3. `file-sync-bundle/linux/file-sync-linux-amd64`<br>4. `mcap-time-upload/file-sync-bundle/linux/file-sync-linux-amd64`<br>5. `../file-sync-bundle/linux/file-sync-linux-amd64` |
| **Linux (arm64)** | 与 `mcap-time` 同目录放置 `file-sync-linux-arm64`（需 `chmod +x`） | 同上，文件名替换为 `file-sync-linux-arm64` |

- **命令行显式指定**：启动时传入 `-netdisk-daemon-bin <二进制路径>`（优先级高于自动探测）。
- **外部已运行进程**：若本机已有手动启动的 `file-sync` 监听在配置端口（Windows 默认 `23998`，Linux 默认 `63998`），程序直接连接复用，无需再次放置。
- **升级替换 SDK**：先在界面点击「安全退出」（或「网盘设置 → 安全退出 SDK」），替换本地 `file-sync` 文件后再启动 `mcap-time` 即可无缝续传。

---

## 5. 核心 HTTP 与 SSE 接口

| 方法与路径 | 说明 |
| :--- | :--- |
| `GET /api/netdisk/config` | 获取网盘全局配置（含自动接力、默认路径、哈希去重、Hosts 映射） |
| `POST /api/netdisk/config/daemon` | 保存守护进程、线路、自动接力与哈希去重配置 |
| `POST /api/netdisk/config/auto-upload` | 快捷切换「传完自动传网盘」开关与自动接力参数 |
| `POST /api/netdisk/assigned/start` | 对当前自动分配队列执行零 I/O 缓存去重并立即上传至设定路径 |
| `POST /api/netdisk/assigned/{pause\|resume}` | 一键暂停或恢复网盘同步目录上传 |
| `GET /api/netdisk/snapshot`、`GET /api/netdisk/events` | 实时快照与 SSE 推送（含 `snapshot`、`ws_event` 与实时卡顿诊断 `log` 流） |
| `GET /api/netdisk/logs`、`POST /api/netdisk/logs/clear` | 获取与清空网盘 WS 实时传输与卡住诊断日志缓冲 |
| `GET /api/upload/events` (`event: netdisk_handoff`) | OSS 整批完成后推送网盘自动接力结果，驱动前端自动切页或兜底提示 |
| `GET/POST/DELETE /api/netdisk/accounts`、`POST /api/netdisk/accounts/activate` | 多账号加密保存、删除与一键切号 |
| `POST /api/netdisk/auth/{init\|test\|logout}` | 守护进程登录初始化、内联连通性测试与注销 |
| `POST /api/netdisk/settings/{upload-route\|speed-limit\|concurrent-limit}` | 线路热切换、限速与并发控制 |
| `POST /api/netdisk/daemon/{start\|stop\|restart\|clean-logs\|safe-exit}`、`GET /api/netdisk/daemon/logs` | 守护进程生命周期与日志管理 |
| `GET /api/netdisk/cloud/fs`、`POST /api/netdisk/cloud/mkdir` | 供设置弹框内嵌目标目录选择器浏览/新建多空间云端目录 |
| `POST /api/netdisk/folders/{start\|stop\|delete}`、`GET /api/netdisk/folders/exceptions` | 实时同步目录的暂停、恢复、移除与异常查询 |
| `GET/DELETE /api/netdisk/records/tasks`、`GET /api/netdisk/records/tasks/export` | SQLite 历史任务查询、删除与 CSV 导出 |

---

## 6. 后续可改进方向（Roadmap）

- [ ] **目录异常详情弹框**：在同步目录卡片出现 `FailTaskCount > 0` 时，直接点击查看 `/api/netdisk/folders/exceptions` 返回的文件级错误明细。
- [ ] **哈希库管理视图**：在设置弹框高级区支持按任务或时间检索/清理 `netdisk_file_hashes`（例如云端人工删除某文件后允许强制重新上传）。
- [ ] **整包辅助文件变更检测**：当前以主 `*FIN.mcap` 内容哈希作为去重核心指纹，后续若需感知 `meta.json` / `qc_record.json` 单独修改，可扩展为复合清单哈希。
