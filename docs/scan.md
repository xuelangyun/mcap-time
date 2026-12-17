# 目录扫描、MCAP 解析与在线视频播放

本文档描述 `mcap-time` 的「目录扫描」功能模块（后端对应 [discover.go](../internal/scanner/discover.go)、[scanner.go](../internal/scanner/scanner.go)、[reader.go](../internal/mcap/reader.go)、[video.go](../internal/server/video.go)、[mp4mux.go](../internal/server/mp4mux.go)，前端对应 [scan.js](../web/js/scan.js)、[video.js](../web/js/video.js)、[directory-browser.js](../web/js/app/directory-browser.js)）。

该模块对采集目录**严格保持只读**（仅当用户在界面显式确认「删除」时才调用安全边界删除）。

---

## 1. 目录展开与 `yujian` 强制忽略

`scanner.DiscoverScanTargets(rawPaths, autoIncludeFail)` 支持传入多个盘符路径，按目录层级自动展开：

| 用户选择的路径形态 | 识别结果与展开策略 | 来源桶 (`source_bucket`) |
| --- | --- | --- |
| 父目录（如 `E:\rosbagdata`，其下含 `data_original` 或 `fail_data`） | 展开存在的 `data_original`；当 `autoIncludeFail=true` 或不存在 `data_original` 时同步展开 `fail_data` | `data_original` / `fail_data` |
| 明确选中 `data_original` 或其下级任务/数据目录 | 添加目标目录；当 `autoIncludeFail=true` 时自动联动添加同级 `fail_data`（或对应同级目录） | `data_original` + 联动 `fail_data` |
| 明确选中 `fail_data` 或其下级目录 | 仅扫描 `fail_data` | `fail_data` |
| 其他自定义目录 | 直接按自定义目录扫描 | `custom` |

### 无关目录屏蔽规则

- 路径名包含任意路径段 `yujian`（不区分大小写，包含直接传入 `yujian` 路径、`data_original\yujian`、`fail_data\yujian` 及任意子目录）时，`DiscoverScanTargets` 与 `Scan` / `inspectDir` **一律跳过不处理**。
- 路径去重：Windows 下路径键按小写归一化，防止同一路径多次添加重复统计。

---

## 2. 多层级目录自动识别

扫描引擎支持三层目录结构的自适应识别（`scanner.go`）：

- **`root`（合集根目录层）**：如 `data_original/` 或 `fail_data/`，内部包含若干任务分组目录，分组下再包含单条数据目录。
- **`batch`（任务分组层）**：如 `PRT-584_site_006_op11/`，直接包含单条采集数据目录。
- **`item`（单条数据目录层）**：如 `20261216_090552_324_<uuid>/`，目录内直接存放 `*.FIN.mcap`、`*.SYNC.mcap` 及质检元数据文件。

### 单条数据扫描状态枚举

| 状态码 | 含义 | 处理逻辑 |
| --- | --- | --- |
| `ok` | 正常 | 仅存在 1 个 `*FIN.mcap` 且解析出至少 1 个视频 Topic |
| `missing_fin` | 缺失 `FIN.mcap` | 目录内未匹配到任何 `*FIN.mcap` |
| `multi_fin` | 存在多个 `FIN.mcap` | 解析所有 `FIN.mcap`，累计文件大小与全局/分 Topic 时长并提示异常 |
| `invalid_mcap` | MCAP 损坏或缺少 Summary | 魔数校验失败、Footer 越界或无 Summary 索引段 |
| `no_video_topic` | 无视频 Topic | MCAP 全局可解析但未发现任何视频/图像流 Topic |

---

## 3. 高速 MCAP 解析引擎与缓存复用

### 3.1 Footer / Summary / MessageIndex 零解压读取

`internal/mcap/reader.go` 不解压任何消息数据块（Chunk Body），仅按偏移读取文件索引，实现单个 `2~3 GiB` MCAP 文件的毫秒级解析：

1. **校验魔数与 Footer**：读取文件头 8 字节与末尾 37 字节（`opFooter = 0x02` 29 字节 + 尾 8 字节 `\x89MCAP0\r\n`），获取 `summaryStart` 偏移；限制 `maxSummarySize = 512 MiB` 防止损坏文件触发 OOM。
2. **解析 Summary 区**：读取 `Schema (0x03)`、`Channel (0x04)`、`Statistics (0x0B)` 与 `ChunkIndex (0x08)`。
3. **筛选视频通道与按偏移排序读取 `MessageIndex (0x07)`**：
   - 从 `ChunkIndex` 提取每个视频通道所在的 `MessageIndex` 偏移，生成 `offsetTask` 并按文件字节偏移升序排序后顺序批量读盘（显著降低磁盘随机寻道，单个 `MessageIndex` 上限 `maxMsgIdxSize = 64 MiB`）。
   - 为每个视频 Topic 统计精确的 `FirstFrameNS`（首帧时间戳）、`EndFrameNS`（尾帧时间戳）、`DurationNS = EndFrameNS - FirstFrameNS` 与 `FrameCount`（帧数）。

### 3.2 主视频 Topic 自动选择优先级

`pickDefaultTopic(topics)` 按以下优先级选定统计及默认播放的主视频 Topic：

1. Topic 名同时包含 `/cam_head_f/` 与 `/video`（如 `/cam_head_f/stereo_color_l/video`，多目时按字典序取第一个）
2. Topic 名包含 `/video`
3. Topic 名包含 `video`
4. 以上均不匹配时，取第一个视频 Topic

> 说明：人员时长统计与 Excel 导出严格以该主视频 Topic 的 `PrimaryDurationNS` 作为唯一统计口径，前端扫描页不再提供手动切换统计口径的下拉控件。

### 3.3 SQLite 特征缓存加速

当同一 `episode_id` 重复扫描时，扫描器通过 `LookupMcapCache` 比对数据库记录的：

- `primary_fin_file`（主 `FIN.mcap` 文件名）
- `fin_file_size`（字节数）
- `fin_mtime_ns`（Unix 纳秒修改时间）

三者完全一致且 `scan_status == "ok"` 时，直接复用 `episodes` + `episode_video_topics` 中的 MCAP 解析结果，跳过大文件读盘；同时每次仍会重新解析轻量级质检标记与元数据（`.qc_pass`/`.qc_fail`/`qc_record.json`/`meta.json`/`.qc_upload.json`）。

---

## 4. 在线视频探测与 MP4 / MJPEG 播放

前端点击单条数据的视频播放后，[video.go](../internal/server/video.go) 与 [mp4mux.go](../internal/server/mp4mux.go) 提供零额外外部工具依赖的播放能力：

1. **格式探测（`GET /api/video/probe`）**：识别通道 Schema 与编码格式（`h264` / `h265` / `jpeg` / `png` / `webp`），同时探测本机是否存在 `ffmpeg`（`ffmpegAvailable`）。
2. **H.264 / H.265 封装为碎片化/标准 MP4**：
   - 解析 SPS/VPS 提取宽高与 Profile/Level（时间刻度 `mp4Timescale = 90000`，相邻帧异常间隔超过 `2.0s` 时按中位帧距兜底）。
   - 使用固定 4 条 / `128 MiB` 上限的 `mp4LRUCache`（按 `filePath + modNano + fileSize + topic + transcode` 缓存）。
   - 当浏览器不支持硬解 H.265 时，前端 [video.js](../web/js/video.js) 自动探测播放异常并请求 `transcode=h264`（若本机存在 `ffmpeg` 则即时转码为 H.264 MP4 回放），弹窗关闭时主动取消在途探测请求并释放媒体 Blob URL。
3. **图像流回放**：对于 MJPEG / PNG / WebP 帧流，直接以 Multipart MJPEG 流模式推送至前端展示。

---

## 5. 扫描与解析流程图

```mermaid
flowchart TD
    InPath["用户输入多路径 + autoIncludeFail 开关"] --> Discover["DiscoverScanTargets 自动展开"]
    Discover --> CheckIg{"路径段包含 yujian?"}
    CheckIg -->|"是"| Skip["跳过不处理"]
    CheckIg -->|"否"| DetectLevel["识别 root / batch / item 层级"]

    DetectLevel --> Inspect["遍历单条目录 item"]
    Inspect --> FinCheck{"统计 *FIN.mcap 数量"}
    FinCheck -->|"0"| MissingFin["状态: missing_fin"]
    FinCheck -->|">= 1"| CacheCheck{"LookupMcapCache 命中文件名+大小+mtime?"}

    CacheCheck -->|"命中"| UseCache["复用 SQLite 已解析 Topic 与全局时长"]
    CacheCheck -->|"未命中"| ParseMcap["读 Footer 与 Summary, 按偏移顺序读 MessageIndex"]
    ParseMcap --> PickPrimary["pickDefaultTopic 选定主视频 Topic"]

    UseCache --> ParseQC["只读解析 qc_record / meta / .qc_upload / .qc_pass"]
    PickPrimary --> ParseQC
    ParseQC --> MatchOp["匹配 人员.txt / 库内排班 -> 后缀 -> 未分配"]
    MatchOp --> SaveDB["开启同步入库时批量 Upsert 到 SQLite"]
```
