# 离线开发测试样例与实测数据基准

本文档记录基于真实样本数据集（`E:\rosbagdata\data_original`）与实时上传接口状态观测得到的**严格脱敏格式规范、体量基准与合成测试构造指南**，用于确保开发者及 AI 代理在**无实盘物理数据时**也能准确开展编码、统计口径核对与单元测试编写。

> 安全说明：本文档中所有真实供应商名、账号名、设备序列号（SN）、Token、OSS AccessKey/Secret 与内部 UUID 均已替换为匿名占位符，仅保留真实的字段结构、枚举值与数值量纲。

---

## 1. 真实批次体量与构成基准

### 1.1 批次宏观规模（来自 304 条 `data_original` 实测汇总）

| 指标 | 实测数值 | 说明 |
| --- | --- | --- |
| 有效条目总数 | `304` 条 | 全部处于 `pass` 状态（`fail_data = 0`、`pending = 0`、初始 `.qc_upload.json = 0`） |
| 任务目录分布 | `4` 个任务目录 | `PRT-584_site_006_op11`（129 条）、`PRT-586_site_006_op01`（92 条）、`PRT-586_site_006_op11`（24 条）、`PRT-601_site_006_op01`（59 条） |
| 合格累计视频时长 | `20,187.6109 秒`（约 `5.61 小时`） | 单条平均采集时长约 `66.4 秒` |
| 批次上传总字节 | `627,670,271,984 B`（约 `584.56 GiB`） | 单包平均约 `1.92 ~ 3.93 GiB`；文件槽位上限 `fileSlotLimit = 8`（`Concurrency = 4`） |

### 1.2 单条数据目录典型文件清单（共 7 个文件）

典型单条路径格式：`<root>/data_original/PRT-584_site_006_op11/20261216_090552_324_<uuid32>/`

| 文件名 | 典型大小范围 | 是否上传至 OSS | 说明 |
| --- | --- | --- | --- |
| `.qc_pass` | `0 B`（严格空文件） | 否（以 `.` 开头跳过） | 质检合格标记文件 |
| `meta.before-qc.json` | 约 `26 KiB`（如 `26,177 B`） | **否**（Manifest 强制排除） | 首次质检篡改前留存的原始 `meta.json` 快照 |
| `meta.json` | 约 `31 KiB`（如 `31,260 B`） | 是 | 采集与质检后的全量设备/任务元数据 |
| `metadata.yaml` | 约 `11 KiB`（如 `10,882 B`） | 是 | ROS/MCAP 录制辅助描述文件 |
| `qc_record.json` | 约 `1 KiB`（如 `1,018 B`） | 是 | 质检与自动验收审计记录，含起止时间与账号 |
| `<id>.FIN.mcap` | `2.00 ~ 2.84 GiB` | 是（触发自适应分片） | 唯一主录制 MCAP 文件（如 `2,002,808,449 B`、`2,316,948,094 B`、`2,842,361,699 B`） |
| `<id>.SYNC.mcap` | `0.95 ~ 1.38 GiB` | **否**（仅上传 `*FIN.mcap`，排除其他 `.mcap`） | 同步辅助 MCAP 文件（如 `945,191,049 B`、`1,105,229,540 B`、`1,379,807,723 B`） |

> 常见单包累计总大小：`2,948,068,835 B`（约 `2.75 GiB`）、`3,422,246,971 B`（约 `3.19 GiB`）、`4,222,238,763 B`（约 `3.93 GiB`）。

### 1.3 单条精确时长与多路视频 Topic 实测对比

以样本 `20261216_090552_324_<uuid32>`（`81,432` 条总消息）为例，其 MCAP 全局采集时长与 4 路压缩视频流（Schema 为 `galbot.sensor_proto.CompressedImage`）存在毫秒级合理差异：

| 维度 / Topic 名 | 帧数 / 消息数 | 首帧 / 起始时间 (ns) | 尾帧 / 结束时间 (ns) | 时长 (s) | 是否为主统计口径 |
| --- | --- | --- | --- | --- | --- |
| **MCAP 全局消息范围** | `81,432` 消息 | `1797383152329218650` | `1797383217435395875` | `65.106177225 s` | 仅当无扫描视频流时作上传兜底 |
| `/cam_arm_l/color/video` | `1,962` 帧（~30.14 Hz） | `1797383152356232997` | `1797383217408108661` | `65.051875664 s` | 否 |
| `/cam_arm_r/color/video` | `1,964` 帧（~30.17 Hz） | `1797383152344426540` | `1797383217427162479` | `65.082735939 s` | 否 |
| `/cam_head_f/stereo_color_l/video` | `1,957` 帧（~30.06 Hz） | `1797383152344603698` | `1797383217407916664` | `65.063312966 s` | **是（默认首选 `/cam_head_f/`+`/video`）** |
| `/cam_head_f/stereo_color_r/video` | `1,957` 帧（~30.06 Hz） | `1797383152344582719` | `1797383217408151979` | `65.063569260 s` | 否 |

---

## 2. 核心文件脱敏格式样例

### 2.1 `人员.txt`（排班文件）

```text
# 空格或逗号分隔时间段；不带日期表示默认排班
op11:8:00-15:00
op01:15:00-22:00
2026-12-16 op02 22:00-02:00
```

> 说明：排班规则同时支持空白分隔（`op11 8:00-15:00`）与中英文冒号分隔（`op11:8:00-15:00`）。

### 2.2 `qc_record.json`

```json
{
  "schema_version": 2,
  "episode_uuid": "20261216_090552_324_00000000000000000000000000000001",
  "status": "pass",
  "acceptance_method": "automatic",
  "updated_at": "2026-12-16T01:08:12.345Z",
  "inspection_started_at": "2026-12-16T01:08:10.000Z",
  "inspection_ended_at": "2026-12-16T01:08:12.345Z",
  "task_id": "PRT-584",
  "incomplete_fields": [],
  "selected_items": ["item_cup"],
  "start_time_unix": "1797383152.329218650",
  "end_time_unix": "1797383217.435395875",
  "start_time_ns": "1797383152329218650",
  "end_time_ns": "1797383217435395875",
  "duration_seconds": 65.106177225,
  "timing_source": "statistics",
  "inspector": {
    "id": "<inspector_user_id>",
    "username": "<inspector_username>",
    "supplier": "<supplier_name>"
  },
  "collector": {
    "id": "<collector_user_id>",
    "username": "<collector_username>",
    "supplier": "<supplier_name>"
  }
}
```

### 2.3 `meta.json` 关键字段样例（已精简脱敏）

```json
{
  "episode-uuid": "20261216_090552_324_00000000000000000000000000000001",
  "task-id": "PRT-584",
  "task-name": "<task_name>",
  "task_instruction": "<task_instruction>",
  "task_variation": "normal",
  "environment-id": "site_006",
  "scene_name": "kitchen_01",
  "operator-id": "op11",
  "source_recording_id": "rec_sample_001",
  "device-sn": "<DEVICE_SN_PLACEHOLDER>",
  "robot-id": "<ROBOT_ID_PLACEHOLDER>",
  "robot-model": "G1",
  "device-kit-id": "<KIT_ID_PLACEHOLDER>",
  "software-baseline": "v2.4.0",
  "sop-version": "sop_v1",
  "task-list-version": "tl_v3",
  "city": "<CITY>",
  "state-province": "<PROVINCE>",
  "country": "CN",
  "collection_items": [{"name": "cup", "count": 1}],
  "versions": {"recorder": "1.0.0"},
  "collector": {
    "id": "<collector_user_id>",
    "username": "<collector_username>",
    "supplier": "<supplier_name>"
  }
}
```

### 2.4 `.qc_upload.json`（上传完成回执）

```json
{
  "status": "complete",
  "uploadId": "up_sample_001",
  "prefix": "<supplier_abbr>/PRT-584_site_006_op11/20261216_090552_324_00000000000000000000000000000001/",
  "completedAt": "2026-12-17T04:00:00.000Z",
  "identity": {
    "finalFile": "20261216_090552_324_00000000000000000000000000000001.FIN.mcap",
    "size": 2002808449,
    "mtimeMs": 1765847152000,
    "recordSha256": "<sha256_of_qc_record_json_or_null>"
  }
}
```

---

## 3. 云端与本地状态接口脱敏样例

### 3.1 `GET /api/policy` 响应基准

```json
{
  "locked": false,
  "requiredVersion": "1.2.18",
  "latestVersion": "1.2.18",
  "leaseSeconds": 25,
  "automaticAcceptance": true,
  "suppliers": [
    {"name": "<supplier_name_1>", "abbr": "<supplier_abbr_1>"},
    {"name": "<supplier_name_2>", "abbr": "<supplier_abbr_2>"},
    {"name": "<supplier_name_3>", "abbr": "<supplier_abbr_3>"}
  ]
}
```

### 3.2 `POST /api/uploads/authorize` 两种有效凭据响应

1. **临时 STS 模式**（`securityToken` 非空）：

```json
{
  "status": "authorized",
  "uploadId": "up_sample_sts",
  "bucket": "prt-embodied-data",
  "region": "cn-beijing",
  "endpoint": "oss-cn-beijing.aliyuncs.com",
  "prefix": "<supplier_abbr>/PRT-584_site_006_op11/20261216_090552_324_00000000000000000000000000000001/",
  "credentials": {
    "accessKeyId": "<STS_ACCESS_KEY_ID>",
    "accessKeySecret": "<STS_ACCESS_KEY_SECRET>",
    "securityToken": "<STS_SECURITY_TOKEN>"
  }
}
```

2. **RAM 子账号 AK/SK 模式**（`securityToken` 为空字符串 `""` 或省略，`mcap-time` 同样兼容下发、保存至 `upload_sts_credentials` 并构造 `StaticCredentialsProvider` 进行 OSS 上传）：

```json
{
  "status": "authorized",
  "uploadId": "up_sample_ak",
  "bucket": "prt-embodied-data",
  "region": "cn-beijing",
  "endpoint": "oss-cn-beijing.aliyuncs.com",
  "prefix": "<supplier_abbr>/PRT-584_site_006_op11/20261216_090552_324_00000000000000000000000000000001/",
  "credentials": {
    "accessKeyId": "<SUB_ACCOUNT_AK>",
    "accessKeySecret": "<SUB_ACCOUNT_SK>",
    "securityToken": ""
  }
}
```

### 3.3 `GET /api/upload/state` 返回核心结构体（脱敏节选）

```json
{
  "cloud": {
    "apiUrl": "http://8.141.26.175",
    "configured": true,
    "online": true,
    "loggedIn": true,
    "locked": false,
    "session": {
      "id": "<user_id>",
      "username": "<username>",
      "supplier": "<supplier_name>",
      "supplierAbbr": "<supplier_abbr>"
    },
    "policy": {
      "requiredVersion": "1.2.18",
      "latestVersion": "1.2.18",
      "leaseSeconds": 25,
      "automaticAcceptance": true
    },
    "tasksCount": 154,
    "itemsCount": 0
  },
  "settings": {
    "apiUrl": "http://8.141.26.175",
    "clientVersion": "1.2.18",
    "useInternalEndpoint": false,
    "concurrency": 4,
    "netWaitMinutes": 30
  },
  "ossConfig": {
    "loggedIn": true,
    "bucket": "prt-embodied-data",
    "region": "cn-beijing",
    "effectiveEndpoint": "oss-cn-beijing.aliyuncs.com",
    "concurrency": 4,
    "multipartThresholdBytes": 16777216
  },
  "summary": {
    "totalCount": 304,
    "passCount": 304,
    "failCount": 0,
    "pendingCount": 0,
    "uploadedCount": 0,
    "passDurationSeconds": 20187.610932512,
    "totalBatchBytes": 627670271984,
    "fileSlotLimit": 8
  }
}
```

---

## 4. 无实盘数据时的离线开发与单测构造指南

当开发环境不存在 `E:\rosbagdata` 时，按如下方法在临时目录 `t.TempDir()` 中构造全覆盖测试夹具：

1. **构造可高速解析的最小有效 `*FIN.mcap`**：
   - 使用 [recovery_test.go](../internal/uploader/recovery_test.go) 中的 `buildMinimalMCAPWithStats(startNS, endNS)`：写入头 8 字节魔数 -> `Summary` 区（`opStatistics = 11`，46 字节 payload 写入 `messageCount`、`startNS`、`endNS`） -> `Footer`（`opFooter = 2`，20 字节 payload 指回 `summaryStart`）-> 尾 8 字节魔数。
   - 如需验证多视频 Topic 主通道挑选逻辑，参考 [reader_test.go](../internal/mcap/reader_test.go) 写入 `Schema` + `Channel` + `Chunk` + `ChunkIndex` + `MessageIndex` 记录，验证 `/cam_head_f/stereo_color_l/video` 优先级高于 `/cam_arm_l/color/video`。
2. **验证排班与 `yujian` 边界**：
   - 在临时目录建立 `data_original/PRT-584_site_006_op11/20261216_090552_324_testep/`、`data_original/yujian/...` 与 `fail_data/yujian/...`，验证扫描、排班（含 `22:00-02:00` 跨午夜与 `schedule_warning` 未覆盖告警）及 `yujian` 强制过滤。
3. **验证端到端上传、SQLite 入库与 Mock Cloud/OSS**：
   - 使用 `httptest.NewServer` 搭建 Mock 云端服务（`/api/policy` 返回 `1.2.18`、`leaseSeconds=30`）与 `newMockOSSServer()` 模拟 OSS（验证 `PutObject` / `CreateMultipartUpload` / `UploadPart` / `CompleteMultipartUpload` / `HeadObject` 含 `x-oss-meta-sha256`）。
   - 向 `uploader.NewManager` 传入临时 `statsdb.Open(...)` 实例与 `OnActualUploadCompleted`，断言上传完成后：① `upload_records` 保存全量 JSON；② `episodes` 实时新增入库且已扫描条目保留 `primary_duration_ns`；③ `stateDir` 下不生成除 `checkpoints/` 外的杂项状态文件。
