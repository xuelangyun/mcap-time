package qcmeta

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	// 质检状态常量
	QCStatusPass    = "pass"    // 合格
	QCStatusFail    = "fail"    // 不合格
	QCStatusPending = "pending" // 待质检

	// 磁盘标记及元数据文件名常量
	PassMarkerFile    = ".qc_pass"
	FailMarkerFile    = ".qc_fail"
	UploadReceiptFile = ".qc_upload.json"
	QCRecordFile      = "qc_record.json"
	MetaJSONFile      = "meta.json"
	MetaBeforeQCFile  = "meta.before-qc.json"
	MetadataYAMLFile  = "metadata.yaml"
)

var (
	reEpisodeTimestamp = regexp.MustCompile(`^(\d{4})(\d{2})(\d{2})_(\d{2})(\d{2})(\d{2})(?:_(\d{3}))?(?:$|_)`)
	reTaskPRT          = regexp.MustCompile(`(?i)(?:^|[^a-z0-9])(PRT)[_-]*(\d+)(?:$|[^0-9])`)
	reSiteCode         = regexp.MustCompile(`(?i)(?:^|[^a-z0-9])(site|siet)[_-]*(\d+)(?:$|[^a-z0-9])`)
	reTrailingOperator = regexp.MustCompile(`(?i)(?:^|[_-])((?:op|operator|collector)[_-]*\d+)$`)
)

// AccountInfo 描述质检员或采集员账号信息
type AccountInfo struct {
	ID       string `json:"id"`       // 账号唯一标识
	Username string `json:"username"` // 用户名
	Supplier string `json:"supplier"` // 所属供应商
}

// EpisodeQCInfo 描述单条数据目录的质检状态、元数据与上传回执完整快照
type EpisodeQCInfo struct {
	QCStatus                string  `json:"qcStatus"`                // 最终判定的质检状态（pass/fail/pending）
	QCStatusSource          string  `json:"qcStatusSource"`          // 状态来源（fail_dir/.qc_fail/.qc_pass/qc_record/default_pending）
	HasPassMarker           bool    `json:"hasPassMarker"`           // 是否存在 .qc_pass
	HasFailMarker           bool    `json:"hasFailMarker"`           // 是否存在 .qc_fail
	MarkerWarning           string  `json:"markerWarning"`           // 标记文件异常告警（如非空或类型异常）
	HasQCRecord             bool    `json:"hasQcRecord"`             // 是否存在 qc_record.json
	HasMetaJSON             bool    `json:"hasMetaJson"`             // 是否存在 meta.json
	HasMetaBeforeQC         bool    `json:"hasMetaBeforeQc"`         // 是否存在 meta.before-qc.json
	HasMetadataYAML         bool    `json:"hasMetadataYaml"`         // 是否存在 metadata.yaml
	HasUploadReceipt        bool    `json:"hasUploadReceipt"`        // 是否存在 .qc_upload.json
	Uploaded                bool    `json:"uploaded"`                // 是否已上传完成
	InspectorID             string  `json:"inspectorId"`             // 质检员 ID
	InspectorUsername       string  `json:"inspectorUsername"`       // 质检员账号名
	InspectorSupplier       string  `json:"inspectorSupplier"`       // 质检员所属供应商
	CollectorID             string  `json:"collectorId"`             // meta/qc_record 中的采集账号 ID
	CollectorUsername       string  `json:"collectorUsername"`       // meta/qc_record 中的采集账号名
	CollectorSupplier       string  `json:"collectorSupplier"`       // meta/qc_record 中的采集供应商
	InspectionStartedAt     string  `json:"inspectionStartedAt"`     // 质检开始时间 ISO8601
	InspectionUpdatedAt     string  `json:"inspectionUpdatedAt"`     // 质检更新时间 ISO8601
	InspectionEndedAt       string  `json:"inspectionEndedAt"`       // 质检结束时间 ISO8601
	QCStartTimeUnix         string  `json:"qcStartTimeUnix"`         // qc_record 中的 Unix 秒字符串
	QCEndTimeUnix           string  `json:"qcEndTimeUnix"`           // qc_record 中的 Unix 结束秒字符串
	QCStartTimeNS           string  `json:"qcStartTimeNs"`           // qc_record 中的纳秒起点
	QCEndTimeNS             string  `json:"qcEndTimeNs"`             // qc_record 中的纳秒终点
	QCDurationSeconds       float64 `json:"qcDurationSeconds"`       // qc_record 中记录的采集时长（秒）
	QCTimingSource          string  `json:"qcTimingSource"`          // qc_record 中记录的时间来源
	QCIncompleteFieldsJSON  string  `json:"qcIncompleteFieldsJson"`  // 未填完整字段 JSON
	QCSelectedItemsJSON     string  `json:"qcSelectedItemsJson"`     // 质检选定物品 JSON
	QCRecordRaw             string  `json:"qcRecordRaw"`             // qc_record.json 原始文本
	TaskID                  string  `json:"taskId"`                  // 元数据中的标准任务编号（如 PRT-544）
	TaskName                string  `json:"taskName"`                // 任务名称
	TaskInstruction         string  `json:"taskInstruction"`         // 任务操作指引
	TaskVariation           string  `json:"taskVariation"`           // 任务变体描述
	EnvironmentID           string  `json:"environmentId"`           // 站点/环境 ID
	SceneName               string  `json:"sceneName"`               // 场景名称
	MetaOperatorID          string  `json:"metaOperatorId"`          // meta.json 中的 operator-id
	SourceRecordingID       string  `json:"sourceRecordingId"`       // 源录制 ID
	DeviceSN                string  `json:"deviceSn"`                // 设备序列号
	RobotID                 string  `json:"robotId"`                 // 机器人 ID
	RobotModel              string  `json:"robotModel"`              // 机器人型号
	DeviceKitID             string  `json:"deviceKitId"`             // 设备套件 ID
	SoftwareBaseline        string  `json:"softwareBaseline"`        // 软件基线版本
	SOPVersion              string  `json:"sopVersion"`              // SOP 版本
	TaskListVersion         string  `json:"taskListVersion"`         // 任务清单版本
	City                    string  `json:"city"`                    // 城市
	StateProvince           string  `json:"stateProvince"`           // 省份
	Country                 string  `json:"country"`                 // 国家
	CollectionItemsJSON     string  `json:"collectionItemsJson"`     // 采集物品列表 JSON
	VersionsJSON            string  `json:"versionsJson"`            // 工具版本信息 JSON
	MetaJSONRaw             string  `json:"metaJsonRaw"`             // meta.json 原始文本
	UploadStatus            string  `json:"uploadStatus"`            // 上传状态
	UploadID                string  `json:"uploadId"`                // 云端 uploadId
	UploadPrefix            string  `json:"uploadPrefix"`            // OSS 上传前缀
	UploadCompletedAt       string  `json:"uploadCompletedAt"`       // 上传完成时间 ISO8601
	UploadFinalFile         string  `json:"uploadFinalFile"`         // 回执记录的主 FIN 文件名
	UploadFinalSize         int64   `json:"uploadFinalSize"`         // 回执记录的 FIN 文件大小
	UploadRecordSHA256      string  `json:"uploadRecordSha256"`      // 回执记录的 qc_record.json SHA256
	UploadReceiptRaw        string  `json:"uploadReceiptRaw"`        // .qc_upload.json 原始文本
	MetadataParseError      string  `json:"metadataParseError"`      // 元数据文件解析异常说明
}

// ParsedOperateTime 描述单条数据的操作时间解析结果
type ParsedOperateTime struct {
	OperateTime  string // 本地时间字符串（2006-01-02 15:04:05.000）
	OperateUnixNS int64  // Unix 纳秒时间戳
	OperateDate  string // 操作日期（2006-01-02）
	SecondOfDay  int    // 当天第几秒（0..86399）
	TimeSource   string // 时间来源（folder_name/mcap_first_frame/mcap_global_start/qc_record/unknown）
	Valid        bool   // 是否成功解析出操作时间
}

// TaskDirInfo 描述任务目录名提取出的结构化字段
type TaskDirInfo struct {
	TaskCode       string // 提取的标准任务号（如 PRT-544）
	SiteCode       string // 提取的站点号（如 site_001）
	OperatorSuffix string // 提取的末尾人员编号（如 op02）
}

type rawQCRecord struct {
	SchemaVersion             string          `json:"schema_version"`
	EpisodeUUID               string          `json:"episode_uuid"`
	Status                    string          `json:"status"`
	InspectionStartedAt       string          `json:"inspection_started_at"`
	InspectionUpdatedAt       string          `json:"inspection_updated_at"`
	InspectionEndedAt         string          `json:"inspection_ended_at"`
	StartTimeUnix             json.RawMessage `json:"start_time_unix"`
	EndTimeUnix               json.RawMessage `json:"end_time_unix"`
	StartTimeNS               json.RawMessage `json:"start_time_ns"`
	EndTimeNS                 json.RawMessage `json:"end_time_ns"`
	CollectionDurationSeconds float64         `json:"collection_duration_seconds"`
	TimingSource              string          `json:"timing_source"`
	IncompleteFields          json.RawMessage `json:"incomplete_fields"`
	Inspector                 *AccountInfo    `json:"inspector"`
	Collector                 *AccountInfo    `json:"collector"`
	TaskID                    string          `json:"task_id"`
	SelectedItems             json.RawMessage `json:"selected_items"`
	SourceRecordingID         string          `json:"source_recording_id"`
}

type rawMetaJSON struct {
	DeviceSN          string          `json:"device_sn"`
	RobotID           string          `json:"robot-id"`
	RobotModel        string          `json:"robot_model"`
	DeviceKitID       string          `json:"device_kit_id"`
	SoftwareBaseline  string          `json:"software_baseline"`
	SOPVersion        string          `json:"sop_version"`
	TaskListVersion   string          `json:"task_list_version"`
	City              string          `json:"city"`
	StateProvince     string          `json:"state_province"`
	Country           string          `json:"country"`
	TaskID            string          `json:"task-id"`
	TaskName          string          `json:"task_name"`
	TaskInstruction   string          `json:"task_instruction"`
	TaskVariation     string          `json:"task_variation"`
	EnvironmentID     string          `json:"environment-id"`
	SceneName         string          `json:"scene_name"`
	OperatorID        string          `json:"operator-id"`
	SourceRecordingID string          `json:"source_recording_id"`
	Collector         *AccountInfo    `json:"collector"`
	CollectionItems   json.RawMessage `json:"collection_items"`
	Versions          json.RawMessage `json:"versions"`
}

type rawUploadReceipt struct {
	Status      string `json:"status"`
	UploadID    string `json:"uploadId"`
	Prefix      string `json:"prefix"`
	CompletedAt string `json:"completedAt"`
	Identity    *struct {
		FinalFile    string `json:"finalFile"`
		Size         int64  `json:"size"`
		RecordSHA256 string `json:"recordSha256"`
	} `json:"identity"`
}

// DirFilePresence 记录单次 ReadDir 中已观测到的质检/元数据文件存在性，避免后续对不存在的文件盲查 Stat/Open
type DirFilePresence struct {
	HasPassMarker    bool
	PassMarkerInfo   os.FileInfo // 可选：ReadDir 阶段已获取的 .qc_pass 文件元信息，避免重复 Lstat
	HasFailMarker    bool
	FailMarkerInfo   os.FileInfo // 可选：ReadDir 阶段已获取的 .qc_fail 文件元信息，避免重复 Lstat
	HasMetaBeforeQC  bool
	HasMetadataYAML  bool
	HasQCRecord      bool
	HasMetaJSON      bool
	HasUploadReceipt bool
}

// InspectEpisodeDir 读取单条数据目录内的质检标记、质检记录、元数据与上传回执
func InspectEpisodeDir(dirPath string, isInFailDir bool) EpisodeQCInfo {
	return InspectEpisodeDirWithPresence(dirPath, isInFailDir, nil)
}

// InspectEpisodeDirWithPresence 读取单条数据目录内的质检标记、质检记录、元数据与上传回执；
// 当 present 非空时，跳过目录枚举阶段已确认不存在的文件，避免多余 Stat/Open 系统调用。
func InspectEpisodeDirWithPresence(dirPath string, isInFailDir bool, present *DirFilePresence) EpisodeQCInfo {
	info := EpisodeQCInfo{
		QCStatus:       QCStatusPending,
		QCStatusSource: "default_pending",
	}

	var warnings []string
	var parseErrs []string

	if present == nil || present.HasPassMarker {
		var passExists bool
		var passWarn string
		if present != nil && present.PassMarkerInfo != nil {
			passExists, passWarn = inspectMarkerFileInfo(PassMarkerFile, present.PassMarkerInfo)
		} else {
			passExists, passWarn = inspectMarkerFile(filepath.Join(dirPath, PassMarkerFile))
		}
		info.HasPassMarker = passExists
		if passWarn != "" {
			warnings = append(warnings, passWarn)
		}
	}

	if present == nil || present.HasFailMarker {
		var failExists bool
		var failWarn string
		if present != nil && present.FailMarkerInfo != nil {
			failExists, failWarn = inspectMarkerFileInfo(FailMarkerFile, present.FailMarkerInfo)
		} else {
			failExists, failWarn = inspectMarkerFile(filepath.Join(dirPath, FailMarkerFile))
		}
		info.HasFailMarker = failExists
		if failWarn != "" {
			warnings = append(warnings, failWarn)
		}
	}

	if present != nil {
		info.HasMetaBeforeQC = present.HasMetaBeforeQC
		info.HasMetadataYAML = present.HasMetadataYAML
	} else {
		info.HasMetaBeforeQC = fileExists(filepath.Join(dirPath, MetaBeforeQCFile))
		info.HasMetadataYAML = fileExists(filepath.Join(dirPath, MetadataYAMLFile))
	}

	var recordStatus string
	if present == nil || present.HasQCRecord {
		if rawBytes, exists, err := readOptionalFile(filepath.Join(dirPath, QCRecordFile)); err != nil {
			parseErrs = append(parseErrs, fmt.Sprintf("读取 %s 失败: %v", QCRecordFile, err))
		} else if exists {
			info.HasQCRecord = true
			info.QCRecordRaw = strings.TrimSpace(string(rawBytes))
			var rec rawQCRecord
			if err := json.Unmarshal(rawBytes, &rec); err != nil {
				parseErrs = append(parseErrs, fmt.Sprintf("解析 %s 失败: %v", QCRecordFile, err))
			} else {
				recordStatus = strings.ToLower(strings.TrimSpace(rec.Status))
				info.InspectionStartedAt = strings.TrimSpace(rec.InspectionStartedAt)
				info.InspectionUpdatedAt = strings.TrimSpace(rec.InspectionUpdatedAt)
				info.InspectionEndedAt = strings.TrimSpace(rec.InspectionEndedAt)
				info.QCStartTimeUnix = rawScalarString(rec.StartTimeUnix)
				info.QCEndTimeUnix = rawScalarString(rec.EndTimeUnix)
				info.QCStartTimeNS = rawScalarString(rec.StartTimeNS)
				info.QCEndTimeNS = rawScalarString(rec.EndTimeNS)
				info.QCDurationSeconds = rec.CollectionDurationSeconds
				info.QCTimingSource = strings.TrimSpace(rec.TimingSource)
				info.QCIncompleteFieldsJSON = compactRawJSON(rec.IncompleteFields)
				info.QCSelectedItemsJSON = compactRawJSON(rec.SelectedItems)
				info.TaskID = strings.TrimSpace(rec.TaskID)
				info.SourceRecordingID = strings.TrimSpace(rec.SourceRecordingID)
				if rec.Inspector != nil {
					info.InspectorID = strings.TrimSpace(rec.Inspector.ID)
					info.InspectorUsername = strings.TrimSpace(rec.Inspector.Username)
					info.InspectorSupplier = strings.TrimSpace(rec.Inspector.Supplier)
				}
				if rec.Collector != nil {
					info.CollectorID = strings.TrimSpace(rec.Collector.ID)
					info.CollectorUsername = strings.TrimSpace(rec.Collector.Username)
					info.CollectorSupplier = strings.TrimSpace(rec.Collector.Supplier)
				}
			}
		}
	}

	if present == nil || present.HasMetaJSON {
		if rawBytes, exists, err := readOptionalFile(filepath.Join(dirPath, MetaJSONFile)); err != nil {
			parseErrs = append(parseErrs, fmt.Sprintf("读取 %s 失败: %v", MetaJSONFile, err))
		} else if exists {
			info.HasMetaJSON = true
			info.MetaJSONRaw = strings.TrimSpace(string(rawBytes))
			var meta rawMetaJSON
			if err := json.Unmarshal(rawBytes, &meta); err != nil {
				parseErrs = append(parseErrs, fmt.Sprintf("解析 %s 失败: %v", MetaJSONFile, err))
			} else {
				info.DeviceSN = strings.TrimSpace(meta.DeviceSN)
				info.RobotID = strings.TrimSpace(meta.RobotID)
				info.RobotModel = strings.TrimSpace(meta.RobotModel)
				info.DeviceKitID = strings.TrimSpace(meta.DeviceKitID)
				info.SoftwareBaseline = strings.TrimSpace(meta.SoftwareBaseline)
				info.SOPVersion = strings.TrimSpace(meta.SOPVersion)
				info.TaskListVersion = strings.TrimSpace(meta.TaskListVersion)
				info.City = strings.TrimSpace(meta.City)
				info.StateProvince = strings.TrimSpace(meta.StateProvince)
				info.Country = strings.TrimSpace(meta.Country)
				if tid := strings.TrimSpace(meta.TaskID); tid != "" {
					info.TaskID = tid
				}
				info.TaskName = strings.TrimSpace(meta.TaskName)
				info.TaskInstruction = strings.TrimSpace(meta.TaskInstruction)
				info.TaskVariation = strings.TrimSpace(meta.TaskVariation)
				info.EnvironmentID = strings.TrimSpace(meta.EnvironmentID)
				info.SceneName = strings.TrimSpace(meta.SceneName)
				info.MetaOperatorID = strings.TrimSpace(meta.OperatorID)
				if srid := strings.TrimSpace(meta.SourceRecordingID); srid != "" {
					info.SourceRecordingID = srid
				}
				info.CollectionItemsJSON = compactRawJSON(meta.CollectionItems)
				info.VersionsJSON = compactRawJSON(meta.Versions)
				if meta.Collector != nil {
					if info.CollectorID == "" {
						info.CollectorID = strings.TrimSpace(meta.Collector.ID)
					}
					if info.CollectorUsername == "" {
						info.CollectorUsername = strings.TrimSpace(meta.Collector.Username)
					}
					if info.CollectorSupplier == "" {
						info.CollectorSupplier = strings.TrimSpace(meta.Collector.Supplier)
					}
				}
			}
		}
	}

	if present == nil || present.HasUploadReceipt {
		if rawBytes, exists, err := readOptionalFile(filepath.Join(dirPath, UploadReceiptFile)); err != nil {
			parseErrs = append(parseErrs, fmt.Sprintf("读取 %s 失败: %v", UploadReceiptFile, err))
		} else if exists {
			info.HasUploadReceipt = true
			info.UploadReceiptRaw = strings.TrimSpace(string(rawBytes))
			var receipt rawUploadReceipt
			if err := json.Unmarshal(rawBytes, &receipt); err != nil {
				parseErrs = append(parseErrs, fmt.Sprintf("解析 %s 失败: %v", UploadReceiptFile, err))
			} else {
				info.UploadStatus = strings.TrimSpace(receipt.Status)
				info.UploadID = strings.TrimSpace(receipt.UploadID)
				info.UploadPrefix = strings.TrimSpace(receipt.Prefix)
				info.UploadCompletedAt = strings.TrimSpace(receipt.CompletedAt)
				if receipt.Identity != nil {
					info.UploadFinalFile = strings.TrimSpace(receipt.Identity.FinalFile)
					info.UploadFinalSize = receipt.Identity.Size
					info.UploadRecordSHA256 = strings.TrimSpace(receipt.Identity.RecordSHA256)
				}
				if info.UploadStatus == "complete" && info.UploadID != "" && info.UploadPrefix != "" {
					info.Uploaded = true
				}
			}
		}
	}

	// 按与 MCAP Inspector 一致的优先级确定质检状态
	switch {
	case isInFailDir && info.HasFailMarker:
		info.QCStatus = QCStatusFail
		info.QCStatusSource = "fail_dir+.qc_fail"
	case info.HasFailMarker:
		info.QCStatus = QCStatusFail
		info.QCStatusSource = ".qc_fail"
	case isInFailDir:
		info.QCStatus = QCStatusFail
		info.QCStatusSource = "fail_dir"
	case info.HasPassMarker:
		info.QCStatus = QCStatusPass
		info.QCStatusSource = ".qc_pass"
	case recordStatus == QCStatusPass || recordStatus == QCStatusFail || recordStatus == QCStatusPending:
		info.QCStatus = recordStatus
		info.QCStatusSource = "qc_record"
	default:
		info.QCStatus = QCStatusPending
		info.QCStatusSource = "default_pending"
	}

	if info.HasFailMarker && info.HasPassMarker {
		warnings = append(warnings, "同时存在 .qc_pass 与 .qc_fail，按不合格优先处理")
	}

	info.MarkerWarning = strings.Join(warnings, "; ")
	info.MetadataParseError = strings.Join(parseErrs, "; ")
	return info
}

// ParseOperateTime 解析单条数据的操作时间，优先取文件夹名前缀，缺失时回退 MCAP 或 qc_record 时间戳
func ParseOperateTime(episodeID string, mcapFirstFrameNS uint64, mcapGlobalStartNS uint64, qcStartNS string) ParsedOperateTime {
	if matches := reEpisodeTimestamp.FindStringSubmatch(strings.TrimSpace(episodeID)); len(matches) >= 7 {
		year, _ := strconv.Atoi(matches[1])
		month, _ := strconv.Atoi(matches[2])
		day, _ := strconv.Atoi(matches[3])
		hour, _ := strconv.Atoi(matches[4])
		minute, _ := strconv.Atoi(matches[5])
		second, _ := strconv.Atoi(matches[6])
		ms := 0
		if len(matches) > 7 && matches[7] != "" {
			ms, _ = strconv.Atoi(matches[7])
		}
		if month >= 1 && month <= 12 && day >= 1 && day <= 31 && hour >= 0 && hour <= 23 && minute >= 0 && minute <= 59 && second >= 0 && second <= 59 {
			t := time.Date(year, time.Month(month), day, hour, minute, second, ms*int(time.Millisecond), time.Local)
			if t.Year() == year && int(t.Month()) == month && t.Day() == day {
				return buildParsedTime(t, "folder_name")
			}
		}
	}

	if mcapFirstFrameNS > 0 {
		t := time.Unix(0, int64(mcapFirstFrameNS)).In(time.Local)
		return buildParsedTime(t, "mcap_first_frame")
	}
	if mcapGlobalStartNS > 0 {
		t := time.Unix(0, int64(mcapGlobalStartNS)).In(time.Local)
		return buildParsedTime(t, "mcap_global_start")
	}
	if ns, err := strconv.ParseInt(strings.TrimSpace(qcStartNS), 10, 64); err == nil && ns > 0 {
		t := time.Unix(0, ns).In(time.Local)
		return buildParsedTime(t, "qc_record")
	}

	return ParsedOperateTime{TimeSource: "unknown", Valid: false}
}

// ParseTaskDir 从任务目录名中提取标准任务号、站点号与末尾人员编号
func ParseTaskDir(taskDir string) TaskDirInfo {
	clean := strings.TrimSpace(taskDir)
	var out TaskDirInfo
	if clean == "" {
		return out
	}

	if m := reTaskPRT.FindStringSubmatch(clean); len(m) == 3 {
		num, err := strconv.Atoi(m[2])
		if err == nil {
			out.TaskCode = fmt.Sprintf("PRT-%03d", num)
		} else {
			out.TaskCode = "PRT-" + m[2]
		}
	}
	if m := reSiteCode.FindStringSubmatch(clean); len(m) == 3 {
		out.SiteCode = "site_" + m[2]
	}
	if m := reTrailingOperator.FindStringSubmatch(clean); len(m) == 2 {
		out.OperatorSuffix = strings.ToLower(strings.TrimSpace(m[1]))
	}
	return out
}

func buildParsedTime(t time.Time, source string) ParsedOperateTime {
	return ParsedOperateTime{
		OperateTime:   t.Format("2006-01-02 15:04:05.000"),
		OperateUnixNS: t.UnixNano(),
		OperateDate:   t.Format("2006-01-02"),
		SecondOfDay:   t.Hour()*3600 + t.Minute()*60 + t.Second(),
		TimeSource:    source,
		Valid:         true,
	}
}

func inspectMarkerFileInfo(name string, info os.FileInfo) (bool, string) {
	if info == nil {
		return false, ""
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return true, fmt.Sprintf("%s 不是普通文件", name)
	}
	if info.Size() != 0 {
		return true, fmt.Sprintf("%s 非空(%d bytes)", name, info.Size())
	}
	return true, ""
}

func inspectMarkerFile(path string) (bool, string) {
	info, err := os.Lstat(path)
	if err != nil {
		return false, ""
	}
	return inspectMarkerFileInfo(filepath.Base(path), info)
}

func fileExists(path string) bool {
	info, err := os.Lstat(path)
	return err == nil && !info.IsDir()
}

func readOptionalFile(path string) ([]byte, bool, error) {
	data, err := os.ReadFile(path)
	if err == nil {
		return data, true, nil
	}
	if os.IsNotExist(err) {
		return nil, false, nil
	}
	if info, serr := os.Lstat(path); serr == nil && info.IsDir() {
		return nil, false, nil
	}
	return nil, true, err
}

func rawScalarString(raw json.RawMessage) string {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return ""
	}
	if strings.HasPrefix(trimmed, `"`) && strings.HasSuffix(trimmed, `"`) {
		var s string
		if err := json.Unmarshal([]byte(trimmed), &s); err == nil {
			return strings.TrimSpace(s)
		}
	}
	return trimmed
}

func compactRawJSON(raw json.RawMessage) string {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return ""
	}
	return trimmed
}
