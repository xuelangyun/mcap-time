package uploader

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	TaskOutcomeSuccess   = "Success"
	TaskOutcomeFailure   = "Failure"
	TaskOutcomeRecovered = "Recovered"

	fixedRobotIDPlaceholder = "galbot_0797"
)

// TaskOutcomes 对齐 MCAP Inspector 1.2.23 backend/lib/task-outcome.cjs 的合法任务结果枚举。
var TaskOutcomes = []string{
	TaskOutcomeSuccess,
	TaskOutcomeFailure,
	TaskOutcomeRecovered,
}

// DeviceFields 对齐 MCAP Inspector 1.2.23 backend/lib/task-outcome.cjs 的设备元数据白名单字段。
var DeviceFields = []string{
	"robot-id",
	"robot_model",
	"device_kit_id",
	"software_baseline",
	"episode_camera_shutter",
}

var (
	reRecordingName = regexp.MustCompile(`(?i)^([a-z0-9][a-z0-9_-]{0,127})_(\d{8})_(\d{6})$`)
	reRobotID       = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$`)
	reRobotModel    = regexp.MustCompile(`(?i)^(Galbot|Astribot)(?:[ _-][A-Za-z0-9. _-]{1,80})?$`)
	reControlChars  = regexp.MustCompile(`[\x00-\x1f\x7f]`)
)

// RecordingNameInfo 描述标准录制编号 <robotId>_<YYYYMMDD>_<HHMMSS> 的解析结果。
// 仅用于 source_recording_id 校验与 robot-id 自动提取，不改变主 MCAP 文件扫描识别规则。
type RecordingNameInfo struct {
	ID      string
	RobotID string
	Date    string
	Time    string
}

// ParseRecordingName 解析并严格校验 UTC 日历合法的录制编号（对齐 recording-name.cjs）。
func ParseRecordingName(value string) (RecordingNameInfo, bool) {
	m := reRecordingName.FindStringSubmatch(value)
	if m == nil {
		return RecordingNameInfo{}, false
	}
	robotID, dateStr, timeStr := m[1], m[2], m[3]
	year, err1 := strconv.Atoi(dateStr[0:4])
	month, err2 := strconv.Atoi(dateStr[4:6])
	day, err3 := strconv.Atoi(dateStr[6:8])
	hour, err4 := strconv.Atoi(timeStr[0:2])
	min, err5 := strconv.Atoi(timeStr[2:4])
	sec, err6 := strconv.Atoi(timeStr[4:6])
	if err1 != nil || err2 != nil || err3 != nil || err4 != nil || err5 != nil || err6 != nil {
		return RecordingNameInfo{}, false
	}
	clock := time.Date(year, time.Month(month), day, hour, min, sec, 0, time.UTC)
	expected := fmt.Sprintf("%sT%s:%s:%s", dateStr[0:4]+"-"+dateStr[4:6]+"-"+dateStr[6:8], timeStr[0:2], timeStr[2:4], timeStr[4:6])
	if clock.Format("2006-01-02T15:04:05") != expected {
		return RecordingNameInfo{}, false
	}
	return RecordingNameInfo{
		ID:      m[0],
		RobotID: robotID,
		Date:    dateStr,
		Time:    timeStr,
	}, true
}

// IsTaskOutcome 判断值是否为合法任务结果（Success / Failure / Recovered）。
func IsTaskOutcome(value string) bool {
	switch value {
	case TaskOutcomeSuccess, TaskOutcomeFailure, TaskOutcomeRecovered:
		return true
	default:
		return false
	}
}

// IsDeviceField 判断指定设备字段的值是否符合 1.2.23 格式要求。
func IsDeviceField(key string, value any) bool {
	switch key {
	case "episode_camera_shutter":
		switch v := value.(type) {
		case string:
			return v == "global" || v == "rolling"
		case map[string]any:
			if len(v) == 0 {
				return false
			}
			for _, item := range v {
				s, ok := item.(string)
				if !ok || (s != "global" && s != "rolling") {
					return false
				}
			}
			return true
		case map[string]string:
			if len(v) == 0 {
				return false
			}
			for _, s := range v {
				if s != "global" && s != "rolling" {
					return false
				}
			}
			return true
		default:
			return false
		}
	case "robot-id":
		s, ok := value.(string)
		return ok && reRobotID.MatchString(s)
	case "robot_model":
		s, ok := value.(string)
		return ok && reRobotModel.MatchString(s)
	case "device_kit_id", "software_baseline":
		s, ok := value.(string)
		return ok && strings.TrimSpace(s) != "" && len(s) <= 256 && !reControlChars.MatchString(s)
	default:
		return false
	}
}

func cloneJSONValue(v any) any {
	switch val := v.(type) {
	case map[string]any:
		cp := make(map[string]any, len(val))
		for k, item := range val {
			cp[k] = cloneJSONValue(item)
		}
		return cp
	case []any:
		cp := make([]any, len(val))
		for i, item := range val {
			cp[i] = cloneJSONValue(item)
		}
		return cp
	default:
		return v
	}
}

func isOperatorConsentDenied(meta map[string]any) bool {
	if meta == nil {
		return false
	}
	v, ok := meta["operator-consent"].(string)
	return ok && strings.TrimSpace(v) == "no"
}

func resolveRecordingFromRow(directoryName string, row EpisodeRow) (RecordingNameInfo, bool) {
	if rec, ok := ParseRecordingName(directoryName); ok {
		return rec, true
	}
	fileName := strings.TrimSpace(row.FileName)
	if len(fileName) > 5 && strings.EqualFold(fileName[len(fileName)-5:], ".mcap") {
		if rec, ok := ParseRecordingName(fileName[:len(fileName)-5]); ok {
			return rec, true
		}
	}
	return RecordingNameInfo{}, false
}

// sanitizePreviousSourceRecordingID 清洗旧 meta.json 中的 source_recording_id：
// 仅保留符合标准录制编号格式且不等于当前录制自身编号的值，其余（如旧版写入的相对路径、非法值或自指）清空为 ""。
func sanitizePreviousSourceRecordingID(prev any, rec RecordingNameInfo, hasRec bool) string {
	raw, ok := prev.(string)
	if !ok {
		return ""
	}
	src := strings.TrimSpace(raw)
	if src == "" {
		return ""
	}
	if _, valid := ParseRecordingName(src); !valid || (hasRec && src == rec.ID) {
		return ""
	}
	return src
}

// defaultFixedMetadata 返回与 MCAP Inspector 1.2.23 FIXED_METADATA 一致的固定元数据兜底对象。
func defaultFixedMetadata() map[string]any {
	return map[string]any{
		"schema_version":    "1.0.0",
		"sop_version":       "EN v4 (2026-12-02)",
		"task_list_version": "PRT任务清单_20261201(1).xlsx + 禾居-任务审核结果_20261205.xlsx",
		"city":              "Suzhou",
		"state_province":    "Jiangsu",
		"country":           "China",
		"robot-id":          fixedRobotIDPlaceholder,
		"robot_model":       "Galbot G1",
		"device_kit_id":     "galbot_0797_kit_v1",
		"software_baseline": "1.18",
		"episode_camera_shutter": map[string]any{
			"head_left":   "global",
			"head_right":  "global",
			"wrist_left":  "rolling",
			"wrist_right": "rolling",
		},
		"operator-consent": "yes",
	}
}

// applyProtectedDeviceAndConsentFields 按 1.2.23 buildMetadata 规则保护原始设备字段、回填 robot-id 并兜底 operator-consent。
func applyProtectedDeviceAndConsentFields(metaObj, prevObj, defaultsObj map[string]any, rec RecordingNameInfo, hasRec bool) {
	recorded := make(map[string]any, len(DeviceFields))
	for _, key := range DeviceFields {
		if val, ok := prevObj[key]; ok && IsDeviceField(key, val) {
			recorded[key] = cloneJSONValue(val)
		}
	}
	if devSN, ok := prevObj["device_sn"]; ok && IsDeviceField("robot-id", devSN) {
		curRobot, _ := recorded["robot-id"].(string)
		if curRobot == "" || curRobot == fixedRobotIDPlaceholder {
			recorded["robot-id"] = devSN
		}
	}
	for k, v := range recorded {
		metaObj[k] = v
	}
	if hasRec && rec.RobotID != "" {
		metaObj["robot-id"] = rec.RobotID
	}

	consent := ""
	if v, ok := prevObj["operator-consent"].(string); ok && strings.TrimSpace(v) != "" {
		consent = strings.TrimSpace(v)
	} else if v, ok := defaultsObj["operator-consent"].(string); ok && strings.TrimSpace(v) != "" {
		consent = strings.TrimSpace(v)
	} else {
		consent = "yes"
	}
	metaObj["operator-consent"] = consent
}
