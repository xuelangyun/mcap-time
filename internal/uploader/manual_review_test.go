package uploader

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestUploadLibraryManualReviewAndUndo(t *testing.T) {
	baseDir := t.TempDir()
	rootDir := filepath.Join(baseDir, "data_original")
	epDir := filepath.Join(rootDir, "task_a", "ep_001")
	if err := os.MkdirAll(epDir, 0o755); err != nil {
		t.Fatalf("mkdir episode: %v", err)
	}
	if err := os.WriteFile(filepath.Join(epDir, "FIN.mcap"), []byte("dummy-mcap"), 0o644); err != nil {
		t.Fatalf("write FIN.mcap: %v", err)
	}

	lib := NewUploadLibrary()
	if _, err := lib.Open(rootDir); err != nil {
		t.Fatalf("open library: %v", err)
	}

	// 1. 手动标为合格：写入 .qc_pass，目录保留在原 root 下
	passRow, err := lib.Review("task_a/ep_001", "pass")
	if err != nil {
		t.Fatalf("review pass: %v", err)
	}
	if passRow.Status != "pass" {
		t.Fatalf("expected status pass, got %q", passRow.Status)
	}
	if _, err := os.Stat(filepath.Join(epDir, ".qc_pass")); err != nil {
		t.Fatalf("expected .qc_pass marker: %v", err)
	}

	// 2. 手动标为不合格：写入 .qc_fail 并移入同级 fail_data/task_a/ep_001
	failRow, err := lib.Review("task_a/ep_001", "fail")
	if err != nil {
		t.Fatalf("review fail: %v", err)
	}
	if failRow.Status != "fail" {
		t.Fatalf("expected status fail, got %q", failRow.Status)
	}
	expectedFailDir := filepath.Join(baseDir, "fail_data", "task_a", "ep_001")
	if filepath.Clean(failRow.Directory) != filepath.Clean(expectedFailDir) {
		t.Fatalf("expected archived dir %q, got %q", expectedFailDir, failRow.Directory)
	}
	if _, err := os.Stat(filepath.Join(expectedFailDir, ".qc_fail")); err != nil {
		t.Fatalf("expected .qc_fail marker in fail_data: %v", err)
	}
	if _, err := os.Stat(epDir); !os.IsNotExist(err) {
		t.Fatalf("expected original dir to be moved, stat err=%v", err)
	}

	// 3. 撤销/重检：从 fail_data 移回原 root 并恢复 pending
	reopened, err := lib.ReopenToPending("task_a/ep_001")
	if err != nil {
		t.Fatalf("reopen to pending: %v", err)
	}
	if reopened.Status != "pending" {
		t.Fatalf("expected status pending, got %q", reopened.Status)
	}
	if filepath.Clean(reopened.Directory) != filepath.Clean(epDir) {
		t.Fatalf("expected restored dir %q, got %q", epDir, reopened.Directory)
	}
	if _, err := os.Stat(filepath.Join(epDir, ".qc_fail")); !os.IsNotExist(err) {
		t.Fatalf("expected .qc_fail removed, err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(epDir, ".qc_pass")); !os.IsNotExist(err) {
		t.Fatalf("expected .qc_pass removed, err=%v", err)
	}
}

func TestSaveManualReviewMetadataTaskVariation(t *testing.T) {
	baseDir := t.TempDir()
	epDir := filepath.Join(baseDir, "PRT-001", "ep_var_001")
	if err := os.MkdirAll(epDir, 0o755); err != nil {
		t.Fatalf("mkdir episode: %v", err)
	}
	row := EpisodeRow{
		ID:           "PRT-001/ep_var_001",
		Task:         "PRT-001",
		UUID:         "ep_var_001",
		Directory:    epDir,
		RelativeFile: "PRT-001/ep_var_001/FIN.mcap",
	}
	task := &CloudTask{
		ID:          "PRT-001",
		TaskName:    "抓取杯子",
		SceneName:   "客厅",
		Instruction: "拿起杯子放到托盘",
	}
	timing := &RecordingTiming{
		StartTimeNs:     "1700000000000000000",
		EndTimeNs:       "1700000010000000000",
		StartTimeUnix:   "1700000000",
		EndTimeUnix:     "1700000010",
		DurationSeconds: 10,
		Source:          "mcap",
	}
	user := CloudUser{Username: "qc_tester", Supplier: "wxtq"}

	readVariation := func() string {
		t.Helper()
		raw, err := os.ReadFile(filepath.Join(epDir, "meta.json"))
		if err != nil {
			t.Fatalf("read meta.json: %v", err)
		}
		var obj map[string]any
		if err := json.Unmarshal(raw, &obj); err != nil {
			t.Fatalf("unmarshal meta.json: %v", err)
		}
		v, _ := obj["task_variation"].(string)
		return v
	}

	// 1. 合格时写入变化说明（自动去除首尾空白）
	v1 := "  将蓝色马克杯替换为透明玻璃杯  "
	if _, err := SaveManualReviewMetadata(SaveManualReviewMetadataRequest{
		Row:           row,
		Decision:      "pass",
		Task:          task,
		EnvID:         "site_01",
		OperatorID:    "op01",
		User:          user,
		Timing:        timing,
		TaskVariation: &v1,
	}); err != nil {
		t.Fatalf("save with taskVariation: %v", err)
	}
	if got := readVariation(); got != "将蓝色马克杯替换为透明玻璃杯" {
		t.Fatalf("expected trimmed variation, got %q", got)
	}

	// 2. 未传 TaskVariation (nil) 时保留已有 task_variation
	if _, err := SaveManualReviewMetadata(SaveManualReviewMetadataRequest{
		Row:        row,
		Decision:   "pass",
		Task:       task,
		EnvID:      "site_01",
		OperatorID: "op01",
		User:       user,
		Timing:     timing,
	}); err != nil {
		t.Fatalf("save preserving taskVariation: %v", err)
	}
	if got := readVariation(); got != "将蓝色马克杯替换为透明玻璃杯" {
		t.Fatalf("expected preserved variation, got %q", got)
	}

	// 3. 显式传入空字符串时清空 task_variation
	empty := ""
	if _, err := SaveManualReviewMetadata(SaveManualReviewMetadataRequest{
		Row:           row,
		Decision:      "pass",
		Task:          task,
		EnvID:         "site_01",
		OperatorID:    "op01",
		User:          user,
		Timing:        timing,
		TaskVariation: &empty,
	}); err != nil {
		t.Fatalf("save clearing taskVariation: %v", err)
	}
	if got := readVariation(); got != "" {
		t.Fatalf("expected empty variation, got %q", got)
	}

	// 4. 超过 2048 字符时拒绝写入
	tooLong := strings.Repeat("变", 2049)
	if _, err := SaveManualReviewMetadata(SaveManualReviewMetadataRequest{
		Row:           row,
		Decision:      "pass",
		Task:          task,
		EnvID:         "site_01",
		OperatorID:    "op01",
		User:          user,
		Timing:        timing,
		TaskVariation: &tooLong,
	}); err == nil {
		t.Fatalf("expected error for >2048 rune variation, got nil")
	}

	// 5. 离线兜底写入与清空 task_variation（无 meta.json 时传空不凭空建文件）
	emptyEpDir := filepath.Join(baseDir, "PRT-001", "ep_var_empty")
	if err := os.MkdirAll(emptyEpDir, 0o755); err != nil {
		t.Fatalf("mkdir empty episode: %v", err)
	}
	if err := SaveEpisodeTaskVariation(nil, "", emptyEpDir, ""); err != nil {
		t.Fatalf("SaveEpisodeTaskVariation empty noop: %v", err)
	}
	if _, err := os.Stat(filepath.Join(emptyEpDir, "meta.json")); !os.IsNotExist(err) {
		t.Fatalf("expected no meta.json created for empty offline variation, err=%v", err)
	}
	if err := SaveEpisodeTaskVariation(nil, "", epDir, "离线新增物品说明"); err != nil {
		t.Fatalf("SaveEpisodeTaskVariation: %v", err)
	}
	if got := readVariation(); got != "离线新增物品说明" {
		t.Fatalf("expected offline variation, got %q", got)
	}
	if err := SaveEpisodeTaskVariation(nil, "", epDir, ""); err != nil {
		t.Fatalf("SaveEpisodeTaskVariation clear: %v", err)
	}
	if got := readVariation(); got != "" {
		t.Fatalf("expected cleared offline variation, got %q", got)
	}
}

func TestSaveManualReviewMetadataAvoidsZeroDuration(t *testing.T) {
	baseDir := t.TempDir()
	epDir := filepath.Join(baseDir, "PRT-002", "ep_dur_001")
	if err := os.MkdirAll(epDir, 0o755); err != nil {
		t.Fatalf("mkdir episode: %v", err)
	}
	row := EpisodeRow{
		ID:           "PRT-002/ep_dur_001",
		UUID:         "ep_dur_001",
		Directory:    epDir,
		RelativeFile: "PRT-002/ep_dur_001/FIN.mcap",
	}
	task := &CloudTask{ID: "task-002", Name: "测试任务2"}
	user := CloudUser{ID: "u-1", Username: "tester"}
	timing := &RecordingTiming{
		StartTimeUnix:   "1700000000",
		EndTimeUnix:     "1700000010",
		StartTimeNs:     "1700000000000000000",
		EndTimeNs:       "1700000010000000000",
		DurationSeconds: 10,
		Source:          "mcap",
	}

	// 1. 未传 StartedAt 时，后端兜底确保结束时间至少比开始时间晚 1 秒（避免 0 秒记录）
	b1, err := SaveManualReviewMetadata(SaveManualReviewMetadataRequest{
		Row:        row,
		Decision:   "pass",
		Task:       task,
		EnvID:      "site_01",
		OperatorID: "op01",
		User:       user,
		Timing:     timing,
	})
	if err != nil {
		t.Fatalf("save without startedAt: %v", err)
	}
	if b1.Inspection == nil || b1.Inspection.InspectionEndedAt == nil {
		t.Fatalf("expected inspection timestamps, got %+v", b1.Inspection)
	}
	s1, err := time.Parse(time.RFC3339Nano, b1.Inspection.InspectionStartedAt)
	if err != nil {
		t.Fatalf("parse startedAt: %v", err)
	}
	e1, err := time.Parse(time.RFC3339Nano, *b1.Inspection.InspectionEndedAt)
	if err != nil {
		t.Fatalf("parse endedAt: %v", err)
	}
	if e1.Sub(s1) < time.Second {
		t.Fatalf("expected non-zero duration >= 1s, got %v (start=%s end=%s)", e1.Sub(s1), b1.Inspection.InspectionStartedAt, *b1.Inspection.InspectionEndedAt)
	}

	// 2. 传入合法的过去 StartedAt（例如 5 秒前）时，保留原值
	fiveSecAgo := time.Now().UTC().Add(-5 * time.Second).Format(time.RFC3339Nano)
	b2, err := SaveManualReviewMetadata(SaveManualReviewMetadataRequest{
		Row:        row,
		Decision:   "pass",
		Task:       task,
		EnvID:      "site_01",
		OperatorID: "op01",
		User:       user,
		Timing:     timing,
		StartedAt:  fiveSecAgo,
	})
	if err != nil {
		t.Fatalf("save with past startedAt: %v", err)
	}
	if b2.Inspection.InspectionStartedAt != fiveSecAgo {
		t.Fatalf("expected preserved startedAt %q, got %q", fiveSecAgo, b2.Inspection.InspectionStartedAt)
	}
}

func TestSaveManualReviewMetadata1223Rules(t *testing.T) {
	baseDir := t.TempDir()
	epDir := filepath.Join(baseDir, "20261224PRT-001", "galbot_0999_20261224_123456")
	if err := os.MkdirAll(epDir, 0o755); err != nil {
		t.Fatalf("mkdir episode: %v", err)
	}

	// 1. 预置含合法与非法设备字段、device_sn、以及 operator-consent=no 的 meta.json
	origMeta := map[string]any{
		"robot-id":               "galbot_0797",
		"device_sn":              "galbot_0888",
		"robot_model":            "InvalidBrand X1", // 非法值，应被 defaults 合法值覆盖
		"device_kit_id":          "kit_valid_01",    // 合法值，应保留
		"episode_camera_shutter": "bad_shutter",     // 非法值，应被 defaults 合法值覆盖
		"operator-consent":       "no",
	}
	origBytes, _ := json.Marshal(origMeta)
	if err := os.WriteFile(filepath.Join(epDir, "meta.json"), origBytes, 0o600); err != nil {
		t.Fatalf("write meta.json: %v", err)
	}

	row := EpisodeRow{
		ID:           "20261224PRT-001/galbot_0999_20261224_123456",
		Task:         "20261224PRT-001",
		UUID:         "galbot_0999_20261224_123456",
		Directory:    epDir,
		FileName:     "galbot_0999_20261224_123456.FIN.mcap",
		RelativeFile: "20261224PRT-001/galbot_0999_20261224_123456/galbot_0999_20261224_123456.FIN.mcap",
	}
	task := &CloudTask{ID: "PRT-001", TaskName: "测试任务", SceneName: "客厅"}
	user := CloudUser{ID: "u-1", Username: "tester", Supplier: "wxtq"}
	timing := &RecordingTiming{
		StartTimeUnix:   "1700000000",
		EndTimeUnix:     "1700000010",
		StartTimeNs:     "1700000000000000000",
		EndTimeNs:       "1700000010000000000",
		DurationSeconds: 10,
		Source:          "mcap",
	}

	// 1a. PRT 正则支持数字紧邻 PRT
	inf := InferCollection(row.Task, []CloudTask{*task})
	if inf.TaskID != "PRT-001" {
		t.Fatalf("expected PRT-001 from %q, got %+v", row.Task, inf)
	}

	// 1b. operator-consent=no 时 pass 被拦截
	if _, err := SaveManualReviewMetadata(SaveManualReviewMetadataRequest{
		Row:         row,
		Decision:    "pass",
		Task:        task,
		EnvID:       "site_01",
		OperatorID:  "op01",
		User:        user,
		Timing:      timing,
		TaskOutcome: TaskOutcomeSuccess,
	}); err == nil || !strings.Contains(err.Error(), "操作员未同意") {
		t.Fatalf("expected operator-consent error, got %v", err)
	}

	// 2. 移除 operator-consent 后测试：设备字段保护、非法设备字段覆盖、录制编号回填 robot-id、source_recording_id 校验与 task_outcome 落盘
	delete(origMeta, "operator-consent")
	origBytes, _ = json.Marshal(origMeta)
	if err := os.WriteFile(filepath.Join(epDir, "meta.json"), origBytes, 0o600); err != nil {
		t.Fatalf("rewrite meta.json: %v", err)
	}

	// 2a. source_recording_id 等于自身录制编号应报错
	selfSrc := "galbot_0999_20261224_123456"
	if _, err := SaveManualReviewMetadata(SaveManualReviewMetadataRequest{
		Row:               row,
		Decision:          "pass",
		Task:              task,
		EnvID:             "site_01",
		OperatorID:        "op01",
		User:              user,
		Timing:            timing,
		TaskOutcome:       TaskOutcomeRecovered,
		SourceRecordingID: &selfSrc,
	}); err == nil || !strings.Contains(err.Error(), "源录制编号") {
		t.Fatalf("expected self source_recording_id error, got %v", err)
	}

	// 2b. 合法 source_recording_id + task_outcome 正常落盘
	validSrc := "galbot_0999_20261224_120000"
	bundle, err := SaveManualReviewMetadata(SaveManualReviewMetadataRequest{
		Row:               row,
		Decision:          "pass",
		Task:              task,
		EnvID:             "site_01",
		OperatorID:        "op01",
		User:              user,
		Timing:            timing,
		TaskOutcome:       TaskOutcomeRecovered,
		SourceRecordingID: &validSrc,
	})
	if err != nil {
		t.Fatalf("save 1.2.23 metadata failed: %v", err)
	}

	var savedMeta map[string]any
	if err := json.Unmarshal(bundle.Meta, &savedMeta); err != nil {
		t.Fatalf("unmarshal saved meta: %v", err)
	}
	if savedMeta["task_outcome"] != TaskOutcomeRecovered || savedMeta["task_outcome_confirmed"] != true {
		t.Fatalf("unexpected task_outcome fields: %+v", savedMeta)
	}
	if savedMeta["source_recording_id"] != validSrc || savedMeta["source_recording_id_confirmed"] != true {
		t.Fatalf("unexpected source_recording_id fields: %+v", savedMeta)
	}
	if savedMeta["operator-consent"] != "yes" {
		t.Fatalf("expected operator-consent default yes, got %v", savedMeta["operator-consent"])
	}
	if savedMeta["robot-id"] != "galbot_0999" {
		t.Fatalf("expected robot-id extracted from recording dir, got %v", savedMeta["robot-id"])
	}
	if savedMeta["device_kit_id"] != "kit_valid_01" {
		t.Fatalf("expected valid device_kit_id preserved, got %v", savedMeta["device_kit_id"])
	}
	if savedMeta["robot_model"] != "Galbot G1" {
		t.Fatalf("expected invalid robot_model replaced by default Galbot G1, got %v", savedMeta["robot_model"])
	}
	if _, ok := savedMeta["episode_camera_shutter"].(map[string]any); !ok {
		t.Fatalf("expected invalid episode_camera_shutter replaced by default map, got %T (%v)", savedMeta["episode_camera_shutter"], savedMeta["episode_camera_shutter"])
	}

	var savedRec map[string]any
	if err := json.Unmarshal(bundle.Inspection.Raw, &savedRec); err != nil {
		t.Fatalf("unmarshal qc_record: %v", err)
	}
	if savedRec["task_outcome"] != TaskOutcomeRecovered {
		t.Fatalf("expected qc_record task_outcome=%q, got %v", TaskOutcomeRecovered, savedRec["task_outcome"])
	}

	// 3. buildReviewSubmission 透传 timing.fileName
	sub := buildReviewSubmission(row, bundle, "pass")
	if sub.Timing.FileName != row.FileName {
		t.Fatalf("expected review timing fileName=%q, got %q", row.FileName, sub.Timing.FileName)
	}

	// 4. 1.2.24: fail 同样落盘 task_outcome、task_variation 与 source_recording_id，且允许在 timing=nil、operator-consent=no 时正常归档
	failDir := filepath.Join(baseDir, "PRT-001", "ep_fail_1224")
	if err := os.MkdirAll(failDir, 0o755); err != nil {
		t.Fatalf("mkdir fail episode: %v", err)
	}
	if err := os.WriteFile(filepath.Join(failDir, "meta.json"), []byte(`{"operator-consent":"no","source_recording_id":"PRT-001/ep_fail_1224/ep_fail_1224.FIN.mcap"}`), 0o600); err != nil {
		t.Fatalf("write fail meta.json: %v", err)
	}
	failRow := EpisodeRow{
		ID:        "PRT-001/ep_fail_1224",
		Task:      "PRT-001",
		UUID:      "ep_fail_1224",
		Directory: failDir,
		FileName:  "ep_fail_1224.FIN.mcap",
	}
	failVar := "  机械臂碰撞导致任务未完成  "
	failSrc := "galbot_0999_20261224_115500"
	failBundle, err := SaveManualReviewMetadata(SaveManualReviewMetadataRequest{
		Row:               failRow,
		Decision:          "fail",
		Task:              task,
		EnvID:             "site_01",
		OperatorID:        "op01",
		User:              user,
		Timing:            nil,
		TaskVariation:     &failVar,
		TaskOutcome:       TaskOutcomeFailure,
		SourceRecordingID: &failSrc,
	})
	if err != nil {
		t.Fatalf("save fail 1.2.24 metadata failed: %v", err)
	}
	var failMeta map[string]any
	if err := json.Unmarshal(failBundle.Meta, &failMeta); err != nil {
		t.Fatalf("unmarshal fail meta: %v", err)
	}
	if failMeta["task_outcome"] != TaskOutcomeFailure || failMeta["task_outcome_confirmed"] != true {
		t.Fatalf("unexpected fail task_outcome in meta.json: %+v", failMeta)
	}
	if failMeta["task_variation"] != "机械臂碰撞导致任务未完成" {
		t.Fatalf("expected fail task_variation written, got %v", failMeta["task_variation"])
	}
	if failMeta["source_recording_id"] != failSrc || failMeta["source_recording_id_confirmed"] != true {
		t.Fatalf("expected fail source_recording_id written, got %+v", failMeta)
	}
	var failRec map[string]any
	if err := json.Unmarshal(failBundle.Inspection.Raw, &failRec); err != nil {
		t.Fatalf("unmarshal fail qc_record: %v", err)
	}
	if failRec["task_outcome"] != TaskOutcomeFailure || failRec["source_recording_id"] != failSrc {
		t.Fatalf("expected fail qc_record task_outcome/source_recording_id, got %+v", failRec)
	}
	if err := SaveEpisodeOfflineReviewFields(nil, "", failRow, "fail", nil, TaskOutcomeFailure, nil); err != nil {
		t.Fatalf("offline fail save with operator-consent=no should succeed, got %v", err)
	}

	// 5. 旧 meta.json 中非法/自指 source_recording_id 在手动质检（SourceRecordingID=nil）、离线保存与自动验收中均应被清洗
	cleanDir := filepath.Join(baseDir, "PRT-001", "galbot_0777_20261224_101010")
	if err := os.MkdirAll(cleanDir, 0o755); err != nil {
		t.Fatalf("mkdir clean episode: %v", err)
	}
	cleanRow := EpisodeRow{
		ID:           "PRT-001/galbot_0777_20261224_101010",
		Task:         "PRT-001",
		UUID:         "galbot_0777_20261224_101010",
		Directory:    cleanDir,
		FileName:     "galbot_0777_20261224_101010.FIN.mcap",
		RelativeFile: "PRT-001/galbot_0777_20261224_101010/galbot_0777_20261224_101010.FIN.mcap",
	}
	// 5a. 旧版写入的相对路径在手动质检未传 SourceRecordingID 时清洗为 "" 且标记 confirmed=true
	if err := os.WriteFile(filepath.Join(cleanDir, "meta.json"), []byte(`{"source_recording_id":"PRT-001/galbot_0777_20261224_101010/galbot_0777_20261224_101010.FIN.mcap"}`), 0o600); err != nil {
		t.Fatalf("write legacy path meta.json: %v", err)
	}
	cleanBundle, err := SaveManualReviewMetadata(SaveManualReviewMetadataRequest{
		Row:         cleanRow,
		Decision:    "pass",
		Task:        task,
		EnvID:       "site_01",
		OperatorID:  "op01",
		User:        user,
		Timing:      timing,
		TaskOutcome: TaskOutcomeSuccess,
	})
	if err != nil {
		t.Fatalf("save manual review cleaning legacy source_recording_id: %v", err)
	}
	var cleanMeta map[string]any
	if err := json.Unmarshal(cleanBundle.Meta, &cleanMeta); err != nil {
		t.Fatalf("unmarshal cleanMeta: %v", err)
	}
	if cleanMeta["source_recording_id"] != "" || cleanMeta["source_recording_id_confirmed"] != true {
		t.Fatalf("expected legacy path cleaned to empty with confirmed=true, got %+v", cleanMeta)
	}
	var cleanRec map[string]any
	if err := json.Unmarshal(cleanBundle.Inspection.Raw, &cleanRec); err != nil {
		t.Fatalf("unmarshal cleanRec: %v", err)
	}
	if cleanRec["source_recording_id"] != "" {
		t.Fatalf("expected qc_record source_recording_id empty, got %v", cleanRec["source_recording_id"])
	}

	// 5b. 指向自身录制编号的旧 source_recording_id 同样被离线保存清洗
	if err := os.WriteFile(filepath.Join(cleanDir, "meta.json"), []byte(`{"source_recording_id":"galbot_0777_20261224_101010"}`), 0o600); err != nil {
		t.Fatalf("write self source meta.json: %v", err)
	}
	if err := SaveEpisodeOfflineReviewFields(nil, "", cleanRow, "pass", nil, TaskOutcomeSuccess, nil); err != nil {
		t.Fatalf("offline clean self source_recording_id: %v", err)
	}
	rawOffline, err := os.ReadFile(filepath.Join(cleanDir, "meta.json"))
	if err != nil {
		t.Fatalf("read offline meta.json: %v", err)
	}
	var offlineMeta map[string]any
	if err := json.Unmarshal(rawOffline, &offlineMeta); err != nil {
		t.Fatalf("unmarshal offlineMeta: %v", err)
	}
	if offlineMeta["source_recording_id"] != "" || offlineMeta["source_recording_id_confirmed"] != true {
		t.Fatalf("expected offline self source_recording_id cleaned with confirmed=true, got %+v", offlineMeta)
	}

	// 5c. 合法的非自指旧 source_recording_id 在未显式覆盖时应保留并标记 confirmed=true
	const validPrevSrc = "galbot_0777_20261224_090000"
	if err := os.WriteFile(filepath.Join(cleanDir, "meta.json"), []byte(`{"source_recording_id":"`+validPrevSrc+`"}`), 0o600); err != nil {
		t.Fatalf("write valid prev source meta.json: %v", err)
	}
	keepBundle, err := SaveManualReviewMetadata(SaveManualReviewMetadataRequest{
		Row:         cleanRow,
		Decision:    "pass",
		Task:        task,
		EnvID:       "site_01",
		OperatorID:  "op01",
		User:        user,
		Timing:      timing,
		TaskOutcome: TaskOutcomeSuccess,
	})
	if err != nil {
		t.Fatalf("save preserving valid prev source_recording_id: %v", err)
	}
	var keepMeta map[string]any
	if err := json.Unmarshal(keepBundle.Meta, &keepMeta); err != nil {
		t.Fatalf("unmarshal keepMeta: %v", err)
	}
	if keepMeta["source_recording_id"] != validPrevSrc || keepMeta["source_recording_id_confirmed"] != true {
		t.Fatalf("expected valid prev source_recording_id preserved with confirmed=true, got %+v", keepMeta)
	}

	// 5d. 自动验收同样清洗非法旧路径（且不写 source_recording_id_confirmed）
	if err := os.WriteFile(filepath.Join(cleanDir, "meta.json"), []byte(`{"source_recording_id":"PRT-001/legacy/FIN.mcap"}`), 0o600); err != nil {
		t.Fatalf("write auto legacy meta.json: %v", err)
	}
	autoBundle, err := SaveAutoAcceptMetadata(SaveAutoAcceptMetadataRequest{
		Row:        cleanRow,
		Task:       *task,
		EnvID:      "site_01",
		OperatorID: "op01",
		User:       user,
		Timing:     *timing,
	})
	if err != nil {
		t.Fatalf("SaveAutoAcceptMetadata cleaning legacy source: %v", err)
	}
	var autoMeta map[string]any
	if err := json.Unmarshal(autoBundle.Meta, &autoMeta); err != nil {
		t.Fatalf("unmarshal autoMeta: %v", err)
	}
	if autoMeta["source_recording_id"] != "" {
		t.Fatalf("expected auto accept cleaned legacy source_recording_id, got %v", autoMeta["source_recording_id"])
	}
	if _, hasConfirmed := autoMeta["source_recording_id_confirmed"]; hasConfirmed {
		t.Fatalf("auto accept should not set source_recording_id_confirmed, got %+v", autoMeta)
	}
}
