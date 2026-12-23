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
