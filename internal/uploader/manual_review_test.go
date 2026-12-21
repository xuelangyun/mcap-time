package uploader

import (
	"os"
	"path/filepath"
	"testing"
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
