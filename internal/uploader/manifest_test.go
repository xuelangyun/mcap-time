package uploader

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestValidateEpisodeForUploadAndPrefix(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "PRT-544", "ep-001")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := ValidateEpisodeForUpload(EpisodeRow{
		ID:        "PRT-544/ep-001",
		UUID:      "ep-001",
		Directory: dir,
	}); err != nil {
		t.Fatalf("合法两级目录校验失败: %v", err)
	}

	if err := ValidateEpisodeForUpload(EpisodeRow{
		ID:        "ep-001",
		UUID:      "ep-001",
		Directory: dir,
	}); err == nil {
		t.Fatalf("单级目录应被拒绝")
	}

	if err := ValidateEpisodeForUpload(EpisodeRow{
		ID:        "OTHER/ep-001",
		UUID:      "ep-001",
		Directory: dir,
	}); err == nil {
		t.Fatalf("父目录名不匹配应被拒绝")
	}

	for _, valid := range []string{"supplier/task/uuid/", "a/b/"} {
		if !ValidUploadPrefix(valid) {
			t.Fatalf("合法前缀被误判无效: %s", valid)
		}
	}
	for _, bad := range []string{"", "a/b", "/a/b/", "a/../b/", "a\\b/", "a:b/"} {
		if ValidUploadPrefix(bad) {
			t.Fatalf("非法前缀未被拦截: %s", bad)
		}
	}
}

func TestCreateManifestFiltersAndReceipts(t *testing.T) {
	epDir := filepath.Join(t.TempDir(), "task_1", "20261217_100000_uuid")
	if err := os.MkdirAll(filepath.Join(epDir, "logs"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(epDir, "video.FIN.mcap"), []byte("mcap-data"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(epDir, "meta.json"), []byte(`{"episode-uuid":"20261217_100000_uuid"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(epDir, "qc_record.json"), []byte(`{"status":"pass"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	// 应被排除的文件与目录
	_ = os.WriteFile(filepath.Join(epDir, ".qc_pass"), nil, 0o600)
	_ = os.WriteFile(filepath.Join(epDir, "meta.before-qc.json"), []byte("{}"), 0o600)
	_ = os.WriteFile(filepath.Join(epDir, "temp.tmp"), []byte("tmp"), 0o600)
	_ = os.WriteFile(filepath.Join(epDir, "logs", "run.log"), []byte("log"), 0o600)

	cache := NewHashCache(16)
	manifest, err := CreateManifest(context.Background(), epDir, cache)
	if err != nil {
		t.Fatalf("生成 manifest 失败: %v", err)
	}
	if len(manifest) != 3 {
		t.Fatalf("期望 3 个有效文件，实际 %d: %+v", len(manifest), manifest)
	}
	if manifest[0].Path != "meta.json" || manifest[1].Path != "qc_record.json" || manifest[2].Path != "video.FIN.mcap" {
		t.Fatalf("manifest 排序或过滤异常: %+v", manifest)
	}

	// 写入并校验 .qc_upload.json 回执（验证 1ms 浮点精度兼容）
	finFile := filepath.Join(epDir, "video.FIN.mcap")
	receipt, err := WriteUploadReceipt(epDir, finFile, UploadConfirmation{
		UploadID:    "up-123",
		Prefix:      "sup/task_1/ep/",
		CompletedAt: time.Now().UTC().Format(time.RFC3339),
	})
	if err != nil {
		t.Fatalf("写入回执失败: %v", err)
	}
	got, err := ReadUploadReceipt(epDir, finFile)
	if err != nil || got == nil {
		t.Fatalf("读取回执失败: got=%v err=%v", got, err)
	}
	if got.UploadID != receipt.UploadID || got.Identity.RecordSHA256 == nil {
		t.Fatalf("回执内容不完整: %+v", got)
	}

	// 出现 .qc_fail 必须拦截
	if err := os.WriteFile(filepath.Join(epDir, ".qc_fail"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := CreateManifest(context.Background(), epDir, cache); err == nil {
		t.Fatalf("包含 .qc_fail 的目录未拦截")
	}
}
