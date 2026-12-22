package uploader

import (
	"bytes"
	"context"
	"errors"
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

func TestCreateManifestExcludesNonFinMcap(t *testing.T) {
	epDir := filepath.Join(t.TempDir(), "task_1", "20261218_100000_uuid")
	if err := os.MkdirAll(filepath.Join(epDir, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(epDir, "video.FIN.mcap"), []byte("fin-data"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(epDir, "meta.json"), []byte(`{"episode-uuid":"20261218_100000_uuid"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(epDir, "qc_record.json"), []byte(`{"status":"pass"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(epDir, "metadata.yaml"), []byte("version: 1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	// 非 *FIN.mcap 的 .mcap 文件均应被排除（含大小写变体与子目录）
	for _, excluded := range []string{"video.SYNC.mcap", "raw.mcap", "CLIP.MCAP", filepath.Join("sub", "extra.mcap")} {
		if err := os.WriteFile(filepath.Join(epDir, excluded), []byte("ignored-mcap"), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	cache := NewHashCache(16)
	manifest, err := CreateManifest(context.Background(), epDir, cache)
	if err != nil {
		t.Fatalf("生成 manifest 失败: %v", err)
	}
	if len(manifest) != 4 {
		t.Fatalf("期望仅保留 4 个合法文件，实际 %d: %+v", len(manifest), manifest)
	}
	wantPaths := []string{"meta.json", "metadata.yaml", "qc_record.json", "video.FIN.mcap"}
	for i, want := range wantPaths {
		if manifest[i].Path != want {
			t.Fatalf("manifest[%d] 期望 %s，实际 %s", i, want, manifest[i].Path)
		}
	}

	// 验证独立文件名 FIN.mcap 以及多个 *FIN.mcap 同时保留（确保上游唯一性校验不漏报）
	multiDir := filepath.Join(t.TempDir(), "task_1", "20261218_100001_uuid")
	if err := os.MkdirAll(multiDir, 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(multiDir, "FIN.mcap"), []byte("fin-1"), 0o600)
	_ = os.WriteFile(filepath.Join(multiDir, "b_fin.mcap"), []byte("fin-2"), 0o600)
	_ = os.WriteFile(filepath.Join(multiDir, "b.SYNC.mcap"), []byte("sync"), 0o600)
	multiManifest, err := CreateManifest(context.Background(), multiDir, cache)
	if err != nil {
		t.Fatalf("多 FIN.mcap 目录生成 manifest 失败: %v", err)
	}
	if len(multiManifest) != 2 || multiManifest[0].Path != "FIN.mcap" || multiManifest[1].Path != "b_fin.mcap" {
		t.Fatalf("多 *FIN.mcap 未按预期全部保留: %+v", multiManifest)
	}
}

func TestComputeFileSHA256YieldsMidFileAndReleasesGate(t *testing.T) {
	filePath := filepath.Join(t.TempDir(), "large.FIN.mcap")
	// 写入超过两块 4 MiB 的数据，确保读块循环有机会中途检测让路
	data := bytes.Repeat([]byte("X"), 9*1024*1024)
	if err := os.WriteFile(filePath, data, 0o600); err != nil {
		t.Fatal(err)
	}

	gate := make(chan struct{}, 1)
	acquire := func(ctx context.Context) (func(), error) {
		gate <- struct{}{}
		return func() { <-gate }, nil
	}

	checks := 0
	cache := NewHashCache(16)
	_, hit, err := computeFileSHA256WithOptions(context.Background(), filePath, cache, fileHashOptions{
		acquire: acquire,
		shouldYield: func() bool {
			checks++
			// 前 3 次检查放行（含入锁前/后与首块前），读取第一块后触发让路
			return checks > 3
		},
	})
	if !errors.Is(err, errHashYielded) || hit {
		t.Fatalf("期望读块中途触发 errHashYielded，实际 hit=%v err=%v", hit, err)
	}
	// 验证门控锁已释放，不会阻塞活跃任务
	select {
	case gate <- struct{}{}:
		<-gate
	default:
		t.Fatalf("让路后磁盘哈希门控锁未释放")
	}

	// 活跃任务随后正常计算应成功并写入缓存，再查应命中缓存
	sum1, hit1, err := computeFileSHA256WithOptions(context.Background(), filePath, cache, fileHashOptions{acquire: acquire})
	if err != nil || hit1 || sum1 == "" {
		t.Fatalf("首次完整计算异常: hit=%v err=%v", hit1, err)
	}
	sum2, hit2, err := computeFileSHA256WithOptions(context.Background(), filePath, cache, fileHashOptions{acquire: acquire})
	if err != nil || !hit2 || sum2 != sum1 {
		t.Fatalf("二次查询应命中缓存: hit=%v sum=%s err=%v", hit2, sum2, err)
	}
}
