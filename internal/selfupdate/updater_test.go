package selfupdate

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func TestCompareVersion(t *testing.T) {
	cases := []struct {
		a, b string
		want int
	}{
		{"v0.0.160", "v0.0.159", 1},
		{"v0.0.159", "v0.0.160", -1},
		{"v0.0.160", "v0.0.160", 0},
		{"v1.2.10", "v1.2.9", 1},
		{"v0.0.160", "dev", 1},
		{"dev", "v0.0.160", -1},
	}
	for _, tc := range cases {
		if got := CompareVersion(tc.a, tc.b); got != tc.want {
			t.Fatalf("CompareVersion(%q, %q) = %d, want %d", tc.a, tc.b, got, tc.want)
		}
	}
}

func TestMirrorOrderAndApply(t *testing.T) {
	mirrors := buildMirrorOrder("https://my-proxy.example.com")
	if len(mirrors) < 2 {
		t.Fatalf("expected multiple mirrors, got %v", mirrors)
	}
	if mirrors[0] != "https://my-proxy.example.com/" {
		t.Fatalf("expected custom mirror first, got %q", mirrors[0])
	}
	if mirrors[len(mirrors)-1] != "" {
		t.Fatalf("expected direct GitHub fallback last, got %q", mirrors[len(mirrors)-1])
	}
	raw := "https://github.com/xuelangyun/mcap-time/releases/download/v0.0.160/mcap-time-windows-amd64.zip"
	got := applyMirror("https://gh-proxy.com", raw)
	want := "https://gh-proxy.com/" + raw
	if got != want {
		t.Fatalf("applyMirror = %q, want %q", got, want)
	}
}

func TestExpectedAssetName(t *testing.T) {
	if got := expectedAssetName("windows", "amd64"); got != "mcap-time-windows-amd64.zip" {
		t.Fatalf("windows/amd64 asset = %q", got)
	}
	if got := expectedAssetName("linux", "amd64"); got != "mcap-time-linux-amd64.tar.gz" {
		t.Fatalf("linux/amd64 asset = %q", got)
	}
	if got := expectedAssetName("darwin", "arm64"); got != "" {
		t.Fatalf("unsupported platform expected empty, got %q", got)
	}
}

func TestExtractTargetBinaryWindowsAndLinux(t *testing.T) {
	dir := t.TempDir()

	// 1. 测试 Windows .zip（PE 魔数 MZ）
	winPayload := make([]byte, minValidBinaryBytes+128)
	copy(winPayload, []byte{'M', 'Z', 0x90, 0x00})
	copy(winPayload[100:], []byte("WIN_NEW_MARKER"))

	zipPath := filepath.Join(dir, "pkg.zip")
	zf, err := os.Create(zipPath)
	if err != nil {
		t.Fatalf("create zip: %v", err)
	}
	zw := zip.NewWriter(zf)
	entry, err := zw.Create("mcap-time.exe")
	if err != nil {
		t.Fatalf("zip entry: %v", err)
	}
	if _, err := entry.Write(winPayload); err != nil {
		t.Fatalf("zip write: %v", err)
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("zip close: %v", err)
	}
	if err := zf.Close(); err != nil {
		t.Fatalf("file close: %v", err)
	}

	winStaged := filepath.Join(dir, "staged.exe")
	if err := extractTargetBinaryFor(zipPath, "mcap-time-windows-amd64.zip", winStaged, "windows"); err != nil {
		t.Fatalf("extract windows zip: %v", err)
	}
	// 跨平台校验：Linux 不允许解压 Windows .zip
	if err := extractTargetBinaryFor(zipPath, "mcap-time-windows-amd64.zip", filepath.Join(dir, "wrong-linux"), "linux"); err == nil {
		t.Fatalf("expected error when extracting .zip for linux")
	}

	// 2. 测试 Linux .tar.gz（ELF 魔数 \x7fELF）
	linuxPayload := make([]byte, minValidBinaryBytes+128)
	copy(linuxPayload, []byte{0x7f, 'E', 'L', 'F'})
	copy(linuxPayload[100:], []byte("LINUX_NEW_MARKER"))

	tgzPath := filepath.Join(dir, "pkg.tar.gz")
	tf, err := os.Create(tgzPath)
	if err != nil {
		t.Fatalf("create tgz: %v", err)
	}
	gw := gzip.NewWriter(tf)
	tw := tar.NewWriter(gw)
	if err := tw.WriteHeader(&tar.Header{
		Name:     "mcap-time",
		Mode:     0o755,
		Size:     int64(len(linuxPayload)),
		Typeflag: tar.TypeReg,
	}); err != nil {
		t.Fatalf("tar header: %v", err)
	}
	if _, err := tw.Write(linuxPayload); err != nil {
		t.Fatalf("tar write: %v", err)
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("tar close: %v", err)
	}
	if err := gw.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}
	if err := tf.Close(); err != nil {
		t.Fatalf("tgz file close: %v", err)
	}

	linuxStaged := filepath.Join(dir, "staged-linux")
	if err := extractTargetBinaryFor(tgzPath, "mcap-time-linux-amd64.tar.gz", linuxStaged, "linux"); err != nil {
		t.Fatalf("extract linux tar.gz: %v", err)
	}
	// 跨平台校验：Windows 不允许解压 Linux .tar.gz
	if err := extractTargetBinaryFor(tgzPath, "mcap-time-linux-amd64.tar.gz", filepath.Join(dir, "wrong-win.exe"), "windows"); err == nil {
		t.Fatalf("expected error when extracting .tar.gz for windows")
	}

	// 3. 测试当前宿主机平台的原子替换流程
	staged := linuxStaged
	wantMarker := []byte("LINUX_NEW_MARKER")
	if runtime.GOOS == "windows" {
		staged = winStaged
		wantMarker = []byte("WIN_NEW_MARKER")
	}
	targetExe := filepath.Join(dir, "mcap-time"+exeSuffix())
	if err := os.WriteFile(targetExe, []byte("OLD_VERSION"), 0o755); err != nil {
		t.Fatalf("write old exe: %v", err)
	}
	if err := replaceExecutable(targetExe, staged); err != nil {
		t.Fatalf("replaceExecutable: %v", err)
	}
	got, err := os.ReadFile(targetExe)
	if err != nil {
		t.Fatalf("read replaced exe: %v", err)
	}
	if !bytes.Contains(got, wantMarker) {
		t.Fatalf("replaced binary missing expected marker")
	}
	if runtime.GOOS == "windows" {
		if _, err := os.Stat(targetExe + ".old"); err != nil {
			t.Fatalf("expected .old backup on windows: %v", err)
		}
	}
}
