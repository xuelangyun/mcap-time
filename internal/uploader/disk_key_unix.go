//go:build !windows

package uploader

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

// resolveDiskIdentity 根据目录所在挂载设备号解析磁盘分组键与挂载点标签（Linux/macOS 按 Stat_t.Dev 区分）
func resolveDiskIdentity(dirPath string) (string, string) {
	clean := filepath.Clean(strings.TrimSpace(dirPath))
	if abs, err := filepath.Abs(clean); err == nil {
		clean = abs
	}
	target := clean
	if realPath, err := filepath.EvalSymlinks(clean); err == nil {
		target = realPath
	}
	if info, err := os.Stat(target); err == nil {
		if st, ok := info.Sys().(*syscall.Stat_t); ok {
			dev := uint64(st.Dev)
			mountRoot := findUnixMountRoot(target, dev)
			label := filepath.Base(mountRoot)
			if mountRoot == "/" || label == "" || label == "." || label == "/" {
				label = "/"
			}
			return fmt.Sprintf("dev:%d", dev), label
		}
	}
	// 目录离线或不可访问时，按挂载路径前缀生成稳定分组键与标签
	trimmed := strings.TrimPrefix(filepath.ToSlash(clean), "/")
	parts := strings.Split(trimmed, "/")
	switch {
	case len(parts) >= 3 && (parts[0] == "media" || parts[0] == "run"):
		prefix := "/" + strings.Join(parts[:3], "/")
		return "mount:" + prefix, parts[2]
	case len(parts) >= 2 && (parts[0] == "mnt" || parts[0] == "Volumes"):
		prefix := "/" + strings.Join(parts[:2], "/")
		return "mount:" + prefix, parts[1]
	default:
		base := filepath.Base(clean)
		if base == "" || base == "." || base == "/" {
			base = "/"
		}
		return "path:" + clean, base
	}
}

func findUnixMountRoot(path string, dev uint64) string {
	cur := filepath.Clean(path)
	for {
		parent := filepath.Dir(cur)
		if parent == cur {
			return cur
		}
		pInfo, err := os.Stat(parent)
		if err != nil {
			return cur
		}
		pStat, ok := pInfo.Sys().(*syscall.Stat_t)
		if !ok || uint64(pStat.Dev) != dev {
			return cur
		}
		cur = parent
	}
}
