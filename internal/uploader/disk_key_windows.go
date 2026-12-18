//go:build windows

package uploader

import (
	"path/filepath"
	"strings"
)

// resolveDiskIdentity 根据目录路径解析所属挂载磁盘的归一化分组键与展示标签（Windows 按盘符或 UNC 卷区分）
func resolveDiskIdentity(dirPath string) (string, string) {
	clean := filepath.Clean(strings.TrimSpace(dirPath))
	if abs, err := filepath.Abs(clean); err == nil {
		clean = abs
	}
	target := clean
	if realPath, err := filepath.EvalSymlinks(clean); err == nil {
		target = realPath
	}
	vol := strings.TrimSpace(filepath.VolumeName(target))
	if vol == "" {
		vol = strings.TrimSpace(filepath.VolumeName(clean))
	}
	if vol != "" {
		if len(vol) == 2 && vol[1] == ':' {
			return strings.ToLower(vol), strings.ToUpper(vol)
		}
		return strings.ToLower(vol), vol
	}
	return "local", "本地磁盘"
}
