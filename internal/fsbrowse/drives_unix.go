//go:build !windows

package fsbrowse

import (
	"os"
)

// listRoots 返回 Unix/Linux 系统的根目录与用户主目录入口
func listRoots() []DirEntry {
	roots := []DirEntry{
		{Name: "/ (根目录)", Path: "/"},
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" && home != "/" {
		if info, statErr := os.Stat(home); statErr == nil && info.IsDir() {
			roots = append(roots, DirEntry{
				Name: "主目录 (" + home + ")",
				Path: home,
			})
		}
	}
	return roots
}
