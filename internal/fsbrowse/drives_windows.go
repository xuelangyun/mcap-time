//go:build windows

package fsbrowse

import (
	"fmt"
	"os"
)

// listRoots 枚举 Windows 本机可用盘符（A:\ 至 Z:\）
func listRoots() []DirEntry {
	roots := make([]DirEntry, 0, 8)
	for drive := 'A'; drive <= 'Z'; drive++ {
		rootPath := fmt.Sprintf("%c:\\", drive)
		info, err := os.Stat(rootPath)
		if err == nil && info.IsDir() {
			roots = append(roots, DirEntry{
				Name: fmt.Sprintf("%c:", drive),
				Path: rootPath,
			})
		}
	}
	return roots
}
