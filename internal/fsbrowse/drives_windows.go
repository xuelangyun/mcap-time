//go:build windows

package fsbrowse

import (
	"fmt"
	"os"
)

// detectExternalDataDirs 扫描可用盘符下满足 <盘符>:\rosbagdata\data_original 的数据目录（非系统盘优先）
func detectExternalDataDirs() []DirEntry {
	var found []DirEntry
	// 优先检测 D:~Z: 与 A:~B:（外挂移动硬盘/SSD 盘盒），最后检测 C:
	order := make([]rune, 0, 26)
	for drive := 'D'; drive <= 'Z'; drive++ {
		order = append(order, drive)
	}
	order = append(order, 'A', 'B', 'C')
	for _, drive := range order {
		rootPath := fmt.Sprintf("%c:\\", drive)
		if fullPath, ok := findRosbagDataOriginal(rootPath); ok {
			found = append(found, DirEntry{
				Name: fullPath,
				Path: fullPath,
			})
		}
	}
	return found
}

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
