//go:build !windows

package fsbrowse

import (
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// detectExternalDataDirs 扫描常见外挂磁盘挂载点（/media、/run/media、/mnt）下的 rosbagdata/data_original 目录
func detectExternalDataDirs() []DirEntry {
	seen := make(map[string]struct{})
	var found []DirEntry
	checkMount := func(mountDir string) {
		fullPath, ok := findRosbagDataOriginal(mountDir)
		if !ok {
			return
		}
		if _, dup := seen[fullPath]; dup {
			return
		}
		seen[fullPath] = struct{}{}
		found = append(found, DirEntry{
			Name: fullPath,
			Path: fullPath,
		})
	}

	// 1. /mnt/<disk>
	if entries, err := os.ReadDir("/mnt"); err == nil {
		for _, e := range entries {
			if e.IsDir() {
				checkMount(filepath.Join("/mnt", e.Name()))
			}
		}
	}
	// 2. /media/<disk> 及 /media/<user>/<disk>、/run/media/<user>/<disk>
	for _, base := range []string{"/media", "/run/media"} {
		level1, err := os.ReadDir(base)
		if err != nil {
			continue
		}
		for _, e1 := range level1 {
			if !e1.IsDir() {
				continue
			}
			p1 := filepath.Join(base, e1.Name())
			checkMount(p1)
			level2, err2 := os.ReadDir(p1)
			if err2 != nil {
				continue
			}
			for _, e2 := range level2 {
				if e2.IsDir() {
					checkMount(filepath.Join(p1, e2.Name()))
				}
			}
		}
	}

	sort.Slice(found, func(i, j int) bool {
		return strings.ToLower(found[i].Path) < strings.ToLower(found[j].Path)
	})
	return found
}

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
