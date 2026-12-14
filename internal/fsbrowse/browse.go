package fsbrowse

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// DirEntry 描述单个可浏览的子目录或根入口
type DirEntry struct {
	Name string `json:"name"` // 显示名称
	Path string `json:"path"` // 完整路径
}

// ListResult 描述目录浏览接口的响应结构
type ListResult struct {
	CurrentPath string     `json:"currentPath"` // 当前所在目录路径
	ParentPath  string     `json:"parentPath"`  // 上级目录路径（空串表示回到根入口）
	IsRootList  bool       `json:"isRootList"`  // 当前是否处于盘符/根入口列表
	Entries     []DirEntry `json:"entries"`     // 子目录列表
}

// ListDirectories 列出指定路径下的所有子目录；传入空路径时返回系统根入口
func ListDirectories(targetPath string) (ListResult, error) {
	trimmed := strings.TrimSpace(targetPath)
	if trimmed == "" {
		return ListResult{
			IsRootList: true,
			Entries:    listRoots(),
		}, nil
	}

	clean := filepath.Clean(trimmed)
	info, err := os.Stat(clean)
	if err != nil {
		return ListResult{}, fmt.Errorf("访问目录失败: %w", err)
	}
	if !info.IsDir() {
		return ListResult{}, fmt.Errorf("指定路径不是目录: %s", clean)
	}

	rawEntries, err := os.ReadDir(clean)
	if err != nil {
		return ListResult{}, fmt.Errorf("读取目录内容失败: %w", err)
	}

	dirs := make([]DirEntry, 0, len(rawEntries))
	for _, entry := range rawEntries {
		// 跳过非目录项（含指向文件的符号链接）；对于目录符号链接通过 Stat 确认
		if !entry.IsDir() {
			if entry.Type()&os.ModeSymlink != 0 {
				subInfo, statErr := os.Stat(filepath.Join(clean, entry.Name()))
				if statErr != nil || !subInfo.IsDir() {
					continue
				}
			} else {
				continue
			}
		}
		name := entry.Name()
		dirs = append(dirs, DirEntry{
			Name: name,
			Path: filepath.Join(clean, name),
		})
	}

	sort.Slice(dirs, func(i, j int) bool {
		return strings.ToLower(dirs[i].Name) < strings.ToLower(dirs[j].Name)
	})

	parent := computeParentPath(clean)
	return ListResult{
		CurrentPath: clean,
		ParentPath:  parent,
		IsRootList:  false,
		Entries:     dirs,
	}, nil
}

// computeParentPath 计算规范化路径的上级目录；到达盘符根或 / 时返回空串以便回到根列表
func computeParentPath(clean string) string {
	parent := filepath.Dir(clean)
	if parent == clean {
		return ""
	}
	return parent
}
