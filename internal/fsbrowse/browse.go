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
	CurrentPath      string     `json:"currentPath"`                // 当前所在目录路径
	ParentPath       string     `json:"parentPath"`                 // 上级目录路径（空串表示回到根入口）
	IsRootList       bool       `json:"isRootList"`                 // 当前是否处于盘符/根入口列表
	Entries          []DirEntry `json:"entries"`                    // 子目录列表
	DetectedDataDirs []DirEntry `json:"detectedDataDirs,omitempty"` // 自动识别到的外挂/磁盘 rosbagdata/data_original 目录
}

// findRosbagDataOriginal 检查指定挂载根目录下是否存在 rosbagdata/data_original 目录
func findRosbagDataOriginal(mountRoot string) (string, bool) {
	if strings.TrimSpace(mountRoot) == "" {
		return "", false
	}
	candidate := filepath.Join(mountRoot, "rosbagdata", "data_original")
	info, err := os.Stat(candidate)
	if err != nil || !info.IsDir() {
		return "", false
	}
	return filepath.Clean(candidate), true
}

// ListDirectoriesWithDetect 列出目录并同时探测所有盘符/挂载点下的 rosbagdata/data_original 目录
func ListDirectoriesWithDetect(targetPath string) (ListResult, error) {
	res, err := ListDirectories(targetPath)
	if err != nil {
		return res, err
	}
	if len(res.DetectedDataDirs) == 0 {
		res.DetectedDataDirs = detectExternalDataDirs()
	}
	return res, nil
}

// ListDirectories 列出指定路径下的所有子目录；传入空路径时返回系统根入口
func ListDirectories(targetPath string) (ListResult, error) {
	trimmed := strings.TrimSpace(targetPath)
	if trimmed == "" {
		return ListResult{
			IsRootList:       true,
			Entries:          listRoots(),
			DetectedDataDirs: detectExternalDataDirs(),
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
