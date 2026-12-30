package netdisk

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
)

// LocalEntry 描述网盘本地目录多选器中的单个目录或盘符项
type LocalEntry struct {
	Name    string `json:"name"`
	Path    string `json:"path"`
	IsDir   bool   `json:"isDir"`
	IsDrive bool   `json:"isDrive,omitempty"`
	Size    int64  `json:"size"`
	ModTime int64  `json:"modTime"`
}

// LocalBreadcrumb 描述本地路径面包屑节点
type LocalBreadcrumb struct {
	Name string `json:"name"`
	Path string `json:"path"`
}

// LocalQuickPath 描述本地快捷目录入口
type LocalQuickPath struct {
	Name string `json:"name"`
	Path string `json:"path"`
}

// LocalListResult 描述网盘本地目录浏览器的返回结果
type LocalListResult struct {
	CurrentPath string            `json:"currentPath"`
	ParentPath  string            `json:"parentPath"`
	IsRoot      bool              `json:"isRoot"`
	OS          string            `json:"os"`
	Breadcrumbs []LocalBreadcrumb `json:"breadcrumbs"`
	QuickPaths  []LocalQuickPath  `json:"quickPaths"`
	Entries     []LocalEntry      `json:"entries"`
}

// ListLocalFS 列出本地磁盘盘符或指定目录下的文件夹（支持关键字过滤与可选包含文件）
func ListLocalFS(dirPath string, includeFiles bool, keyword string) (*LocalListResult, error) {
	dirPath = strings.TrimSpace(dirPath)
	kw := strings.ToLower(strings.TrimSpace(keyword))

	res := &LocalListResult{
		OS:         runtime.GOOS,
		QuickPaths: defaultLocalQuickPaths(),
	}

	if dirPath == "" {
		if runtime.GOOS == "windows" {
			res.IsRoot = true
			res.Breadcrumbs = []LocalBreadcrumb{{Name: "此电脑", Path: ""}}
			res.Entries = listWindowsDrives(kw)
			return res, nil
		}
		dirPath = "/"
	}

	cleaned := normalizeLocalDirPath(dirPath)
	info, err := os.Stat(cleaned)
	if err != nil {
		return nil, fmt.Errorf("无法访问路径 %s: %w", cleaned, err)
	}
	if !info.IsDir() {
		cleaned = filepath.Dir(cleaned)
	}

	dirEntries, err := os.ReadDir(cleaned)
	if err != nil {
		return nil, fmt.Errorf("读取目录失败 %s: %w", cleaned, err)
	}

	entries := make([]LocalEntry, 0, len(dirEntries))
	for _, de := range dirEntries {
		name := de.Name()
		if kw != "" && !strings.Contains(strings.ToLower(name), kw) {
			continue
		}
		isDir := de.IsDir()
		if !isDir && !includeFiles {
			continue
		}
		fullPath := filepath.Join(cleaned, name)
		var size, modTime int64
		if fi, iErr := de.Info(); iErr == nil {
			size = fi.Size()
			modTime = fi.ModTime().Unix()
		}
		entries = append(entries, LocalEntry{
			Name:    name,
			Path:    fullPath,
			IsDir:   isDir,
			Size:    size,
			ModTime: modTime,
		})
	}

	sort.Slice(entries, func(i, j int) bool {
		if entries[i].IsDir != entries[j].IsDir {
			return entries[i].IsDir
		}
		return strings.ToLower(entries[i].Name) < strings.ToLower(entries[j].Name)
	})

	res.CurrentPath = cleaned
	res.ParentPath = computeLocalParentPath(cleaned)
	res.IsRoot = runtime.GOOS != "windows" && cleaned == "/"
	res.Breadcrumbs = buildLocalBreadcrumbs(cleaned)
	res.Entries = entries
	return res, nil
}

func normalizeLocalDirPath(p string) string {
	if runtime.GOOS == "windows" && len(p) == 2 && p[1] == ':' {
		return strings.ToUpper(p) + `\`
	}
	return filepath.Clean(p)
}

func computeLocalParentPath(cleaned string) string {
	if runtime.GOOS == "windows" {
		vol := filepath.VolumeName(cleaned)
		if vol != "" && (cleaned == vol+`\` || cleaned == vol) {
			return ""
		}
		parent := filepath.Dir(cleaned)
		if parent == cleaned {
			return ""
		}
		return parent
	}
	if cleaned == "/" {
		return "/"
	}
	return filepath.Dir(cleaned)
}

func buildLocalBreadcrumbs(cleaned string) []LocalBreadcrumb {
	var crumbs []LocalBreadcrumb
	if runtime.GOOS == "windows" {
		crumbs = append(crumbs, LocalBreadcrumb{Name: "此电脑", Path: ""})
		vol := filepath.VolumeName(cleaned)
		if vol == "" {
			return crumbs
		}
		root := vol + `\`
		crumbs = append(crumbs, LocalBreadcrumb{Name: vol, Path: root})
		rest := strings.Trim(strings.TrimPrefix(cleaned, root), `\`)
		if rest != "" {
			cur := root
			for seg := range strings.SplitSeq(rest, `\`) {
				if seg == "" {
					continue
				}
				cur = filepath.Join(cur, seg)
				crumbs = append(crumbs, LocalBreadcrumb{Name: seg, Path: cur})
			}
		}
		return crumbs
	}

	crumbs = append(crumbs, LocalBreadcrumb{Name: "/", Path: "/"})
	rest := strings.Trim(cleaned, "/")
	if rest != "" {
		cur := "/"
		for seg := range strings.SplitSeq(rest, "/") {
			if seg == "" {
				continue
			}
			cur = filepath.Join(cur, seg)
			crumbs = append(crumbs, LocalBreadcrumb{Name: seg, Path: cur})
		}
	}
	return crumbs
}

func listWindowsDrives(kw string) []LocalEntry {
	var drives []LocalEntry
	for c := 'A'; c <= 'Z'; c++ {
		root := fmt.Sprintf("%c:\\", c)
		fi, err := os.Stat(root)
		if err != nil || !fi.IsDir() {
			continue
		}
		name := fmt.Sprintf("本地磁盘 (%c:)", c)
		if kw != "" && !strings.Contains(strings.ToLower(name), kw) && !strings.Contains(strings.ToLower(root), kw) {
			continue
		}
		drives = append(drives, LocalEntry{
			Name:    name,
			Path:    root,
			IsDir:   true,
			IsDrive: true,
			ModTime: fi.ModTime().Unix(),
		})
	}
	return drives
}

func defaultLocalQuickPaths() []LocalQuickPath {
	var list []LocalQuickPath
	if runtime.GOOS == "windows" {
		list = append(list, LocalQuickPath{Name: "此电脑", Path: ""})
	} else {
		list = append(list, LocalQuickPath{Name: "根目录 /", Path: "/"})
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		list = append(list, LocalQuickPath{Name: "用户主目录", Path: home})
		for _, c := range []struct {
			label string
			sub   string
		}{
			{"桌面", "Desktop"},
			{"文档", "Documents"},
			{"下载", "Downloads"},
		} {
			p := filepath.Join(home, c.sub)
			if fi, err := os.Stat(p); err == nil && fi.IsDir() {
				list = append(list, LocalQuickPath{Name: c.label, Path: p})
			}
		}
	}
	if cwd, err := os.Getwd(); err == nil && cwd != "" {
		list = append(list, LocalQuickPath{Name: "当前目录", Path: cwd})
	}
	return list
}
