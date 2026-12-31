package netdisk

import (
	"os"
	"path/filepath"
	"sort"
	"strings"
)

const netdiskFailMarkerFile = ".qc_fail"

// isNetdiskFinMcapName 判断文件名是否为合法的 *FIN.mcap（与 internal/uploader/manifest.go 一致）
func isNetdiskFinMcapName(name string) bool {
	return strings.HasSuffix(strings.ToLower(name), "fin.mcap")
}

// isNetdiskExcludedMcap 判断普通文件是否为需排除的非 *FIN.mcap 的 MCAP 文件（如 *.SYNC.mcap 等）
func isNetdiskExcludedMcap(name string) bool {
	lower := strings.ToLower(name)
	return strings.HasSuffix(lower, ".mcap") && !strings.HasSuffix(lower, "fin.mcap")
}

// isNetdiskIgnoredDir 判断目录名是否为采集/上传一律跳过的杂项目录（与 internal/uploader/library.go 一致）
func isNetdiskIgnoredDir(name string) bool {
	return strings.HasPrefix(name, ".") || strings.EqualFold(name, "yujian")
}

// isNetdiskIgnoredEntry 判断文件或目录名是否需排除（与 internal/uploader/manifest.go 的 isIgnoredUploadEntry 严格一致）
func isNetdiskIgnoredEntry(name string) bool {
	if strings.HasPrefix(name, ".") {
		return true
	}
	lower := strings.ToLower(name)
	switch lower {
	case "meta.before-qc.json", "thumbs.db", "desktop.ini", "__macosx", "node_modules", "log", "logs", "cache", "tmp", "temp":
		return true
	}
	for _, ext := range []string{".tmp", ".temp", ".bak", ".log", ".part", ".crdownload"} {
		if strings.HasSuffix(lower, ext) {
			return true
		}
	}
	return false
}

// DefaultManifestFilterByNames 返回与 internal/uploader/manifest.go 对齐的 file-sync 文件名过滤规则。
// 作为监控期实时拦截的第二道保险，避免同步启动后新生成的隐藏/临时/SYNC.mcap 文件被监听上传。
func DefaultManifestFilterByNames() []string {
	return []string{
		".*",
		"*.SYNC.mcap",
		"*.sync.mcap",
		"meta.before-qc.json",
		"Thumbs.db",
		"thumbs.db",
		"desktop.ini",
		"__MACOSX",
		"node_modules",
		"yujian",
		"*.tmp",
		"*.temp",
		"*.bak",
		"*.log",
		"*.part",
		"*.crdownload",
	}
}

// taskExcludeBuildRequest 描述构建单任务目录网盘排除清单的具名入参
type taskExcludeBuildRequest struct {
	AllowedSubdirs []string // 允许上传的顶层单条子目录名白名单（如 pending + uploading）
	UseAllowList   bool     // true 时严格采用白名单：非白名单内的顶层子目录与所有任务根目录散落文件均排除
	BaseExcludes   []string // 已知需排除的顶层子目录名（未上传 OSS / 已传网盘 / 去重跳过 / 异常条目）
}

// taskExcludeBuildResult 描述与 manifest.go 严格对齐后的排除与过滤结果
type taskExcludeBuildResult struct {
	ExcludePaths   []string // 去重排序后的相对排除路径（POSIX '/' 分隔）
	FilterByNames  []string // 传给 file-sync 的文件名过滤规则
	BlockedSubdirs []string // 因包含 .qc_fail 不合格标记而被强制拦截的白名单子目录名
}

// buildAlignedTaskExcludePaths 按 internal/uploader/manifest.go 与 library.go 的规则构建任务目录的网盘排除清单：
// 1. 排除任务根目录下所有散落文件、非白名单子目录、yujian、隐藏/临时/杂项目录及无 FIN.mcap 的废目录；
// 2. 递归检查每个允许上传的单条子目录，若存在 .qc_fail 则整条禁止上传并记录到 BlockedSubdirs；
// 3. 将单条目录内的非 *FIN.mcap（如 *.SYNC.mcap）、隐藏文件（.qc_pass/.qc_upload.json 等）、临时/备份/日志、
//    忽略目录（temp/tmp/cache/log/logs/yujian 等）以及符号链接/非常规文件的精确相对路径加入 ExcludePaths。
func buildAlignedTaskExcludePaths(taskDirPath string, req taskExcludeBuildRequest) taskExcludeBuildResult {
	excludeMap := make(map[string]string) // lower(posix) -> original posix path
	addExclude := func(rel string) {
		norm := normalizeExcludeRelPath(rel)
		if norm == "" {
			return
		}
		key := strings.ToLower(norm)
		if _, exists := excludeMap[key]; !exists {
			excludeMap[key] = norm
		}
	}

	baseSet := make(map[string]struct{}, len(req.BaseExcludes))
	for _, sub := range req.BaseExcludes {
		norm := normalizeExcludeRelPath(sub)
		if norm == "" {
			continue
		}
		baseSet[strings.ToLower(norm)] = struct{}{}
		addExclude(norm)
	}

	allowSet := make(map[string]struct{}, len(req.AllowedSubdirs))
	for _, sub := range req.AllowedSubdirs {
		norm := normalizeExcludeRelPath(sub)
		if norm == "" {
			continue
		}
		allowSet[strings.ToLower(norm)] = struct{}{}
	}

	var blocked []string
	cleanTask := filepath.Clean(strings.TrimSpace(taskDirPath))
	if cleanTask != "" && cleanTask != "." {
		if topEntries, err := os.ReadDir(cleanTask); err == nil {
			for _, top := range topEntries {
				name := top.Name()
				if name == "" || name == "." || name == ".." {
					continue
				}
				fullTop := filepath.Join(cleanTask, name)
				info, statErr := os.Lstat(fullTop)
				if statErr != nil {
					addExclude(name)
					continue
				}
				// 任务根目录下的符号链接、散落普通文件及非常规文件一律排除（OSS 严格只认两级 task/uuid 目录）
				if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
					addExclude(name)
					continue
				}
				// 任务根目录下的隐藏目录、yujian、临时/缓存/日志目录一律排除
				if isNetdiskIgnoredDir(name) || isNetdiskIgnoredEntry(name) {
					addExclude(name)
					continue
				}

				lowName := strings.ToLower(name)
				if req.UseAllowList {
					if _, allowed := allowSet[lowName]; !allowed {
						addExclude(name)
						continue
					}
				} else {
					if _, excluded := baseSet[lowName]; excluded {
						addExclude(name)
						continue
					}
				}

				// 递归检查允许上传的单条子目录，精确排除 manifest.go 忽略的文件/目录与非 *FIN.mcap
				hasFail, hasFin, innerExcludes := scanEpisodeExcludesAligned(fullTop, name)
				if hasFail {
					// 包含 .qc_fail 不合格标记，整条禁止上传网盘
					addExclude(name)
					blocked = append(blocked, name)
					continue
				}
				if !req.UseAllowList && !hasFin {
					// 兜底模式下跳过不含任何 *FIN.mcap 的废目录/杂项目录
					addExclude(name)
					continue
				}
				for _, rel := range innerExcludes {
					addExclude(rel)
				}
			}
		}
	}

	out := make([]string, 0, len(excludeMap))
	for _, p := range excludeMap {
		out = append(out, p)
	}
	sort.Strings(out)
	sort.Strings(blocked)

	return taskExcludeBuildResult{
		ExcludePaths:   out,
		FilterByNames:  DefaultManifestFilterByNames(),
		BlockedSubdirs: blocked,
	}
}

func scanEpisodeExcludesAligned(episodeDir, topName string) (hasFail bool, hasFin bool, excludes []string) {
	var walk func(absDir, relPrefix string)
	walk = func(absDir, relPrefix string) {
		if hasFail {
			return
		}
		entries, err := os.ReadDir(absDir)
		if err != nil {
			return
		}
		for _, entry := range entries {
			if hasFail {
				return
			}
			name := entry.Name()
			if name == "" || name == "." || name == ".." {
				continue
			}
			if name == netdiskFailMarkerFile {
				hasFail = true
				return
			}
			childRel := relPrefix + "/" + name
			fullPath := filepath.Join(absDir, name)

			if isNetdiskIgnoredEntry(name) || strings.EqualFold(name, "yujian") {
				excludes = append(excludes, childRel)
				continue
			}

			info, statErr := os.Lstat(fullPath)
			if statErr != nil {
				excludes = append(excludes, childRel)
				continue
			}
			if info.Mode()&os.ModeSymlink != 0 {
				excludes = append(excludes, childRel)
				continue
			}
			if info.IsDir() {
				walk(fullPath, childRel)
				continue
			}
			if !info.Mode().IsRegular() {
				excludes = append(excludes, childRel)
				continue
			}
			if isNetdiskExcludedMcap(name) {
				excludes = append(excludes, childRel)
				continue
			}
			if isNetdiskFinMcapName(name) {
				hasFin = true
			}
		}
	}

	walk(episodeDir, topName)
	if hasFail {
		return true, false, nil
	}
	return false, hasFin, excludes
}

func normalizeExcludeRelPath(raw string) string {
	s := strings.TrimSpace(strings.ReplaceAll(raw, "\\", "/"))
	s = strings.Trim(s, "/")
	if s == "" || s == "." || s == ".." {
		return ""
	}
	return s
}
