package netdisk

import (
	"os"
	"path/filepath"
	"regexp"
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

// DefaultManifestFilterByNames 返回严格适配 file-sync newIgnoreFileJudge 规则的文件名过滤列表。
// 重要：file-sync 内部按 strings.LastIndex(s, ".") 拼接 Go 正则后直接调用 regexp.MustCompile：
// - idx == 0（如 ".tmp"）：编译为 `.*\.tmp$`（后缀匹配，禁止传 ".*" 否则编译为 `.*\.*$` 过滤全部文件）
// - idx > 0（如 "Thumbs.db"）：把 "." 替换为 `\.` 后编译为 `^...$`（精确/正则匹配，禁止传 "*.tmp" 否则 `^*` panic）
// - idx < 0（无点字符）：编译为 `.*\.<s>$`（对目录名无效，目录排除统一走 ExcludePaths）
func DefaultManifestFilterByNames() []string {
	return []string{
		"(?i)[^/]*SYNC.mcap",
		".tmp",
		".temp",
		".bak",
		".log",
		".part",
		".crdownload",
		".qc_pass",
		".qc_fail",
		".DS_Store",
		".qc_upload.json",
		"meta.before-qc.json",
		"Thumbs.db",
		"thumbs.db",
		"desktop.ini",
	}
}

// compileFileSyncFilterPattern 复现 file-sync 内部 newIgnoreFileJudge 的正则编译逻辑（供校验与防回归单测使用）。
func compileFileSyncFilterPattern(raw string) (*regexp.Regexp, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil, nil
	}
	idx := strings.LastIndex(s, ".")
	var expr string
	switch {
	case idx > 0:
		expr = "^" + strings.ReplaceAll(s, ".", `\.`) + "$"
	case idx == 0:
		expr = ".*" + strings.ReplaceAll(s, ".", `\.`) + "$"
	default:
		expr = ".*" + `\.` + s + "$"
	}
	return regexp.Compile(expr)
}

// toFileSyncExactFilterName 将具体文件名转换为 file-sync FilterByNames 可安全编译的精确匹配项。
// file-sync 会自动将 "." 转义为 "\."，因此这里仅转义 "." 以外的正则元字符；仅支持含 "." 的文件名。
func toFileSyncExactFilterName(name string) string {
	name = strings.TrimSpace(name)
	if name == "" || strings.LastIndex(name, ".") < 0 {
		return ""
	}
	var b strings.Builder
	b.Grow(len(name) + 8)
	for i := 0; i < len(name); i++ {
		ch := name[i]
		switch ch {
		case '\\', '+', '*', '?', '(', ')', '|', '[', ']', '{', '}', '^', '$':
			b.WriteByte('\\')
		}
		b.WriteByte(ch)
	}
	candidate := b.String()
	if _, err := compileFileSyncFilterPattern(candidate); err != nil {
		return ""
	}
	return candidate
}

func isProtectedEpisodeAssetName(name string) bool {
	lower := strings.ToLower(strings.TrimSpace(name))
	return lower == "meta.json" || lower == "qc_record.json" || isNetdiskFinMcapName(lower)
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

// buildAlignedTaskExcludePaths 按 internal/uploader/manifest.go 与 library.go 的规则构建任务目录的网盘排除与过滤清单：
// 1. file-sync 的 ExcludePaths（IsNoSyncPath）作用于目录级排除：排除非白名单子目录、yujian、隐藏/临时/废目录、
//    含 .qc_fail 的不合格条目，以及允许上传条目内部的忽略子目录（如 <ep>/temp、<ep>/yujian）；
// 2. file-sync 的 FilterByNames（newIgnoreFileJudge）作用于文件级过滤：默认过滤 *.SYNC.mcap、隐藏标记、临时/日志等，
//    并将扫描发现的非常规非 *FIN.mcap（如 extra_raw.mcap）、其他隐藏文件以及任务根目录非核心散落文件追加为安全精确过滤项。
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

	defaultFilters := DefaultManifestFilterByNames()
	filterList := make([]string, 0, len(defaultFilters)+16)
	filterSeen := make(map[string]struct{}, len(defaultFilters)+16)
	defaultRegs := make([]*regexp.Regexp, 0, len(defaultFilters))
	for _, f := range defaultFilters {
		filterList = append(filterList, f)
		filterSeen[f] = struct{}{}
		if re, err := compileFileSyncFilterPattern(f); err == nil && re != nil {
			defaultRegs = append(defaultRegs, re)
		}
	}
	matchesDefaultFilter := func(name string) bool {
		for _, re := range defaultRegs {
			if re.MatchString(name) {
				return true
			}
		}
		return false
	}
	addFilterFile := func(name string) {
		if matchesDefaultFilter(name) {
			return
		}
		exact := toFileSyncExactFilterName(name)
		if exact == "" {
			return
		}
		if _, exists := filterSeen[exact]; exists {
			return
		}
		filterSeen[exact] = struct{}{}
		filterList = append(filterList, exact)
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
					if !isProtectedEpisodeAssetName(name) {
						addFilterFile(name)
					}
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

				// 递归检查允许上传的单条子目录：
				// - 忽略子目录加入 ExcludePaths；
				// - 非常规非 *FIN.mcap 与额外隐藏/忽略文件加入 FilterByNames，确保 file-sync 真实拦截。
				hasFail, hasFin, innerDirExcludes, innerFilterFiles := scanEpisodeExcludesAligned(fullTop, name)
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
				for _, rel := range innerDirExcludes {
					addExclude(rel)
				}
				for _, fn := range innerFilterFiles {
					addFilterFile(fn)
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

	if len(filterList) > len(defaultFilters) {
		extra := filterList[len(defaultFilters):]
		sort.Strings(extra)
	}

	return taskExcludeBuildResult{
		ExcludePaths:   out,
		FilterByNames:  filterList,
		BlockedSubdirs: blocked,
	}
}

func scanEpisodeExcludesAligned(episodeDir, topName string) (hasFail bool, hasFin bool, dirExcludes []string, filterFiles []string) {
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

			info, statErr := os.Lstat(fullPath)
			if statErr != nil {
				dirExcludes = append(dirExcludes, childRel)
				continue
			}
			if info.Mode()&os.ModeSymlink != 0 {
				if info.IsDir() {
					dirExcludes = append(dirExcludes, childRel)
				} else {
					filterFiles = append(filterFiles, name)
				}
				continue
			}
			if info.IsDir() {
				if isNetdiskIgnoredEntry(name) || strings.EqualFold(name, "yujian") {
					dirExcludes = append(dirExcludes, childRel)
					continue
				}
				walk(fullPath, childRel)
				continue
			}
			if !info.Mode().IsRegular() {
				filterFiles = append(filterFiles, name)
				continue
			}
			if isNetdiskIgnoredEntry(name) || strings.EqualFold(name, "yujian") {
				filterFiles = append(filterFiles, name)
				continue
			}
			if isNetdiskExcludedMcap(name) {
				filterFiles = append(filterFiles, name)
				continue
			}
			if isNetdiskFinMcapName(name) {
				hasFin = true
			}
		}
	}

	walk(episodeDir, topName)
	if hasFail {
		return true, false, nil, nil
	}
	return false, hasFin, dirExcludes, filterFiles
}

func normalizeExcludeRelPath(raw string) string {
	s := strings.TrimSpace(strings.ReplaceAll(raw, "\\", "/"))
	s = strings.Trim(s, "/")
	if s == "" || s == "." || s == ".." {
		return ""
	}
	return s
}
