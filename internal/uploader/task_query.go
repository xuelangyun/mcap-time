package uploader

import (
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

var rePRTNumberExtract = regexp.MustCompile(`(?i)^PRT[\s_-]*(\d+)$`)

// collectTaskDirIssues 汇总当前条目列表中所有不符合严格命名规范的任务目录告警（按目录名与根路径稳定排序）
func collectTaskDirIssues(episodes []EpisodeRow) []TaskDirNameIssue {
	if len(episodes) == 0 {
		return nil
	}
	valCache := make(map[string]TaskDirNameValidation)
	byKey := make(map[string]*TaskDirNameIssue)
	keys := make([]string, 0)

	for _, ep := range episodes {
		taskDir := strings.TrimSpace(ep.Task)
		if taskDir == "" {
			if idx := strings.Index(ep.ID, "/"); idx > 0 {
				taskDir = strings.TrimSpace(ep.ID[:idx])
			}
		}
		if taskDir == "" {
			continue
		}
		val, cached := valCache[taskDir]
		if !cached {
			val = ValidateTaskDirName(taskDir)
			valCache[taskDir] = val
		}
		if val.Valid {
			continue
		}
		groupKey := ep.Root + "\x00" + taskDir
		issue, exists := byKey[groupKey]
		if !exists {
			dirPath := ""
			if ep.Directory != "" {
				dirPath = filepath.Dir(ep.Directory)
			} else if ep.Root != "" {
				dirPath = filepath.Join(ep.Root, taskDir)
			}
			issue = &TaskDirNameIssue{
				TaskDir:   taskDir,
				Root:      ep.Root,
				Directory: dirPath,
				Reason:    val.Reason,
				Suggested: val.Suggested,
			}
			byKey[groupKey] = issue
			keys = append(keys, groupKey)
		} else if ep.Status != "fail" && ep.Directory != "" && strings.Contains(strings.ToLower(issue.Directory), "fail_data") {
			// 优先指向原始 data_original 下的任务目录，便于一键打开目录手工改名
			issue.Directory = filepath.Dir(ep.Directory)
		}
		issue.TotalCount++
		if ep.Status == "pending" {
			issue.PendingCount++
		}
		if ep.Uploaded {
			issue.UploadedCount++
		}
	}
	if len(keys) == 0 {
		return nil
	}
	sort.Slice(keys, func(i, j int) bool {
		a, b := byKey[keys[i]], byKey[keys[j]]
		if a.TaskDir != b.TaskDir {
			return a.TaskDir < b.TaskDir
		}
		return a.Root < b.Root
	})
	out := make([]TaskDirNameIssue, 0, len(keys))
	for _, k := range keys {
		out = append(out, *byKey[k])
	}
	return out
}

func prtNumericOrder(id string) (int, bool) {
	m := rePRTNumberExtract.FindStringSubmatch(cleanNFKC(id))
	if len(m) != 2 {
		return 0, false
	}
	n, err := strconv.Atoi(m[1])
	if err != nil {
		return 0, false
	}
	return n, true
}

// filterCloudTasks 按任务编号、名称、场景或指令关键字检索云端任务清单（对齐 MCAP Inspector 采集信息搜索逻辑）
func filterCloudTasks(tasks []CloudTask, query string) []CloudTaskStandard {
	if len(tasks) == 0 {
		return nil
	}
	rawTokens := strings.Fields(cleanNFKC(query))
	tokens := make([]string, 0, len(rawTokens))
	for _, tok := range rawTokens {
		if k := normKey(tok); k != "" {
			tokens = append(tokens, k)
		}
	}
	queryKey := normKey(query)
	queryComp := taskCompareKey(query)

	type scoredTask struct {
		std   CloudTaskStandard
		score int
	}
	matched := make([]scoredTask, 0, len(tasks))
	for _, t := range tasks {
		std := cloudTaskStandardOf(t)
		if std.ID == "" && std.Name == "" {
			continue
		}
		idKey := normKey(std.ID)
		idComp := taskCompareKey(std.ID)
		haystack := normKey(std.ID + " " + idComp + " " + std.Name + " " + std.SceneName + " " + std.Instruction)
		if len(tokens) > 0 {
			ok := true
			for _, tok := range tokens {
				if !strings.Contains(haystack, tok) {
					ok = false
					break
				}
			}
			if !ok {
				continue
			}
		}
		score := 3
		if queryKey != "" {
			switch {
			case idKey == queryKey || idComp == queryComp || (idComp != "" && idComp == "prt"+queryKey):
				score = 0
			case strings.HasPrefix(idKey, queryKey) || strings.Contains(idKey, queryKey):
				score = 1
			case strings.Contains(normKey(std.Name), queryKey):
				score = 2
			}
		}
		matched = append(matched, scoredTask{std: std, score: score})
	}

	sort.SliceStable(matched, func(i, j int) bool {
		if matched[i].score != matched[j].score {
			return matched[i].score < matched[j].score
		}
		ni, oki := prtNumericOrder(matched[i].std.ID)
		nj, okj := prtNumericOrder(matched[j].std.ID)
		if oki && okj && ni != nj {
			return ni < nj
		}
		if matched[i].std.ID != matched[j].std.ID {
			return matched[i].std.ID < matched[j].std.ID
		}
		return matched[i].std.Name < matched[j].std.Name
	})

	out := make([]CloudTaskStandard, len(matched))
	for i := range matched {
		out[i] = matched[i].std
	}
	return out
}
