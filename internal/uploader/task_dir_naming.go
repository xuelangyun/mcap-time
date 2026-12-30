package uploader

import (
	"fmt"
	"regexp"
	"strings"

	"golang.org/x/text/unicode/norm"
)

const (
	// TaskDirNamingFormatDesc 标准任务目录名格式说明（严格规则 A：强制 site_ 下划线）
	TaskDirNamingFormatDesc = "PRT-数字_site_数字_op数字（例如 PRT-507_site_105_op01）"
)

var (
	// reStrictTaskDir 严格任务目录命名正则：大写 PRT-数字 + _site_数字 + _op数字
	reStrictTaskDir = regexp.MustCompile(`^PRT-\d+_site_\d+_op\d+$`)

	// reLooseTaskDir 宽松分段解析正则：用于在校验失败时识别常见错拼（sitte/sisse/siet）、缺下划线、大小写与分隔符错误
	reLooseTaskDir = regexp.MustCompile(`^([A-Za-z]+)([-_\s]*)(\d+)([-_\s]+)([A-Za-z]+|场景)([-_\s]*)(\d+)([-_\s]+)([A-Za-z]+|采集员)([-_\s]*)(\d+)$`)

	// reMissingSiteWord 缺少 site 关键词的常见写法（如 PRT-507_105_op01）
	reMissingSiteWord = regexp.MustCompile(`^([A-Za-z]+)([-_\s]*)(\d+)([-_\s]+)(\d+)([-_\s]+)([A-Za-z]+|采集员)([-_\s]*)(\d+)$`)

	// reMissingOpWord 缺少 op 关键词的常见写法（如 PRT-507_site_105_01）
	reMissingOpWord = regexp.MustCompile(`^([A-Za-z]+)([-_\s]*)(\d+)([-_\s]+)([A-Za-z]+|场景)([-_\s]*)(\d+)([-_\s]+)(\d+)$`)

	// reHasPrtPrefix 检查是否以类似 PRT 开头
	reHasPrtPrefix = regexp.MustCompile(`(?i)^(?:PRT|PTR|RPT)[-_\s]*\d+`)
	// reHasSiteLike 检查是否包含类似 site 的段
	reHasSiteLike = regexp.MustCompile(`(?i)(?:^|[-_\s])(?:s[a-z]{1,6}|场景)[-_\s]*\d+`)
	// reHasOpLike 检查是否包含类似 op 的段
	reHasOpLike = regexp.MustCompile(`(?i)(?:^|[-_\s])(?:op[a-z]*|operator|collector|采集员)[-_\s]*\d+`)
)

// TaskDirNameValidation 描述单个任务目录名的严格规范校验结果
type TaskDirNameValidation struct {
	Valid     bool   // 是否完全符合 PRT-数字_site_数字_op数字
	Reason    string // 不合规时的具体原因说明
	Suggested string // 推断的规范目录名建议（无法确定时为空）
}

// ValidateTaskDirName 严格校验任务目录名是否满足 PRT-数字_site_数字_op数字（强制 site_ 下划线）
func ValidateTaskDirName(raw string) TaskDirNameValidation {
	if raw == "" || strings.TrimSpace(raw) == "" {
		return TaskDirNameValidation{
			Valid:  false,
			Reason: "任务目录名为空，须符合 " + TaskDirNamingFormatDesc,
		}
	}
	if reStrictTaskDir.MatchString(raw) {
		return TaskDirNameValidation{Valid: true}
	}

	var reasons []string
	trimmed := strings.TrimSpace(raw)
	if trimmed != raw {
		reasons = append(reasons, "目录名首尾包含多余空格")
	}
	normalized := strings.TrimSpace(norm.NFKC.String(raw))
	if normalized != trimmed {
		reasons = append(reasons, "包含全角字符或非常规空白符")
	}

	suggested := ""
	if m := reLooseTaskDir.FindStringSubmatch(normalized); len(m) == 12 {
		prtWord, prtSep, prtNum := m[1], m[2], m[3]
		sep1 := m[4]
		siteWord, siteSep, siteNum := m[5], m[6], m[7]
		sep2 := m[8]
		opWord, opSep, opNum := m[9], m[10], m[11]

		if prtWord != "PRT" || prtSep != "-" {
			if strings.EqualFold(prtWord, "PRT") && prtSep == "-" {
				reasons = append(reasons, fmt.Sprintf("任务前缀须为大写 \"PRT-\"（当前为 %q）", prtWord+prtSep))
			} else {
				reasons = append(reasons, fmt.Sprintf("任务前缀不规范（当前为 %q，应为 \"PRT-\"）", prtWord+prtSep))
			}
		}
		if sep1 != "_" {
			reasons = append(reasons, fmt.Sprintf("任务号与 site 之间须使用单个下划线 \"_\"（当前为 %q）", sep1))
		}
		if siteWord != "site" {
			if strings.EqualFold(siteWord, "site") {
				reasons = append(reasons, fmt.Sprintf("site 须全部小写（当前为 %q）", siteWord))
			} else {
				reasons = append(reasons, fmt.Sprintf("site 拼写错误（当前为 %q，应为 \"site\"）", siteWord))
			}
		}
		if siteSep != "_" {
			if siteSep == "" {
				reasons = append(reasons, fmt.Sprintf("site 与数字之间缺少下划线（应为 \"_site_%s\"）", siteNum))
			} else {
				reasons = append(reasons, fmt.Sprintf("site 与数字之间须使用单个下划线 \"_\"（当前为 %q）", siteSep))
			}
		}
		if sep2 != "_" {
			reasons = append(reasons, fmt.Sprintf("site 编号与 op 之间须使用单个下划线 \"_\"（当前为 %q）", sep2))
		}
		if opWord != "op" {
			if strings.EqualFold(opWord, "op") {
				reasons = append(reasons, fmt.Sprintf("op 须全部小写（当前为 %q）", opWord))
			} else {
				reasons = append(reasons, fmt.Sprintf("采集员前缀不规范（当前为 %q，应为 \"op\"）", opWord))
			}
		}
		if opSep != "" {
			reasons = append(reasons, fmt.Sprintf("op 与数字之间不应有分隔符（应为 \"_op%s\"）", opNum))
		}

		cand := fmt.Sprintf("PRT-%s_site_%s_op%s", prtNum, siteNum, opNum)
		if reStrictTaskDir.MatchString(cand) && cand != raw {
			suggested = cand
		}
	} else if m := reMissingSiteWord.FindStringSubmatch(normalized); len(m) == 10 {
		prtWord, prtSep, prtNum := m[1], m[2], m[3]
		siteNum := m[5]
		opWord, opSep, opNum := m[7], m[8], m[9]

		if prtWord != "PRT" || prtSep != "-" {
			reasons = append(reasons, fmt.Sprintf("任务前缀不规范（当前为 %q，应为 \"PRT-\"）", prtWord+prtSep))
		}
		reasons = append(reasons, fmt.Sprintf("缺少 \"site_\" 标识（应为 \"_site_%s\"）", siteNum))
		if opWord != "op" || opSep != "" {
			reasons = append(reasons, fmt.Sprintf("采集员段不规范（应为 \"_op%s\"）", opNum))
		}
		cand := fmt.Sprintf("PRT-%s_site_%s_op%s", prtNum, siteNum, opNum)
		if reStrictTaskDir.MatchString(cand) && cand != raw {
			suggested = cand
		}
	} else if m := reMissingOpWord.FindStringSubmatch(normalized); len(m) == 10 {
		prtWord, prtSep, prtNum := m[1], m[2], m[3]
		siteWord, siteSep, siteNum := m[5], m[6], m[7]
		opNum := m[9]

		if prtWord != "PRT" || prtSep != "-" {
			reasons = append(reasons, fmt.Sprintf("任务前缀不规范（当前为 %q，应为 \"PRT-\"）", prtWord+prtSep))
		}
		if siteWord != "site" {
			reasons = append(reasons, fmt.Sprintf("site 拼写错误（当前为 %q，应为 \"site\"）", siteWord))
		}
		if siteSep != "_" {
			reasons = append(reasons, fmt.Sprintf("site 与数字之间须使用单个下划线（应为 \"_site_%s\"）", siteNum))
		}
		reasons = append(reasons, fmt.Sprintf("缺少 \"op\" 标识（应为 \"_op%s\"）", opNum))
		cand := fmt.Sprintf("PRT-%s_site_%s_op%s", prtNum, siteNum, opNum)
		if reStrictTaskDir.MatchString(cand) && cand != raw {
			suggested = cand
		}
	} else {
		if !reHasPrtPrefix.MatchString(normalized) {
			reasons = append(reasons, "缺少规范任务前缀 \"PRT-数字\"")
		}
		if !reHasSiteLike.MatchString(normalized) {
			reasons = append(reasons, "缺少站点编号段 \"_site_数字\"")
		}
		if !reHasOpLike.MatchString(normalized) {
			reasons = append(reasons, "缺少采集员编号段 \"_op数字\"")
		}
		if len(reasons) == 0 {
			reasons = append(reasons, "格式不符合 "+TaskDirNamingFormatDesc)
		}
	}

	if len(reasons) == 0 {
		reasons = append(reasons, "格式不符合 "+TaskDirNamingFormatDesc)
	}
	return TaskDirNameValidation{
		Valid:     false,
		Reason:    strings.Join(reasons, "；"),
		Suggested: suggested,
	}
}
