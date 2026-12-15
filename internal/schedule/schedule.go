package schedule

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

const (
	// ScheduleFileName 为磁盘根目录排班文件名
	ScheduleFileName = "人员.txt"

	// 归属来源常量
	SourceDiskSchedule = "disk_schedule"
	SourceDBSchedule   = "db_schedule"
	SourceDirSuffix    = "dir_suffix"
	SourceUnassigned   = "unassigned"
	UnassignedOperator = "未分配"
)

var reDateToken = regexp.MustCompile(`^(\d{4})[-/.]?(\d{2})[-/.]?(\d{2})$`)

// Rule 描述单条人员工作时间排班规则
type Rule struct {
	ID           int64  `json:"id"`           // 数据库主键（仅库内规则有值）
	WorkDate     string `json:"workDate"`     // 适用日期（2006-01-02；为空表示默认排班）
	OperatorCode string `json:"operatorCode"` // 人员编号（如 op01）
	StartMinute  int    `json:"startMinute"`  // 开始分钟数（0..1439）
	EndMinute    int    `json:"endMinute"`    // 结束分钟数（1..1440；若小于 StartMinute 表示跨午夜）
	StartText    string `json:"startText"`    // 开始时间文本（如 08:00）
	EndText      string `json:"endText"`      // 结束时间文本（如 12:00）
	Source       string `json:"source"`       // 规则来源（disk_txt/manual/import）
	Note         string `json:"note"`         // 备注
	UpdatedAt    string `json:"updatedAt"`    // 更新时间
}

// AssignRequest 描述单条数据归属匹配的具名请求参数
type AssignRequest struct {
	OperateDate        string // 操作日期（2006-01-02）
	OperateSecondOfDay int    // 操作时间当天秒数（0..86399）
	HasOperateTime     bool   // 是否存在有效操作时间
	DirSuffix          string // 任务目录名提取的后缀人员编号（如 op02）
	DiskRules          []Rule // 磁盘 人员.txt 解析出的排班规则（优先）
	DBRules            []Rule // 数据库维护的排班规则（兜底）
}

// MatchResult 描述采集人员归属匹配结果
type MatchResult struct {
	OperatorCode string // 最终归属人员编号
	Source       string // 匹配来源（disk_schedule/db_schedule/dir_suffix/unassigned）
	MatchedRule  string // 命中的排班规则描述快照
	Uncovered    bool   // 存在排班规则但该条数据的操作时间未落入任何排班时间段
	Warning      string // 排班时间范围未覆盖提示
}

// ParseText 解析 人员.txt 文本为结构化排班规则列表，同时返回非致命格式告警
func ParseText(content string, source string) ([]Rule, []string, error) {
	cleaned := strings.TrimPrefix(content, "\ufeff")
	lines := strings.Split(cleaned, "\n")

	rules := make([]Rule, 0, len(lines))
	warnings := make([]string, 0)

	for idx, rawLine := range lines {
		lineNum := idx + 1
		line := strings.TrimSpace(strings.TrimSuffix(rawLine, "\r"))
		if line == "" || strings.HasPrefix(line, "#") || strings.HasPrefix(line, "//") {
			continue
		}

		// 移除行尾注释
		if hashIdx := strings.Index(line, "#"); hashIdx > 0 {
			line = strings.TrimSpace(line[:hashIdx])
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			warnings = append(warnings, fmt.Sprintf("第 %d 行格式无法识别，已跳过: %s", lineNum, rawLine))
			continue
		}

		workDate := ""
		operatorIdx := 0
		if parsedDate, ok := normalizeDateToken(fields[0]); ok {
			if len(fields) < 3 {
				warnings = append(warnings, fmt.Sprintf("第 %d 行缺少时间段，已跳过: %s", lineNum, rawLine))
				continue
			}
			workDate = parsedDate
			operatorIdx = 1
		}

		operatorCode := strings.TrimSpace(fields[operatorIdx])
		rangeExpr := strings.Join(fields[operatorIdx+1:], "")
		if operatorCode == "" || rangeExpr == "" {
			warnings = append(warnings, fmt.Sprintf("第 %d 行人员编号或时间段为空，已跳过", lineNum))
			continue
		}

		ranges := splitRangeList(rangeExpr)
		for _, item := range ranges {
			startMin, endMin, startTxt, endTxt, err := parseTimeRange(item)
			if err != nil {
				warnings = append(warnings, fmt.Sprintf("第 %d 行时段 %q 无效（%v），已跳过", lineNum, item, err))
				continue
			}
			rules = append(rules, Rule{
				WorkDate:     workDate,
				OperatorCode: operatorCode,
				StartMinute:  startMin,
				EndMinute:    endMin,
				StartText:    startTxt,
				EndText:      endTxt,
				Source:       source,
			})
		}
	}

	if len(rules) == 0 && len(warnings) > 0 {
		return nil, warnings, fmt.Errorf("未解析出任何有效排班规则（%s）", strings.Join(warnings, "; "))
	}
	return rules, warnings, nil
}

// StripDriveToRelativePath 剥离 Windows 盘符与前导斜杠，统一返回不含盘符的正斜杠相对路径
func StripDriveToRelativePath(targetPath string) string {
	clean := filepath.Clean(strings.TrimSpace(targetPath))
	if abs, err := filepath.Abs(clean); err == nil {
		clean = abs
	}
	vol := filepath.VolumeName(clean)
	trimmed := strings.TrimPrefix(clean, vol)
	trimmed = strings.TrimLeft(filepath.ToSlash(trimmed), "/")
	if trimmed == "" {
		return "."
	}
	return trimmed
}

// LoadDiskSchedule 按磁盘根目录 -> 扫描目录 -> 逐级父目录顺序探测并加载 人员.txt
func LoadDiskSchedule(scanPath string) ([]Rule, string, []string, bool, error) {
	cleanScan := filepath.Clean(strings.TrimSpace(scanPath))
	if abs, err := filepath.Abs(cleanScan); err == nil {
		cleanScan = abs
	}

	candidates := make([]string, 0, 6)
	addCandidate := func(dir string) {
		cleanDir := strings.TrimSpace(dir)
		if cleanDir == "" {
			return
		}
		p := filepath.Join(filepath.Clean(cleanDir), ScheduleFileName)
		for _, existing := range candidates {
			if strings.EqualFold(existing, p) {
				return
			}
		}
		candidates = append(candidates, p)
	}

	// Windows 盘符下最优先探测磁盘根目录的 人员.txt（如 E:\人员.txt）
	if vol := filepath.VolumeName(cleanScan); vol != "" {
		addCandidate(vol + string(filepath.Separator))
	}

	// 再依次探测当前扫描目录及逐级父目录
	cur := cleanScan
	for cur != "" && cur != "." {
		addCandidate(cur)
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		cur = parent
	}

	for _, candidate := range candidates {
		info, err := os.Stat(candidate)
		if err != nil || info.IsDir() {
			continue
		}
		data, err := os.ReadFile(candidate)
		if err != nil {
			return nil, candidate, nil, true, fmt.Errorf("读取排班文件 %s 失败: %w", candidate, err)
		}
		rules, warnings, err := ParseText(string(data), "disk_txt")
		if err != nil {
			return nil, candidate, warnings, true, err
		}
		return rules, candidate, warnings, true, nil
	}

	return nil, "", nil, false, nil
}

// AssignOperator 严格按 排班时段 -> 目录后缀 -> 未分配 的优先级判定采集人员归属
func AssignOperator(req AssignRequest) MatchResult {
	activeRules := req.DiskRules
	activeSource := SourceDiskSchedule
	if len(activeRules) == 0 {
		activeRules = req.DBRules
		activeSource = SourceDBSchedule
	}

	if req.HasOperateTime && len(activeRules) > 0 {
		if matched, ok := matchRuleSet(activeRules, req.OperateDate, req.OperateSecondOfDay); ok {
			return MatchResult{
				OperatorCode: matched.OperatorCode,
				Source:       activeSource,
				MatchedRule:  formatMatchedRule(matched),
			}
		}
	}

	suffix := strings.TrimSpace(req.DirSuffix)
	var out MatchResult
	if suffix != "" {
		out = MatchResult{
			OperatorCode: suffix,
			Source:       SourceDirSuffix,
		}
	} else {
		out = MatchResult{
			OperatorCode: UnassignedOperator,
			Source:       SourceUnassigned,
		}
	}

	if len(activeRules) > 0 {
		out.Uncovered = true
		out.Warning = buildUncoveredWarning(req, activeRules, out)
	}
	return out
}

func buildUncoveredWarning(req AssignRequest, activeRules []Rule, fallback MatchResult) string {
	fallbackText := "已归属「未分配」"
	if fallback.Source == SourceDirSuffix {
		fallbackText = fmt.Sprintf("已回退目录后缀「%s」", fallback.OperatorCode)
	}
	if !req.HasOperateTime {
		return fmt.Sprintf("无法解析文件夹操作时间，未能匹配排班时段；%s", fallbackText)
	}

	clockText := fmt.Sprintf("%02d:%02d:%02d", req.OperateSecondOfDay/3600, (req.OperateSecondOfDay%3600)/60, req.OperateSecondOfDay%60)
	dateLabel := req.OperateDate
	if dateLabel == "" {
		dateLabel = "未知日期"
	}
	summary := summarizeEffectiveRules(activeRules, req.OperateDate)
	return fmt.Sprintf("操作时间 %s %s 未落入排班范围（%s）；%s", dateLabel, clockText, summary, fallbackText)
}

func summarizeEffectiveRules(rules []Rule, operateDate string) string {
	var dateList []string
	var defaultList []string
	for _, r := range rules {
		item := fmt.Sprintf("%s %s-%s", r.OperatorCode, r.StartText, r.EndText)
		if r.WorkDate != "" {
			if r.WorkDate == operateDate {
				dateList = append(dateList, item)
			}
			continue
		}
		defaultList = append(defaultList, item)
	}
	chosen := append(dateList, defaultList...)
	if len(chosen) > 6 {
		return strings.Join(chosen[:6], "、") + fmt.Sprintf(" 等共 %d 条", len(chosen))
	}
	if len(chosen) == 0 {
		return "当日无适用时段"
	}
	return strings.Join(chosen, "、")
}

// matchRuleSet 先按具体日期排班匹配，未命中日期排班时再匹配默认排班
func matchRuleSet(rules []Rule, operateDate string, secOfDay int) (Rule, bool) {
	hasDateRules := false
	dateMatched := make([]Rule, 0, len(rules))
	defaultRules := make([]Rule, 0, len(rules))

	for _, rule := range rules {
		if rule.WorkDate != "" {
			if rule.WorkDate == operateDate {
				hasDateRules = true
				dateMatched = append(dateMatched, rule)
			}
			continue
		}
		defaultRules = append(defaultRules, rule)
	}

	if hasDateRules {
		if r, ok := matchBySecond(dateMatched, secOfDay); ok {
			return r, true
		}
	}
	return matchBySecond(defaultRules, secOfDay)
}

func matchBySecond(rules []Rule, secOfDay int) (Rule, bool) {
	// 优先匹配半开区间 [start, end)
	for _, r := range rules {
		if inTimeInterval(secOfDay, r.StartMinute*60, r.EndMinute*60, false) {
			return r, true
		}
	}
	// 其次兜底整点结束边界（如刚好 12:00:00）
	for _, r := range rules {
		if inTimeInterval(secOfDay, r.StartMinute*60, r.EndMinute*60, true) {
			return r, true
		}
	}
	return Rule{}, false
}

func inTimeInterval(sec int, startSec int, endSec int, includeEnd bool) bool {
	if startSec == endSec {
		return false
	}
	if startSec < endSec {
		if includeEnd {
			return sec >= startSec && sec <= endSec
		}
		return sec >= startSec && sec < endSec
	}
	// 跨午夜时段（如 22:00-02:00）
	if includeEnd {
		return sec >= startSec || sec <= endSec
	}
	return sec >= startSec || sec < endSec
}

func formatMatchedRule(r Rule) string {
	if r.WorkDate != "" {
		return fmt.Sprintf("%s %s %s-%s", r.WorkDate, r.OperatorCode, r.StartText, r.EndText)
	}
	return fmt.Sprintf("%s %s-%s", r.OperatorCode, r.StartText, r.EndText)
}

func normalizeDateToken(token string) (string, bool) {
	m := reDateToken.FindStringSubmatch(strings.TrimSpace(token))
	if len(m) != 4 {
		return "", false
	}
	year, _ := strconv.Atoi(m[1])
	month, _ := strconv.Atoi(m[2])
	day, _ := strconv.Atoi(m[3])
	if year < 2000 || month < 1 || month > 12 || day < 1 || day > 31 {
		return "", false
	}
	return fmt.Sprintf("%04d-%02d-%02d", year, month, day), true
}

func splitRangeList(expr string) []string {
	replacer := strings.NewReplacer("，", ",", "；", ",", ";", ",")
	normalized := replacer.Replace(expr)
	rawParts := strings.Split(normalized, ",")
	out := make([]string, 0, len(rawParts))
	for _, p := range rawParts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

func parseTimeRange(expr string) (int, int, string, string, error) {
	norm := strings.NewReplacer("：", ":", "至", "-", "~", "-", "～", "-", "—", "-").Replace(strings.TrimSpace(expr))
	parts := strings.Split(norm, "-")
	if len(parts) != 2 {
		return 0, 0, "", "", fmt.Errorf("缺少起止分隔符")
	}
	startMin, startTxt, err := parseClockMinute(parts[0], false)
	if err != nil {
		return 0, 0, "", "", err
	}
	endMin, endTxt, err := parseClockMinute(parts[1], true)
	if err != nil {
		return 0, 0, "", "", err
	}
	if startMin == endMin {
		return 0, 0, "", "", fmt.Errorf("开始与结束时间不能相同")
	}
	return startMin, endMin, startTxt, endTxt, nil
}

func parseClockMinute(raw string, allow24 bool) (int, string, error) {
	parts := strings.Split(strings.TrimSpace(raw), ":")
	if len(parts) != 2 {
		return 0, "", fmt.Errorf("时间格式应为 HH:MM")
	}
	hour, err := strconv.Atoi(parts[0])
	if err != nil {
		return 0, "", fmt.Errorf("小时无效")
	}
	minute, err := strconv.Atoi(parts[1])
	if err != nil {
		return 0, "", fmt.Errorf("分钟无效")
	}
	if hour == 24 && minute == 0 && allow24 {
		return 24 * 60, "24:00", nil
	}
	if hour < 0 || hour > 23 || minute < 0 || minute > 59 {
		return 0, "", fmt.Errorf("时间超出范围")
	}
	return hour*60 + minute, fmt.Sprintf("%02d:%02d", hour, minute), nil
}
