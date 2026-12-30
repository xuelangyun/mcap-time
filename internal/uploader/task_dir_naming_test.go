package uploader

import (
	"path/filepath"
	"strings"
	"testing"
)

func TestValidateTaskDirName(t *testing.T) {
	validCases := []string{
		"PRT-507_site_105_op01",
		"PRT-544_site_001_op02",
		"PRT-1_site_0_op1",
		"PRT-1024_site_099_op12",
	}
	for _, name := range validCases {
		res := ValidateTaskDirName(name)
		if !res.Valid {
			t.Errorf("ValidateTaskDirName(%q) 应判为合法，实际失败：reason=%q suggested=%q", name, res.Reason, res.Suggested)
		}
		if res.Reason != "" || res.Suggested != "" {
			t.Errorf("ValidateTaskDirName(%q) 合法结果不应包含 reason/suggested：%#v", name, res)
		}
	}

	invalidCases := []struct {
		name          string
		wantSubstr    string
		wantSuggested string
	}{
		{
			name:          "PRT-507_sitte_105_op01",
			wantSubstr:    "site 拼写错误",
			wantSuggested: "PRT-507_site_105_op01",
		},
		{
			name:          "PRT-507_sisse_105_op01",
			wantSubstr:    "site 拼写错误",
			wantSuggested: "PRT-507_site_105_op01",
		},
		{
			name:          "PRT-507_siet_105_op01",
			wantSubstr:    "site 拼写错误",
			wantSuggested: "PRT-507_site_105_op01",
		},
		{
			name:          "PRT-115_site005_op01",
			wantSubstr:    "缺少下划线",
			wantSuggested: "PRT-115_site_005_op01",
		},
		{
			name:          "prt-507_Site_105_OP01",
			wantSubstr:    "大写",
			wantSuggested: "PRT-507_site_105_op01",
		},
		{
			name:          "PTR-507_site_105_op01",
			wantSubstr:    "任务前缀不规范",
			wantSuggested: "PRT-507_site_105_op01",
		},
		{
			name:          "PRT-507_site_105_op_01",
			wantSubstr:    "不应有分隔符",
			wantSuggested: "PRT-507_site_105_op01",
		},
		{
			name:          "PRT-507_105_op01",
			wantSubstr:    "缺少 \"site_\" 标识",
			wantSuggested: "PRT-507_site_105_op01",
		},
		{
			name:          "PRT-507_site_105_01",
			wantSubstr:    "缺少 \"op\" 标识",
			wantSuggested: "PRT-507_site_105_op01",
		},
		{
			name:          "PRT-507_site_105",
			wantSubstr:    "缺少采集员编号段",
			wantSuggested: "",
		},
		{
			name:          "random_folder",
			wantSubstr:    "缺少规范任务前缀",
			wantSuggested: "",
		},
	}
	for _, tc := range invalidCases {
		res := ValidateTaskDirName(tc.name)
		if res.Valid {
			t.Errorf("ValidateTaskDirName(%q) 应判为不规范，实际返回 Valid=true", tc.name)
			continue
		}
		if !strings.Contains(res.Reason, tc.wantSubstr) {
			t.Errorf("ValidateTaskDirName(%q) reason=%q，期望包含 %q", tc.name, res.Reason, tc.wantSubstr)
		}
		if res.Suggested != tc.wantSuggested {
			t.Errorf("ValidateTaskDirName(%q) suggested=%q，期望 %q", tc.name, res.Suggested, tc.wantSuggested)
		}
	}
}

func TestCollectTaskDirIssues(t *testing.T) {
	root := filepath.Join("E:", "rosbagdata", "data_original")
	failRoot := filepath.Join("E:", "rosbagdata", "fail_data")
	episodes := []EpisodeRow{
		{ID: "PRT-507_site_105_op01/ep1", Root: root, Task: "PRT-507_site_105_op01", Directory: filepath.Join(root, "PRT-507_site_105_op01", "ep1"), Status: "pending"},
		{ID: "PRT-507_sitte_105_op01/ep2", Root: root, Task: "PRT-507_sitte_105_op01", Directory: filepath.Join(failRoot, "PRT-507_sitte_105_op01", "ep2"), Status: "fail"},
		{ID: "PRT-507_sitte_105_op01/ep3", Root: root, Task: "PRT-507_sitte_105_op01", Directory: filepath.Join(root, "PRT-507_sitte_105_op01", "ep3"), Status: "pending"},
		{ID: "PRT-507_sitte_105_op01/ep4", Root: root, Task: "PRT-507_sitte_105_op01", Directory: filepath.Join(root, "PRT-507_sitte_105_op01", "ep4"), Status: "pass", Uploaded: true},
		{ID: "PRT-115_site005_op01/ep5", Root: root, Task: "PRT-115_site005_op01", Directory: filepath.Join(root, "PRT-115_site005_op01", "ep5"), Status: "pending"},
	}

	issues := collectTaskDirIssues(episodes)
	if len(issues) != 2 {
		t.Fatalf("期望 2 个异常任务目录，实际 %d: %#v", len(issues), issues)
	}
	if issues[0].TaskDir != "PRT-115_site005_op01" || issues[0].Suggested != "PRT-115_site_005_op01" || issues[0].TotalCount != 1 || issues[0].PendingCount != 1 {
		t.Errorf("第 1 项异常目录汇总不符：%#v", issues[0])
	}
	if issues[1].TaskDir != "PRT-507_sitte_105_op01" || issues[1].Suggested != "PRT-507_site_105_op01" || issues[1].TotalCount != 3 || issues[1].PendingCount != 1 || issues[1].UploadedCount != 1 {
		t.Errorf("第 2 项异常目录汇总不符：%#v", issues[1])
	}
	wantDir := filepath.Join(root, "PRT-507_sitte_105_op01")
	if issues[1].Directory != wantDir {
		t.Errorf("异常目录路径应优先指向 data_original：got=%q want=%q", issues[1].Directory, wantDir)
	}
}

func TestFilterCloudTasks(t *testing.T) {
	tasks := []CloudTask{
		{ID: "PRT-507", Name: "整理货架", SceneName: "商超", Instruction: "将商品摆正"},
		{ID: "PRT-050", Name: "叠衣服", SceneName: "家居", Instruction: "叠好T恤"},
		{ID: "PRT-5070", Name: "大件搬运", SceneName: "仓储", Instruction: "搬运纸箱"},
		{ID: "PRT-007", Name: "擦拭桌面", SceneName: "厨房", Instruction: "用抹布擦桌子"},
	}

	// 空查询按编号自然数值升序返回全部
	all := filterCloudTasks(tasks, "")
	if len(all) != 4 {
		t.Fatalf("期望返回 4 条任务，实际 %d", len(all))
	}
	if all[0].ID != "PRT-007" || all[1].ID != "PRT-050" || all[2].ID != "PRT-507" || all[3].ID != "PRT-5070" {
		t.Errorf("默认排序未按任务编号升序：%v", []string{all[0].ID, all[1].ID, all[2].ID, all[3].ID})
	}

	// 精确编号查询优先排第一
	byNum := filterCloudTasks(tasks, "507")
	if len(byNum) != 2 || byNum[0].ID != "PRT-507" || byNum[1].ID != "PRT-5070" {
		t.Errorf("按数字 507 查询排序不符：%#v", byNum)
	}

	// 带前导零忽略：搜 7 可命中 PRT-007
	byShortNum := filterCloudTasks(tasks, "PRT-7")
	if len(byShortNum) != 1 || byShortNum[0].ID != "PRT-007" {
		t.Errorf("按 PRT-7 查询应命中 PRT-007：%#v", byShortNum)
	}

	// 多关键词组合（场景 + 名称）
	byMulti := filterCloudTasks(tasks, "厨房 桌面")
	if len(byMulti) != 1 || byMulti[0].ID != "PRT-007" {
		t.Errorf("多关键词查询结果不符：%#v", byMulti)
	}
}
