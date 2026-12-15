package schedule

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestParseTextAndAssign(t *testing.T) {
	content := "\ufeff#人员编号 工作时间\r\nop01  8:00-12:00\r\nop02  13:00-18:00\r\n2026-12-10 op03 09:00-11:30,14:00-16:00\r\n"
	rules, warnings, err := ParseText(content, "disk_txt")
	if err != nil {
		t.Fatalf("解析排班失败: %v", err)
	}
	if len(warnings) != 0 {
		t.Fatalf("不应产生告警，实际: %v", warnings)
	}
	if len(rules) != 4 {
		t.Fatalf("期望 4 条规则，实际 %d", len(rules))
	}

	// 验证 09:55:38 命中 op01（即使目录后缀为 op02）
	res1 := AssignOperator(AssignRequest{
		OperateDate:        "2026-12-09",
		OperateSecondOfDay: 9*3600 + 55*60 + 38,
		HasOperateTime:     true,
		DirSuffix:          "op02",
		DiskRules:          rules,
	})
	if res1.OperatorCode != "op01" || res1.Source != SourceDiskSchedule {
		t.Fatalf("期望归属 op01 (disk_schedule)，实际: %+v", res1)
	}

	// 验证未命中任何排班时段时回退目录后缀并给出未覆盖提示
	res2 := AssignOperator(AssignRequest{
		OperateDate:        "2026-12-09",
		OperateSecondOfDay: 12*3600 + 30*60,
		HasOperateTime:     true,
		DirSuffix:          "op02",
		DiskRules:          rules,
	})
	if res2.OperatorCode != "op02" || res2.Source != SourceDirSuffix || !res2.Uncovered || !strings.Contains(res2.Warning, "12:30:00") {
		t.Fatalf("期望回退 op02 并触发未覆盖提示，实际: %+v", res2)
	}

	// 验证命中排班时段时 Uncovered 为 false
	if res1.Uncovered || res1.Warning != "" {
		t.Fatalf("命中排班时段不应产生未覆盖告警: %+v", res1)
	}

	// 验证指定日期规则优先级高于默认规则
	res3 := AssignOperator(AssignRequest{
		OperateDate:        "2026-12-10",
		OperateSecondOfDay: 10 * 3600,
		HasOperateTime:     true,
		DirSuffix:          "op02",
		DiskRules:          rules,
	})
	if res3.OperatorCode != "op03" || res3.Source != SourceDiskSchedule {
		t.Fatalf("期望按日期归属 op03，实际: %+v", res3)
	}
}

func TestLoadDiskScheduleAndRelativePath(t *testing.T) {
	root := t.TempDir()
	sub := filepath.Join(root, "rosbagdata", "data_original")
	if err := os.MkdirAll(sub, 0o755); err != nil {
		t.Fatalf("创建测试目录失败: %v", err)
	}
	if err := os.WriteFile(filepath.Join(root, ScheduleFileName), []byte("op01 8:00-12:00\n"), 0o600); err != nil {
		t.Fatalf("写入 人员.txt 失败: %v", err)
	}

	rules, filePath, _, found, err := LoadDiskSchedule(sub)
	if err != nil || !found || len(rules) != 1 {
		t.Fatalf("加载磁盘排班失败: found=%v, len=%d, err=%v", found, len(rules), err)
	}
	if filepath.Dir(filePath) != root {
		t.Fatalf("期望命中父级根目录排班文件，实际: %s", filePath)
	}

	rel := StripDriveToRelativePath(filepath.Join(sub, "ep1"))
	if strings.Contains(rel, ":") || strings.Contains(rel, `\`) {
		t.Fatalf("相对路径不应包含盘符或反斜杠: %s", rel)
	}
	if runtime.GOOS == "windows" {
		relWin := StripDriveToRelativePath(`E:\rosbagdata\data_original\PRT-544\ep1`)
		if relWin != "rosbagdata/data_original/PRT-544/ep1" {
			t.Fatalf("期望 rosbagdata/data_original/PRT-544/ep1，实际 %s", relWin)
		}
	}
}
