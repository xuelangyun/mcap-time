package fsbrowse

import (
	"os"
	"path/filepath"
	"testing"
)

func TestDeleteDataDirectory_SafetyBoundaries(t *testing.T) {
	base := t.TempDir()
	rootDir := filepath.Join(base, "data_original")
	groupDir := filepath.Join(rootDir, "293120_460675")
	item1 := filepath.Join(groupDir, "20261209_095538_item1")
	item2 := filepath.Join(groupDir, "20261209_095538_item2")
	outside := filepath.Join(base, "outside_dir")

	for _, p := range []string{item1, item2, outside} {
		if err := os.MkdirAll(p, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(item1, "sample.FIN.mcap"), []byte("123"), 0o644); err != nil {
		t.Fatal(err)
	}

	// root 层级：拒绝删除 root 本身与一级分组目录
	if err := DeleteDataDirectory(DeleteOptions{TargetPath: rootDir, RootPath: rootDir, Level: "root"}); err == nil {
		t.Fatalf("root 层级不应允许删除 rootDir")
	}
	if err := DeleteDataDirectory(DeleteOptions{TargetPath: groupDir, RootPath: rootDir, Level: "root"}); err == nil {
		t.Fatalf("root 层级不应允许删除一级分组目录")
	}
	// 拒绝路径穿越到扫描目录之外
	if err := DeleteDataDirectory(DeleteOptions{TargetPath: outside, RootPath: rootDir, Level: "root"}); err == nil {
		t.Fatalf("不应允许删除扫描范围外的目录")
	}
	if err := DeleteDataDirectory(DeleteOptions{TargetPath: filepath.Join(rootDir, "..", "outside_dir"), RootPath: rootDir, Level: "batch"}); err == nil {
		t.Fatalf("不应允许通过 .. 越权删除")
	}
	// 拒绝未知层级
	if err := DeleteDataDirectory(DeleteOptions{TargetPath: item1, RootPath: rootDir, Level: "unknown"}); err == nil {
		t.Fatalf("未知层级应拒绝删除")
	}

	// root 层级：正常删除二级数据目录
	if err := DeleteDataDirectory(DeleteOptions{TargetPath: item1, RootPath: rootDir, Level: "root"}); err != nil {
		t.Fatalf("root 层级正常删除 item1 失败: %v", err)
	}
	if _, err := os.Stat(item1); !os.IsNotExist(err) {
		t.Fatalf("item1 应已被删除")
	}

	// batch 层级：正常删除一级数据目录
	if err := DeleteDataDirectory(DeleteOptions{TargetPath: item2, RootPath: groupDir, Level: "batch"}); err != nil {
		t.Fatalf("batch 层级正常删除 item2 失败: %v", err)
	}
	if _, err := os.Stat(item2); !os.IsNotExist(err) {
		t.Fatalf("item2 应已被删除")
	}

	// item 层级：正常删除自身
	item3 := filepath.Join(groupDir, "20261209_095538_item3")
	if err := os.MkdirAll(item3, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := DeleteDataDirectory(DeleteOptions{TargetPath: item3, RootPath: item3, Level: "item"}); err != nil {
		t.Fatalf("item 层级正常删除自身失败: %v", err)
	}
	if _, err := os.Stat(item3); !os.IsNotExist(err) {
		t.Fatalf("item3 应已被删除")
	}
}
