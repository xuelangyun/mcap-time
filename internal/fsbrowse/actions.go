package fsbrowse

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// DeleteOptions 定义删除单条数据目录的具名参数
type DeleteOptions struct {
	TargetPath string // 待删除的数据目录路径
	RootPath   string // 当前扫描的根目录路径
	Level      string // 当前扫描识别的层级（root / batch / item）
}

// OpenDirectory 验证目录存在后在宿主机文件管理器中打开该目录
func OpenDirectory(targetPath string) error {
	trimmed := strings.TrimSpace(targetPath)
	if trimmed == "" {
		return fmt.Errorf("请提供有效的文件夹路径")
	}
	clean := filepath.Clean(trimmed)
	info, err := os.Stat(clean)
	if err != nil {
		return fmt.Errorf("访问文件夹失败: %w", err)
	}
	if !info.IsDir() {
		return fmt.Errorf("目标路径不是文件夹: %s", clean)
	}
	return openDirectoryOS(clean)
}

// DeleteDataDirectory 严格校验层级和路径边界后删除单条数据目录
func DeleteDataDirectory(opts DeleteOptions) error {
	rawTarget := strings.TrimSpace(opts.TargetPath)
	rawRoot := strings.TrimSpace(opts.RootPath)
	if rawTarget == "" || rawRoot == "" {
		return fmt.Errorf("删除路径或扫描根路径不能为空")
	}

	absTarget, err := filepath.Abs(filepath.Clean(rawTarget))
	if err != nil {
		return fmt.Errorf("解析目标路径失败: %w", err)
	}
	absRoot, err := filepath.Abs(filepath.Clean(rawRoot))
	if err != nil {
		return fmt.Errorf("解析根路径失败: %w", err)
	}

	// 使用 Lstat 防止沿符号链接误删外部目录
	info, err := os.Lstat(absTarget)
	if err != nil {
		return fmt.Errorf("访问目标目录失败: %w", err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("拒绝删除符号链接目录: %s", absTarget)
	}
	if !info.IsDir() {
		return fmt.Errorf("目标路径不是目录: %s", absTarget)
	}

	// 禁止删除磁盘根、系统一级目录及当前用户主目录
	parent := filepath.Dir(absTarget)
	if parent == absTarget {
		return fmt.Errorf("拒绝删除根目录: %s", absTarget)
	}
	if home, homeErr := os.UserHomeDir(); homeErr == nil && home != "" {
		if absHome, absErr := filepath.Abs(filepath.Clean(home)); absErr == nil && absTarget == absHome {
			return fmt.Errorf("拒绝删除用户主目录: %s", absTarget)
		}
	}

	rel, err := filepath.Rel(absRoot, absTarget)
	if err != nil {
		return fmt.Errorf("目标路径不在当前扫描目录下: %w", err)
	}
	if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return fmt.Errorf("拒绝删除扫描范围外的目录")
	}

	switch opts.Level {
	case "root":
		// 仅允许删除 <root>/<分组>/<数据目录>（恰好两级）
		parts := splitRelParts(rel)
		if len(parts) != 2 {
			return fmt.Errorf("仅允许删除任务分组下的单条数据目录")
		}
	case "batch":
		// 仅允许删除 <root>/<数据目录>（恰好一级）
		parts := splitRelParts(rel)
		if len(parts) != 1 {
			return fmt.Errorf("仅允许删除当前任务下的单条数据目录")
		}
	case "item":
		// 单条数据层级仅允许删除自身，且不可为磁盘根下直接一级目录
		if rel != "." {
			return fmt.Errorf("单条数据层级路径不匹配")
		}
		if filepath.Dir(parent) == parent {
			return fmt.Errorf("拒绝删除磁盘根目录下的直接一级目录: %s", absTarget)
		}
	default:
		return fmt.Errorf("未知的扫描层级，拒绝删除操作")
	}

	if err := os.RemoveAll(absTarget); err != nil {
		return fmt.Errorf("删除目录失败: %w", err)
	}
	return nil
}

// splitRelParts 将 filepath.Rel 的结果按路径分隔符拆分为有效段列表
func splitRelParts(rel string) []string {
	if rel == "" || rel == "." {
		return nil
	}
	raw := strings.Split(rel, string(filepath.Separator))
	parts := make([]string, 0, len(raw))
	for _, seg := range raw {
		if seg != "" && seg != "." {
			parts = append(parts, seg)
		}
	}
	return parts
}
