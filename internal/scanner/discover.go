package scanner

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
)

const (
	// 数据来源桶常量
	BucketDataOriginal = "data_original"
	BucketFailData     = "fail_data"
	BucketCustom       = "custom"

	// 扫描与展开阶段需自动跳过的无关目录名
	ignoredDirName = "yujian"
)

// ScanTarget 描述展开后的待扫描物理目录及其来源桶
type ScanTarget struct {
	Path         string // 待扫描目录路径
	SourceBucket string // 来源桶（data_original/fail_data/custom）
}

// DiscoverScanTargets 展开用户输入路径列表，自动识别 data_original/fail_data、忽略 yujian 等无关目录，并按需联动同级 fail_data
func DiscoverScanTargets(rawPaths []string, autoIncludeFail bool) ([]ScanTarget, error) {
	targets := make([]ScanTarget, 0, len(rawPaths)*2)
	seen := make(map[string]struct{}, len(rawPaths)*2)

	addTarget := func(p string, bucket string) {
		clean := filepath.Clean(strings.TrimSpace(p))
		if clean == "" || clean == "." {
			return
		}
		if abs, err := filepath.Abs(clean); err == nil {
			clean = abs
		}
		key := clean
		if runtime.GOOS == "windows" {
			key = strings.ToLower(clean)
		}
		if _, exists := seen[key]; exists {
			return
		}
		seen[key] = struct{}{}
		targets = append(targets, ScanTarget{Path: clean, SourceBucket: bucket})
	}

	for _, raw := range rawPaths {
		clean := filepath.Clean(strings.TrimSpace(raw))
		if clean == "" || clean == "." {
			continue
		}
		info, err := os.Stat(clean)
		if err != nil {
			return nil, fmt.Errorf("访问路径 %s 失败: %w", clean, err)
		}
		if !info.IsDir() {
			return nil, fmt.Errorf("指定路径不是目录: %s", clean)
		}
		if hasIgnoredPathSegment(clean) {
			continue
		}

		// 情况 1：父目录（如 E:\rosbagdata）下包含 data_original 或 fail_data
		dataOrigSub := filepath.Join(clean, BucketDataOriginal)
		failDataSub := filepath.Join(clean, BucketFailData)
		hasDataOrig := isExistingDir(dataOrigSub)
		hasFailData := isExistingDir(failDataSub)
		if hasDataOrig || hasFailData {
			if hasDataOrig {
				addTarget(dataOrigSub, BucketDataOriginal)
			}
			if hasFailData && (autoIncludeFail || !hasDataOrig) {
				addTarget(failDataSub, BucketFailData)
			}
			continue
		}

		base := filepath.Base(clean)
		parentDir := filepath.Dir(clean)
		parentBase := filepath.Base(parentDir)
		grandParentDir := filepath.Dir(parentDir)
		grandParentBase := filepath.Base(grandParentDir)

		switch {
		case strings.EqualFold(base, BucketDataOriginal):
			addTarget(clean, BucketDataOriginal)
			if autoIncludeFail {
				siblingFail := filepath.Join(parentDir, BucketFailData)
				if isExistingDir(siblingFail) {
					addTarget(siblingFail, BucketFailData)
				}
			}
		case strings.EqualFold(base, BucketFailData):
			addTarget(clean, BucketFailData)
		case strings.EqualFold(parentBase, BucketDataOriginal):
			// 情况 2：用户选择了 data_original 下的单个任务目录
			addTarget(clean, BucketDataOriginal)
			if autoIncludeFail {
				siblingFailTask := filepath.Join(grandParentDir, BucketFailData, base)
				if isExistingDir(siblingFailTask) {
					addTarget(siblingFailTask, BucketFailData)
				}
			}
		case strings.EqualFold(parentBase, BucketFailData) || strings.EqualFold(grandParentBase, BucketFailData):
			addTarget(clean, BucketFailData)
		case strings.EqualFold(grandParentBase, BucketDataOriginal):
			addTarget(clean, BucketDataOriginal)
			if autoIncludeFail {
				siblingFailItem := filepath.Join(filepath.Dir(grandParentDir), BucketFailData, parentBase, base)
				if isExistingDir(siblingFailItem) {
					addTarget(siblingFailItem, BucketFailData)
				}
			}
		default:
			addTarget(clean, inferBucketFromPath(clean))
		}
	}

	return targets, nil
}

// inferBucketFromPath 根据路径段判断条目是否位于 fail_data 或 data_original 下
func inferBucketFromPath(dirPath string) string {
	slash := strings.ToLower(filepath.ToSlash(dirPath))
	for _, seg := range strings.Split(slash, "/") {
		if seg == BucketFailData {
			return BucketFailData
		}
		if seg == BucketDataOriginal {
			return BucketDataOriginal
		}
	}
	return BucketCustom
}

func isExistingDir(path string) bool {
	info, err := os.Stat(path)
	return err == nil && info.IsDir()
}

// isIgnoredDirName 判断目录名是否为扫描时应跳过的无关目录（不区分大小写）
func isIgnoredDirName(name string) bool {
	return strings.EqualFold(strings.TrimSpace(name), ignoredDirName)
}

// hasIgnoredPathSegment 判断路径任一层级是否包含需忽略的目录名
func hasIgnoredPathSegment(dirPath string) bool {
	slash := filepath.ToSlash(filepath.Clean(strings.TrimSpace(dirPath)))
	for _, seg := range strings.Split(slash, "/") {
		if isIgnoredDirName(seg) {
			return true
		}
	}
	return false
}
