//go:build !windows

package uploader

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
)

var errDiskAlreadyOffline = errors.New("disk already offline")

var protectedUnixMountPoints = map[string]bool{
	"/":         true,
	"/boot":     true,
	"/boot/efi": true,
	"/home":     true,
	"/var":      true,
	"/usr":      true,
	"/etc":      true,
	"/tmp":      true,
	"/opt":      true,
	"/proc":     true,
	"/sys":      true,
	"/dev":      true,
	"/run":      true,
}

func isProtectedUnixMount(mountRoot, stateDir string) (bool, string) {
	clean := filepath.Clean(strings.TrimSpace(mountRoot))
	if clean == "" || protectedUnixMountPoints[clean] {
		return true, fmt.Sprintf("系统挂载点 %s 禁止安全卸载", clean)
	}
	if exePath, err := os.Executable(); err == nil {
		if exeInfo, err := os.Stat(exePath); err == nil {
			if exeSt, ok := exeInfo.Sys().(*syscall.Stat_t); ok {
				if mInfo, err := os.Stat(clean); err == nil {
					if mSt, ok := mInfo.Sys().(*syscall.Stat_t); ok && uint64(exeSt.Dev) == uint64(mSt.Dev) {
						return true, fmt.Sprintf("挂载点 %s 正在运行当前程序，无法安全卸载", clean)
					}
				}
			}
		}
	}
	if stateDir != "" {
		if sInfo, err := os.Stat(stateDir); err == nil {
			if sSt, ok := sInfo.Sys().(*syscall.Stat_t); ok {
				if mInfo, err := os.Stat(clean); err == nil {
					if mSt, ok := mInfo.Sys().(*syscall.Stat_t); ok && uint64(sSt.Dev) == uint64(mSt.Dev) {
						return true, fmt.Sprintf("挂载点 %s 存放当前程序数据库，无法安全卸载", clean)
					}
				}
			}
		}
	}
	return false, ""
}

func lookupLinuxBlockDevice(mountPoint string) string {
	f, err := os.Open("/proc/mounts")
	if err != nil {
		return ""
	}
	defer f.Close()
	target := filepath.Clean(mountPoint)
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) < 2 {
			continue
		}
		mp := strings.ReplaceAll(fields[1], `\040`, " ")
		if filepath.Clean(mp) == target {
			return fields[0]
		}
	}
	return ""
}

// ejectDiskForPath 在 Linux/macOS 下对指定目录所在外接磁盘执行安全卸载（及可选断电）。
func ejectDiskForPath(ctx context.Context, rootPath, stateDir string) (string, error) {
	clean := filepath.Clean(strings.TrimSpace(rootPath))
	if abs, err := filepath.Abs(clean); err == nil {
		clean = abs
	}
	info, err := os.Stat(clean)
	if err != nil {
		if os.IsNotExist(err) {
			return filepath.Base(clean), errDiskAlreadyOffline
		}
		return filepath.Base(clean), fmt.Errorf("无法访问目录 %s: %w", clean, err)
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return filepath.Base(clean), fmt.Errorf("无法识别目录 %s 所属挂载设备", clean)
	}
	mountRoot := findUnixMountRoot(clean, uint64(st.Dev))
	label := filepath.Base(mountRoot)
	if label == "" || label == "." || label == "/" {
		label = mountRoot
	}
	if protected, reason := isProtectedUnixMount(mountRoot, stateDir); protected {
		return label, errors.New(reason)
	}

	if runtime.GOOS == "darwin" {
		out, err := exec.CommandContext(ctx, "diskutil", "unmount", mountRoot).CombinedOutput()
		if err != nil {
			return label, fmt.Errorf("卸载磁盘 %s 失败: %s", label, strings.TrimSpace(string(out)))
		}
		return label, nil
	}

	devPath := lookupLinuxBlockDevice(mountRoot)
	if devPath != "" && strings.HasPrefix(devPath, "/dev/") {
		if udisks, err := exec.LookPath("udisksctl"); err == nil {
			out, err := exec.CommandContext(ctx, udisks, "unmount", "-b", devPath, "--no-user-interaction").CombinedOutput()
			if err != nil {
				msg := strings.TrimSpace(string(out))
				if msg == "" {
					msg = err.Error()
				}
				return label, fmt.Errorf("卸载磁盘 %s (%s) 失败：%s", label, devPath, msg)
			}
			// 尽力断电安全移除外接盘，失败不影响卸载成功结论
			_ = exec.CommandContext(ctx, udisks, "power-off", "-b", devPath, "--no-user-interaction").Run()
			return label, nil
		}
	}

	out, err := exec.CommandContext(ctx, "umount", mountRoot).CombinedOutput()
	if err != nil {
		msg := strings.TrimSpace(string(out))
		if msg == "" {
			msg = err.Error()
		}
		return label, fmt.Errorf("卸载挂载点 %s 失败：%s", mountRoot, msg)
	}
	return label, nil
}
