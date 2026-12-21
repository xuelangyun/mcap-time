//go:build !windows

package selfupdate

import (
	"errors"
	"os"
	"syscall"
)

// RestartExecutable 在 Linux/Unix 下通过 syscall.Exec 原地替换当前进程映像：
// 1. 避免替换文件后 /proc/self/exe 指向 "(deleted)" 导致拉起失败；
// 2. 保持原 PID 与终端会话不中断（兼容独立终端窗口及 systemd 托管）。
func RestartExecutable(exePath string, args []string) error {
	if exePath == "" {
		return errors.New("可执行文件路径为空，无法重启新版本")
	}
	argv := make([]string, 0, len(args)+1)
	argv = append(argv, exePath)
	argv = append(argv, args...)
	return syscall.Exec(exePath, argv, os.Environ())
}
