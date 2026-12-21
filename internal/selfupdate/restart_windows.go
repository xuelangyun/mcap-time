//go:build windows

package selfupdate

import (
	"errors"
	"os"
	"os/exec"
)

// RestartExecutable 在 Windows 下拉起已替换的新版可执行文件并继承原启动参数；
// 旧进程返回 nil 后安全退出，新进程启动时会异步清理遗留的 .old 文件。
func RestartExecutable(exePath string, args []string) error {
	if exePath == "" {
		return errors.New("可执行文件路径为空，无法拉起新版本")
	}
	cmd := exec.Command(exePath, args...)
	cmd.Stdin = os.Stdin
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return cmd.Start()
}
