//go:build !windows

package fsbrowse

import (
	"fmt"
	"os/exec"
)

// openDirectoryOS 在 Unix/Linux 桌面环境下调用 xdg-open 打开指定目录
func openDirectoryOS(cleanPath string) error {
	bin, err := exec.LookPath("xdg-open")
	if err != nil {
		return fmt.Errorf("未找到 xdg-open，无桌面环境无法打开文件夹")
	}
	cmd := exec.Command(bin, cleanPath)
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("调用 xdg-open 打开文件夹失败: %w", err)
	}
	return nil
}
