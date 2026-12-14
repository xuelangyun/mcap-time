//go:build linux

package main

import (
	"fmt"
	"os"
	"os/exec"
	"strings"
)

// launchInTerminalIfNeeded 在图形桌面环境中从文件管理器启动时，
// 将当前程序重新启动到独立终端窗口。返回 true 表示已成功交给终端启动。
func launchInTerminalIfNeeded() (bool, error) {
	if os.Getenv("MCAP_TIME_IN_TERMINAL") == "1" || hasInteractiveTerminal() {
		return false, nil
	}
	if os.Getenv("DISPLAY") == "" && os.Getenv("WAYLAND_DISPLAY") == "" {
		return false, nil
	}

	programPath, err := os.Executable()
	if err != nil {
		return false, fmt.Errorf("获取程序路径失败: %w", err)
	}
	args := os.Args[1:]

	type terminal struct {
		name string
		args func(string, []string) []string
	}
	terminals := []terminal{
		{name: "gnome-terminal", args: func(path string, args []string) []string {
			return append([]string{"--window", "--wait", "--", path}, args...)
		}},
		{name: "kgx", args: func(path string, args []string) []string {
			return append([]string{"--"}, append([]string{path}, args...)...)
		}},
		{name: "xfce4-terminal", args: func(path string, args []string) []string {
			return append([]string{"--disable-server", "--window", "--execute", path}, args...)
		}},
		{name: "mate-terminal", args: func(path string, args []string) []string {
			return append([]string{"--window", "--wait", "--", path}, args...)
		}},
		{name: "konsole", args: func(path string, args []string) []string {
			return append([]string{"--separate", "-e", path}, args...)
		}},
		{name: "x-terminal-emulator", args: func(path string, args []string) []string {
			return append([]string{"-e", path}, args...)
		}},
		{name: "xterm", args: func(path string, args []string) []string {
			return append([]string{"-e", path}, args...)
		}},
	}

	var launchErrors []string
	for _, item := range terminals {
		terminalPath, lookErr := exec.LookPath(item.name)
		if lookErr != nil {
			continue
		}
		cmd := exec.Command(terminalPath, item.args(programPath, args)...)
		cmd.Env = append(os.Environ(), "MCAP_TIME_IN_TERMINAL=1")
		if startErr := cmd.Start(); startErr != nil {
			launchErrors = append(launchErrors, item.name+": "+startErr.Error())
			continue
		}
		_ = cmd.Process.Release()
		return true, nil
	}
	if len(launchErrors) > 0 {
		return false, fmt.Errorf("未能启动可用终端：%s", strings.Join(launchErrors, "；"))
	}
	return false, fmt.Errorf("未找到终端模拟器，请安装 gnome-terminal、xfce4-terminal 或 xterm")
}

// hasInteractiveTerminal 判断当前进程是否已在交互式终端中运行。
func hasInteractiveTerminal() bool {
	cmd := exec.Command("sh", "-c", "test -t 0 && test -t 1 && test -t 2")
	return cmd.Run() == nil
}
