package main

import (
	"context"
	"embed"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"runtime"
	"syscall"
	"time"

	"mcap-time/internal/server"
)

//go:embed web/*
var webFS embed.FS

func main() {
	addr := flag.String("addr", "127.0.0.1:0", "HTTP 服务监听地址（默认由操作系统自动分配空闲随机端口；局域网/服务器访问可设为 0.0.0.0:端口）")
	defaultRoot := flag.String("root", "", "界面自动加载的默认目录路径")
	workers := flag.Int("workers", 1, "MCAP 扫描并发协程数（默认 1 为顺序扫描，SSD 可适当调高）")
	flag.Parse()

	shutdownRequested := make(chan struct{}, 1)
	handler, err := server.NewHandler(server.Config{
		DefaultRoot:    *defaultRoot,
		DefaultWorkers: *workers,
		WebFS:          webFS,
		DesktopWindow:  runtime.GOOS == "linux",
		RequestShutdown: func() {
			select {
			case shutdownRequested <- struct{}{}:
			default:
			}
		},
	})
	if err != nil {
		log.Fatalf("初始化 HTTP 服务失败: %v", err)
	}

	srv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
	}

	// 先由操作系统分配空闲端口，避免固定端口与其他程序冲突。
	listener, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatalf("启动 HTTP 监听失败（%s）: %v", *addr, err)
	}
	listenAddr := listener.Addr().String()
	browserURL, err := makeBrowserURL(listenAddr)
	if err != nil {
		_ = listener.Close()
		log.Fatalf("解析浏览器访问地址失败: %v", err)
	}

	go func() {
		mode := "单线程顺序扫描"
		if *workers > 1 {
			mode = fmt.Sprintf("并发 %d 协程", *workers)
		}
		log.Printf("MCAP Time 已启动: %s （监听地址: %s，扫描模式: %s）", browserURL, listenAddr, mode)
		if err := srv.Serve(listener); err != nil && err != http.ErrServerClosed {
			log.Fatalf("HTTP 服务异常退出: %v", err)
		}
	}()

	go openBrowserWhenReady(browserURL)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	select {
	case sig := <-sigCh:
		log.Printf("收到系统退出信号 %v，正在安全关闭 HTTP 服务...", sig)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(ctx); err != nil {
			log.Printf("等待请求完成超时，正在关闭 HTTP 服务: %v", err)
			_ = srv.Close()
		}
	case <-shutdownRequested:
		log.Print("收到界面安全退出请求，正在等待当前请求完成...")
		if err := srv.Shutdown(context.Background()); err != nil {
			log.Printf("安全关闭 HTTP 服务失败: %v", err)
			_ = srv.Close()
		}
		log.Print("MCAP Time 已安全退出")
	}
}


// makeBrowserURL 将监听地址转换为本机浏览器可访问的 URL。
func makeBrowserURL(listenAddr string) (string, error) {
	host, port, err := net.SplitHostPort(listenAddr)
	if err != nil {
		return "", err
	}
	if host == "" {
		host = "127.0.0.1"
	} else if ip := net.ParseIP(host); ip != nil && ip.IsUnspecified() {
		host = "127.0.0.1"
	}
	return "http://" + net.JoinHostPort(host, port), nil
}

// openBrowserWhenReady 等待 HTTP 服务就绪后再调用系统默认浏览器。
func openBrowserWhenReady(pageURL string) {
	client := &http.Client{Timeout: time.Second}
	deadline := time.Now().Add(10 * time.Second)
	for {
		resp, err := client.Get(pageURL + "/api/config")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				if err := openBrowser(pageURL); err != nil {
					log.Printf("自动打开浏览器失败，请手动访问 %s: %v", pageURL, err)
				}
				return
			}
		}
		if time.Now().After(deadline) {
			log.Printf("等待服务就绪超时，请手动访问 %s", pageURL)
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// openBrowser 使用当前操作系统的默认浏览器打开页面。
func openBrowser(pageURL string) error {
	var cmd *exec.Cmd
	switch runtime.GOOS {
	case "windows":
		cmd = exec.Command("rundll32.exe", "url.dll,FileProtocolHandler", pageURL)
	case "darwin":
		cmd = exec.Command("open", pageURL)
	default:
		return openLinuxAppWindow(pageURL)
	}
	if err := cmd.Start(); err != nil {
		return err
	}
	go func() {
		if err := cmd.Wait(); err != nil {
			log.Printf("系统浏览器进程退出异常: %v", err)
		}
	}()
	return nil
}

// openLinuxAppWindow 优先使用 Chromium 系浏览器的应用窗口模式，避免打开普通浏览器标签页。
// 如果没有 Chromium 系浏览器，则尝试 Firefox 独立窗口，最后回退到系统默认浏览器。
func openLinuxAppWindow(pageURL string) error {
	appBrowsers := []string{
		"google-chrome-stable",
		"google-chrome",
		"chromium",
		"chromium-browser",
		"microsoft-edge-stable",
		"microsoft-edge",
		"brave-browser",
	}
	for _, name := range appBrowsers {
		browserPath, err := exec.LookPath(name)
		if err != nil {
			continue
		}
		cmd := exec.Command(browserPath,
			"--app="+pageURL,
			"--no-first-run",
			"--no-default-browser-check",
		)
		if err := startBrowserCommand(cmd); err != nil {
			return fmt.Errorf("启动 %s 应用窗口失败: %w", name, err)
		}
		log.Printf("已使用 %s 应用窗口打开 MCAP Time", name)
		return nil
	}

	if firefoxPath, err := exec.LookPath("firefox"); err == nil {
		cmd := exec.Command(firefoxPath, "--new-window", pageURL)
		if err := startBrowserCommand(cmd); err != nil {
			return fmt.Errorf("启动 Firefox 独立窗口失败: %w", err)
		}
		log.Print("已使用 Firefox 独立窗口打开 MCAP Time")
		return nil
	}

	cmd := exec.Command("xdg-open", pageURL)
	if err := startBrowserCommand(cmd); err != nil {
		return fmt.Errorf("调用系统默认浏览器失败: %w", err)
	}
	log.Print("已调用系统默认浏览器打开 MCAP Time")
	return nil
}

func startBrowserCommand(cmd *exec.Cmd) error {
	if err := cmd.Start(); err != nil {
		return err
	}
	go func() {
		if err := cmd.Wait(); err != nil {
			log.Printf("浏览器进程退出异常: %v", err)
		}
	}()
	return nil
}
