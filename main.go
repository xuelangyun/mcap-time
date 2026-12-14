package main

import (
	"context"
	"embed"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"mcap-time/internal/server"
)

//go:embed web/*
var webFS embed.FS

func main() {
	addr := flag.String("addr", "127.0.0.1:8080", "HTTP 服务监听地址（局域网/服务器访问可设为 0.0.0.0:8080）")
	defaultRoot := flag.String("root", "", "界面自动加载的默认目录路径")
	workers := flag.Int("workers", 1, "MCAP 扫描并发协程数（默认 1 为顺序扫描，SSD 可适当调高）")
	flag.Parse()

	handler, err := server.NewHandler(server.Config{
		DefaultRoot:    *defaultRoot,
		DefaultWorkers: *workers,
		WebFS:          webFS,
	})
	if err != nil {
		log.Fatalf("初始化 HTTP 服务失败: %v", err)
	}

	srv := &http.Server{
		Addr:              *addr,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		mode := "单线程顺序扫描"
		if *workers > 1 {
			mode = fmt.Sprintf("并发 %d 协程", *workers)
		}
		log.Printf("MCAP 视频时长统计工具已启动: http://%s （扫描模式: %s）", *addr, mode)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("HTTP 服务异常退出: %v", err)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	<-sigCh

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(ctx)
}
