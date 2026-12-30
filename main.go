package main

import (
	"context"
	"embed"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	"mcap-time/internal/cloudpg"
	"mcap-time/internal/netdisk"
	"mcap-time/internal/schedule"
	"mcap-time/internal/selfupdate"
	"mcap-time/internal/server"
	"mcap-time/internal/statsdb"
	"mcap-time/internal/uploader"
)

// appVersion 由构建阶段通过 -ldflags "-X main.appVersion=vX.Y.Z" 注入
var appVersion = "dev"

//go:embed web/*
var webFS embed.FS

// defaultScanWorkers 返回适配 SSD 的默认扫描并发度（按逻辑核心数钳位在 4~8）
func defaultScanWorkers() int {
	n := runtime.NumCPU()
	if n < 4 {
		return 4
	}
	if n > 8 {
		return 8
	}
	return n
}

func main() {
	// 启动时清理上一次 Windows 自我更新遗留的 .old 备份文件
	selfupdate.CleanupOldBinary()
	// Linux 图形文件管理器双击启动时，将程序重新启动到独立终端窗口。
	// 已在终端运行或由终端重新启动的进程不会重复打开终端。
	if launched, err := launchInTerminalIfNeeded(); err != nil {
		log.Printf("打开独立终端窗口失败: %v", err)
	} else if launched {
		return
	}

	addr := flag.String("addr", "127.0.0.1:0", "HTTP 服务监听地址（默认由操作系统自动分配空闲随机端口；局域网/服务器访问可设为 0.0.0.0:端口）")
	defaultRoot := flag.String("root", "", "界面自动加载的默认目录路径")
	workers := flag.Int("workers", defaultScanWorkers(), "MCAP 扫描并发协程数（默认按 CPU 核心数取 4~8，适配 SSD 并发读取；设为 1 可切回顺序扫描）")
	dbFlag := flag.String("db", "", "SQLite 统计数据库路径（默认程序同目录 mcap-time.db）")
	pgDSNFlag := flag.String("pg-dsn", "", "PostgreSQL 云端集中统计连接串（默认使用内置 10.20.100.10:5432 配置；设为 off 或 disabled 可完全关闭云端同步）")
	updateProxy := flag.String("update-proxy", os.Getenv("MCAP_TIME_UPDATE_PROXY"), "GitHub 自我更新优先使用的加速地址前缀（留空使用内置加速列表）")
	netdiskDaemonBin := flag.String("netdisk-daemon-bin", "", "网盘上传 file-sync 守护进程二进制路径（留空自动在程序目录与 mcap-time-upload 下探测）")
	flag.Parse()

	dbPath := resolveDefaultDBPath(*dbFlag)
	store, err := statsdb.Open(dbPath)
	if err != nil {
		log.Fatalf("初始化统计数据库失败（%s）: %v", dbPath, err)
	}
	defer func() {
		if closeErr := store.Close(); closeErr != nil {
			log.Printf("关闭统计数据库失败: %v", closeErr)
		}
	}()

	uploadStateDir := filepath.Join(filepath.Dir(dbPath), "mcap-time-upload")
	var netdiskMgr *netdisk.Manager
	var uploadMgr *uploader.Manager
	var incrementalHandoffMu sync.Mutex
	var incrementalHandoffTimer *time.Timer
	var incrementalHandoffDirs map[string]netdisk.OSSBatchTaskDir
	var incrementalHandoffCount int
	scheduleIncrementalNetdiskHandoff := func(info uploader.ActualUploadCompletedInfo) {
		if netdiskMgr == nil || uploadMgr == nil || uploadMgr.HasActiveBatch() {
			return
		}
		cfg := store.GetNetdiskConfig()
		if !cfg.AutoUploadAfterOSS {
			return
		}
		dir := strings.TrimSpace(info.Directory)
		if dir == "" {
			return
		}
		taskPath := filepath.Clean(filepath.Dir(dir))
		taskName := strings.TrimSpace(info.TaskDir)
		if taskName == "" {
			taskName = filepath.Base(taskPath)
		}
		taskKey := strings.ToLower(filepath.ToSlash(taskPath))

		var excludeSubdirs []string
		snap := uploadMgr.LibrarySnapshot()
		if len(snap.Episodes) > 0 {
			exSet := make(map[string]struct{})
			for _, ep := range snap.Episodes {
				epDir := strings.TrimSpace(ep.Directory)
				if epDir == "" || ep.Uploaded {
					continue
				}
				if strings.ToLower(filepath.ToSlash(filepath.Clean(filepath.Dir(epDir)))) == taskKey {
					sub := filepath.Base(filepath.Clean(epDir))
					if sub != "" && sub != "." && sub != ".." {
						exSet[sub] = struct{}{}
					}
				}
			}
			for sub := range exSet {
				excludeSubdirs = append(excludeSubdirs, sub)
			}
		}

		incrementalHandoffMu.Lock()
		if incrementalHandoffDirs == nil {
			incrementalHandoffDirs = make(map[string]netdisk.OSSBatchTaskDir)
		}
		td := incrementalHandoffDirs[taskKey]
		td.TaskDirPath = taskPath
		td.TaskDirName = taskName
		td.UploadedCount++
		td.ExcludeSubdirs = excludeSubdirs
		incrementalHandoffDirs[taskKey] = td
		incrementalHandoffCount++

		if incrementalHandoffTimer != nil {
			incrementalHandoffTimer.Stop()
		}
		incrementalHandoffTimer = time.AfterFunc(2*time.Second, func() {
			incrementalHandoffMu.Lock()
			if uploadMgr != nil && uploadMgr.HasActiveBatch() {
				incrementalHandoffTimer.Reset(2 * time.Second)
				incrementalHandoffMu.Unlock()
				return
			}
			dirsMap := incrementalHandoffDirs
			cnt := incrementalHandoffCount
			incrementalHandoffDirs = nil
			incrementalHandoffCount = 0
			incrementalHandoffTimer = nil
			incrementalHandoffMu.Unlock()

			if cnt == 0 || len(dirsMap) == 0 || netdiskMgr == nil || uploadMgr == nil {
				return
			}
			taskDirs := make([]netdisk.OSSBatchTaskDir, 0, len(dirsMap))
			for _, v := range dirsMap {
				taskDirs = append(taskDirs, v)
			}
			handoffCtx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
			defer cancel()
			res := netdiskMgr.TriggerAfterOSSBatch(handoffCtx, netdisk.OSSBatchCompletedInput{
				CompletedEpisodes: cnt,
				FailedEpisodes:    0,
				TaskDirs:          taskDirs,
			})
			if res.Status == "skipped_disabled" || res.Status == "skipped_empty" {
				return
			}
			if res.Status == "started" || res.Status == "all_duplicate" {
				uploadMgr.AppendLog("☁ 单条上传完成增量接力：" + res.Message)
			} else {
				uploadMgr.AppendLog("⚠ 单条上传完成增量接力：" + res.Message)
			}
			uploadMgr.BroadcastCustomEvent("netdisk_handoff", res)
		})
		incrementalHandoffMu.Unlock()
	}

	uploadMgr, err = uploader.NewManager(uploader.ManagerOptions{
		Store:              store,
		StateDir:           uploadStateDir,
		SyncLibraryToStats: true,
		OnUploaded: func(episodeID string, receipt uploader.UploadReceipt) {
			if store == nil || episodeID == "" {
				return
			}
			rawBytes, _ := json.Marshal(receipt)
			var recSHA string
			if receipt.Identity.RecordSHA256 != nil {
				recSHA = *receipt.Identity.RecordSHA256
			}
			if uErr := store.MarkEpisodeUploaded(statsdb.UploadReceiptUpdate{
				EpisodeID:          episodeID,
				UploadStatus:       receipt.Status,
				UploadID:           receipt.UploadID,
				UploadPrefix:       receipt.Prefix,
				UploadCompletedAt:  receipt.CompletedAt,
				UploadFinalFile:    receipt.Identity.FinalFile,
				UploadFinalSize:    receipt.Identity.Size,
				UploadRecordSHA256: recSHA,
				UploadReceiptRaw:   string(rawBytes),
			}); uErr != nil {
				log.Printf("同步更新 SQLite 上传状态失败（%s）: %v", episodeID, uErr)
			}
		},
		OnActualUploadCompleted: func(info uploader.ActualUploadCompletedInfo) {
			if store == nil || info.EpisodeID == "" {
				return
			}
			rawBytes, _ := json.Marshal(info.Receipt)
			var recSHA string
			if info.Receipt.Identity.RecordSHA256 != nil {
				recSHA = *info.Receipt.Identity.RecordSHA256
			}
			finFilesBytes, _ := json.Marshal(info.FinFiles)
			relPath := schedule.StripDriveToRelativePath(info.Directory)
			sourceBucket := "upload"
			if strings.Contains(relPath, "/data_original/") || strings.HasPrefix(relPath, "data_original/") {
				sourceBucket = "data_original"
			}
			if uErr := store.UpsertUploadedEpisode(statsdb.UploadedEpisodeIngestRequest{
				EpisodeID:          info.EpisodeID,
				RelativePath:       relPath,
				SourceBucket:       sourceBucket,
				TaskDir:            info.TaskDir,
				PrimaryFinFile:     info.PrimaryFinFile,
				FinFileSize:        info.FinFileSize,
				FinMtimeNS:         info.FinMtimeNS,
				GlobalStartNS:      info.GlobalStartNS,
				GlobalEndNS:        info.GlobalEndNS,
				GlobalDurationNS:   info.GlobalDurationNS,
				UploadStatus:       info.Receipt.Status,
				UploadID:           info.Receipt.UploadID,
				UploadPrefix:       info.Receipt.Prefix,
				UploadCompletedAt:  info.Receipt.CompletedAt,
				UploadFinalFile:    info.Receipt.Identity.FinalFile,
				UploadFinalSize:    info.Receipt.Identity.Size,
				UploadRecordSHA256: recSHA,
				UploadReceiptRaw:   string(rawBytes),
				MetaJSONRaw:        info.MetaJSONRaw,
				QCRecordRaw:        info.QCRecordRaw,
				FinFilesJSON:       string(finFilesBytes),
			}); uErr != nil {
				log.Printf("本次上传完成计入人员时长统计失败（%s）: %v", info.EpisodeID, uErr)
			}
			scheduleIncrementalNetdiskHandoff(info)
		},
	})
	if err != nil {
		log.Fatalf("初始化数据上传模块失败（%s）: %v", uploadStateDir, err)
	}
	defer uploadMgr.Close()

	netdiskMgr, err = netdisk.NewManager(netdisk.ManagerOptions{
		Store:     store,
		StateDir:  uploadStateDir,
		DaemonBin: *netdiskDaemonBin,
		AutoStart: true,
	})
	if err != nil {
		log.Printf("初始化网盘上传模块失败（已降级禁用）: %v", err)
	}
	defer func() {
		if netdiskMgr != nil {
			netdiskMgr.Close()
		}
	}()

	// 「数据上传」扫描/刷新/对账识别到已上传数据时，自动分配到网盘上传队列并异步计算哈希去重；
	// OSS 整批上传队列全部结束后，自动将已上传数据上传到网盘设置的目标路径（自动跳过哈希重复项）。
	if netdiskMgr != nil {
		uploadMgr.SetOnLibrarySynced(func(snap uploader.LibrarySnapshot) {
			uploaded := make([]netdisk.AssignedEpisodeInput, 0)
			unuploadedMap := make(map[string]map[string]struct{})
			taskDirPathByKey := make(map[string]string)

			for _, ep := range snap.Episodes {
				dir := strings.TrimSpace(ep.Directory)
				if dir == "" {
					continue
				}
				taskPath := filepath.Clean(filepath.Dir(dir))
				taskKey := strings.ToLower(filepath.ToSlash(taskPath))
				taskDirPathByKey[taskKey] = taskPath

				if ep.Uploaded {
					uploaded = append(uploaded, netdisk.AssignedEpisodeInput{
						ID:          ep.ID,
						EpisodeID:   ep.UUID,
						TaskDir:     ep.Task,
						TaskDirPath: taskPath,
						Directory:   dir,
						FileName:    ep.FileName,
						FilePath:    ep.File,
						FileSize:    ep.Size,
						MtimeMs:     ep.MtimeMs,
						Source:      "scan",
					})
				} else {
					sub := filepath.Base(filepath.Clean(dir))
					if sub != "" && sub != "." && sub != ".." {
						if unuploadedMap[taskKey] == nil {
							unuploadedMap[taskKey] = make(map[string]struct{})
						}
						unuploadedMap[taskKey][sub] = struct{}{}
					}
				}
			}

			excludes := make([]netdisk.TaskExcludeGroup, 0, len(unuploadedMap))
			for k, set := range unuploadedMap {
				subs := make([]string, 0, len(set))
				for sub := range set {
					subs = append(subs, sub)
				}
				excludes = append(excludes, netdisk.TaskExcludeGroup{
					TaskDirPath:    taskDirPathByKey[k],
					ExcludeSubdirs: subs,
				})
			}

			netdiskMgr.SyncAssignedEpisodes(netdisk.AssignedSyncRequest{
				Uploaded:           uploaded,
				UnuploadedByTask:   excludes,
				ReplaceAllExisting: true,
			})
		})

		uploadMgr.SetOnBatchCompleted(func(info uploader.BatchCompletedInfo) {
			taskDirs := make([]netdisk.OSSBatchTaskDir, 0, len(info.TaskDirs))
			for _, td := range info.TaskDirs {
				taskDirs = append(taskDirs, netdisk.OSSBatchTaskDir{
					TaskDirPath:    td.TaskDirPath,
					TaskDirName:    td.TaskDirName,
					UploadedCount:  td.UploadedCount,
					ExcludeSubdirs: td.ExcludeSubdirs,
				})
			}
			handoffCtx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
			defer cancel()
			res := netdiskMgr.TriggerAfterOSSBatch(handoffCtx, netdisk.OSSBatchCompletedInput{
				CompletedEpisodes: info.CompletedEpisodes,
				FailedEpisodes:    info.FailedEpisodes,
				TaskDirs:          taskDirs,
			})
			if res.Status == "skipped_disabled" || res.Status == "skipped_empty" {
				return
			}
			if res.Status == "started" || res.Status == "all_duplicate" {
				uploadMgr.AppendLog("☁ " + res.Message)
			} else {
				uploadMgr.AppendLog("⚠ " + res.Message)
			}
			uploadMgr.BroadcastCustomEvent("netdisk_handoff", res)
		})
	}

	var cloudPG *cloudpg.Manager
	if pgDSN := cloudpg.ResolveDSN(*pgDSNFlag); pgDSN == "" {
		log.Print("云端 PostgreSQL 同步已关闭（-pg-dsn / MCAP_PG_DSN 设为 off/disabled）")
	} else {
		cloudPG = cloudpg.NewManager(cloudpg.ManagerOptions{
			Store:            store,
			DSN:              pgDSN,
			AppVersion:       appVersion,
			OnEpisodesSynced: uploadMgr.NotifyPGSynced,
			LiveTransferProvider: func() cloudpg.LiveTransferReport {
				src := uploadMgr.CaptureLiveTransferReport()
				items := make([]cloudpg.LiveTransferItem, 0, len(src.Items))
				for _, it := range src.Items {
					items = append(items, cloudpg.LiveTransferItem{
						EpisodeID:           it.EpisodeID,
						Status:              it.Status,
						Progress:            it.Progress,
						TransferredBytes:    it.TransferredBytes,
						TotalBytes:          it.TotalBytes,
						SpeedBytesPerSecond: it.SpeedBytesPerSecond,
						CurrentFile:         it.CurrentFile,
					})
				}
				return cloudpg.LiveTransferReport{
					Account: cloudpg.CloudAccountBrief{
						UserID:       src.Account.UserID,
						Username:     src.Account.Username,
						Supplier:     src.Account.Supplier,
						SupplierAbbr: src.Account.SupplierAbbr,
					},
					ActiveUploads: src.ActiveUploads,
					QueuedUploads: src.QueuedUploads,
					TotalSpeedBPS: src.TotalSpeedBPS,
					Items:         items,
				}
			},
		})
		defer cloudPG.Close()
	}

	// 将 PostgreSQL 内网互斥租约协调器注入网盘管理器：确保同一时间仅有一台客户端使用内网 Hosts，否则自动回落公网上传
	if netdiskMgr != nil {
		if cloudPG != nil {
			netdiskMgr.SetIntranetLeaseCoordinator(pgNetdiskLeaseAdapter{pg: cloudPG})
		} else {
			netdiskMgr.SetIntranetLeaseCoordinator(netdisk.DisabledIntranetLeaseCoordinator())
		}
	}

	shutdownRequested := make(chan struct{}, 1)
	restartRequested := make(chan struct{}, 1)
	updateMgr := selfupdate.NewManager(selfupdate.Config{
		CurrentVersion: appVersion,
		DefaultProxy:   *updateProxy,
		IsBusy: func() (bool, string) {
			if busy, reason := uploadMgr.BusyStatus(); busy {
				return true, reason
			}
			if netdiskMgr != nil {
				return netdiskMgr.BusyStatus()
			}
			return false, ""
		},
		OnRestart: func() {
			select {
			case restartRequested <- struct{}{}:
			default:
			}
		},
	})
	handler, err := server.NewHandler(server.Config{
		DefaultRoot:    *defaultRoot,
		DefaultWorkers: *workers,
		WebFS:          webFS,
		Store:          store,
		CloudPG:        cloudPG,
		DBPath:         dbPath,
		Uploader:       uploadMgr,
		Netdisk:        netdiskMgr,
		Updater:        updateMgr,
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
	registerShutdownSignals(sigCh)
	select {
	case sig := <-sigCh:
		log.Printf("收到系统退出信号 %v，正在安全关闭 HTTP 服务...", sig)
		// 先取消上传与网盘管理器上下文，立即断开 SSE 长连接并中止在途磁盘扫描，避免阻塞 srv.Shutdown
		uploadMgr.Cancel()
		if netdiskMgr != nil {
			netdiskMgr.Close()
		}
		cloudPG.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(ctx); err != nil {
			log.Printf("等待请求完成超时，正在关闭 HTTP 服务: %v", err)
			_ = srv.Close()
		}
	case <-shutdownRequested:
		log.Print("收到界面安全退出请求，正在等待当前请求完成...")
		// 先取消上传与网盘管理器上下文，立即释放 SSE 长连接与后台扫描，确保安全退出秒级返回
		uploadMgr.Cancel()
		if netdiskMgr != nil {
			netdiskMgr.Close()
		}
		cloudPG.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(ctx); err != nil {
			log.Printf("安全关闭 HTTP 服务失败: %v", err)
			_ = srv.Close()
		}
		log.Print("MCAP Time 已安全退出")
	case <-restartRequested:
		log.Print("自我更新已完成，正在关闭旧服务并启动新版本...")
		uploadMgr.Cancel()
		if netdiskMgr != nil {
			netdiskMgr.Close()
		}
		cloudPG.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(ctx); err != nil {
			log.Printf("重启前关闭 HTTP 服务失败: %v", err)
			_ = srv.Close()
		}
		// 显式释放数据库与上传模块句柄，避免新进程争抢 SQLite 锁
		uploadMgr.Close()
		_ = store.Close()
		if err := selfupdate.RestartExecutable(updateMgr.ExecutablePath(), os.Args[1:]); err != nil {
			log.Printf("自动拉起新版本失败，请手动重新打开程序: %v", err)
		}
	}
}


// pgNetdiskLeaseAdapter 将 cloudpg.Manager 适配为 netdisk.IntranetLeaseCoordinator，避免包间直接耦合
type pgNetdiskLeaseAdapter struct {
	pg *cloudpg.Manager
}

func (a pgNetdiskLeaseAdapter) TryAcquireIntranetLease(ctx context.Context, ttl time.Duration) netdisk.IntranetLeaseResult {
	r := a.pg.TryAcquireNetdiskIntranetLease(ctx, ttl)
	return netdisk.IntranetLeaseResult{
		PGOnline:       r.PGOnline,
		Acquired:       r.Acquired,
		HolderClientID: r.HolderClientID,
		HolderHostname: r.HolderHostname,
		HolderLocalIP:  r.HolderLocalIP,
		ExpiresAt:      r.ExpiresAt,
		Error:          r.Error,
	}
}

func (a pgNetdiskLeaseAdapter) ReleaseIntranetLease(ctx context.Context) error {
	return a.pg.ReleaseNetdiskIntranetLease(ctx)
}

func (a pgNetdiskLeaseAdapter) QueryIntranetLease(ctx context.Context) netdisk.IntranetLeaseResult {
	r := a.pg.QueryNetdiskIntranetLease(ctx)
	return netdisk.IntranetLeaseResult{
		PGOnline:       r.PGOnline,
		Acquired:       r.Acquired,
		HolderClientID: r.HolderClientID,
		HolderHostname: r.HolderHostname,
		HolderLocalIP:  r.HolderLocalIP,
		ExpiresAt:      r.ExpiresAt,
		Error:          r.Error,
	}
}

// resolveDefaultDBPath 解析默认 SQLite 数据库路径，优先放在可执行文件同目录
func resolveDefaultDBPath(custom string) string {
	if trimmed := strings.TrimSpace(custom); trimmed != "" {
		return filepath.Clean(trimmed)
	}
	exePath, err := os.Executable()
	if err == nil && exePath != "" {
		exeDir := filepath.Dir(exePath)
		lowerDir := strings.ToLower(exeDir)
		tempDir := strings.ToLower(filepath.Clean(os.TempDir()))
		// 通过 go run 运行时可执行文件位于临时构建目录，此时落盘到当前工作目录
		if !strings.HasPrefix(lowerDir, tempDir) && !strings.Contains(lowerDir, "go-build") {
			return filepath.Join(exeDir, "mcap-time.db")
		}
	}
	return "mcap-time.db"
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
		cmd = exec.Command("xdg-open", pageURL)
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
