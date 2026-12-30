package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/url"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"mcap-time/internal/cloudpg"
	"mcap-time/internal/fsbrowse"
	"mcap-time/internal/netdisk"
	"mcap-time/internal/scanner"
	"mcap-time/internal/schedule"
	"mcap-time/internal/selfupdate"
	"mcap-time/internal/statsdb"
	"mcap-time/internal/uploader"
)

const maxScanReqBytes = 1 << 20 // 限制扫描请求 JSON 体为 1 MiB

// Config 定义 HTTP 服务的启动配置
type Config struct {
	DefaultRoot     string            // 界面自动填充的默认目录路径
	DefaultWorkers  int               // 扫描并发度（<=1 为单线程顺序扫描）
	WebFS           fs.FS             // 嵌入的静态资源文件系统
	Store           *statsdb.Store    // SQLite 统计存储（可为 nil）
	CloudPG         *cloudpg.Manager  // 云端 PostgreSQL 集中同步与查询管理器（可为 nil）
	DBPath          string              // 数据库文件路径展示文本
	Uploader        *uploader.Manager   // 独立数据上传管理器（可为 nil）
	Netdisk         *netdisk.Manager    // 独立网盘上传管理器（可为 nil）
	Updater         *selfupdate.Manager // 独立程序自我更新管理器（可为 nil）
	RequestShutdown func()              // 收到本机安全退出请求时触发
}

// configResponse 描述 /api/config 接口返回结构体
type configResponse struct {
	DefaultRoot        string `json:"defaultRoot"`        // 默认路径
	OS                 string `json:"os"`                 // 运行操作系统（windows / linux 等）
	DefaultWorkers     int    `json:"defaultWorkers"`     // 默认扫描协程数
	CanShutdown        bool   `json:"canShutdown"`        // 当前连接是否允许安全关闭本机服务
	DBEnabled          bool   `json:"dbEnabled"`          // 是否启用 SQLite 统计入库
	CloudPGEnabled     bool   `json:"cloudPgEnabled"`     // 是否启用云端 PostgreSQL 集中同步
	DBPath             string `json:"dbPath"`             // 数据库文件路径
	TotalSavedEpisodes int    `json:"totalSavedEpisodes"` // 数据库已记录总条数
	UploadActiveCount  int    `json:"uploadActiveCount"`  // 当前活跃上传任务数
	NetdiskEnabled     bool   `json:"netdiskEnabled"`     // 是否启用网盘上传模块
	NetdiskActiveCount int    `json:"netdiskActiveCount"` // 当前活跃网盘上传任务数
}

// scanRequest 描述 /api/scan 请求结构体
type scanRequest struct {
	Path            string `json:"path"`             // 待扫描的目录路径
	SaveToDB        *bool  `json:"saveToDb"`         // 是否同步入库（nil 时只要配置了 Store 默认入库）
	AutoIncludeFail *bool  `json:"autoIncludeFail"`  // 选 data_original 时是否联动扫描同级 fail_data（默认 true）
	ScanID          string `json:"scanId,omitempty"` // 可选前端扫描会话 ID，用于轮询实时扫描进度
}

// scanProgressSnapshot 描述 /api/scan/progress 返回的实时扫描进度
type scanProgressSnapshot struct {
	Active        bool   `json:"active"`
	ScanID        string `json:"scanId,omitempty"`
	Phase         string `json:"phase"`                   // idle | discovering | scanning | saving | done
	TargetIndex   int    `json:"targetIndex"`             // 当前目标序号（1-based）
	TargetTotal   int    `json:"targetTotal"`             // 目标目录总数
	CurrentTarget string `json:"currentTarget,omitempty"` // 当前目标目录路径
	Total         int    `json:"total"`                   // 当前目标总条数
	Scanned       int    `json:"scanned"`                 // 当前目标已扫条数
	DoneBefore    int    `json:"doneBefore"`              // 前序目标累计已扫条数
	CacheHits     int    `json:"cacheHits"`               // 累计命中缓存条数
	CurrentGroup  string `json:"currentGroup,omitempty"`  // 当前任务分组名
	CurrentItem   string `json:"currentItem,omitempty"`   // 当前单条目录名
	ElapsedMS     int64  `json:"elapsedMs"`               // 已耗时（毫秒）
}

type scanProgressTracker struct {
	mu      sync.RWMutex
	started time.Time
	cur     scanProgressSnapshot
}

func (t *scanProgressTracker) start(scanID string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.started = time.Now()
	t.cur = scanProgressSnapshot{
		Active: true,
		ScanID: scanID,
		Phase:  "discovering",
	}
}

func (t *scanProgressTracker) update(scanID string, fn func(*scanProgressSnapshot)) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.cur.Active || (scanID != "" && t.cur.ScanID != scanID) {
		return
	}
	fn(&t.cur)
	t.cur.ElapsedMS = time.Since(t.started).Milliseconds()
}

func (t *scanProgressTracker) finish(scanID string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if scanID != "" && t.cur.ScanID != scanID {
		return
	}
	t.cur.Active = false
	t.cur.Phase = "done"
	if !t.started.IsZero() {
		t.cur.ElapsedMS = time.Since(t.started).Milliseconds()
	}
}

func (t *scanProgressTracker) snapshot(scanID string) scanProgressSnapshot {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.cur.Phase == "" {
		return scanProgressSnapshot{Phase: "idle"}
	}
	if scanID != "" && t.cur.ScanID != scanID {
		return scanProgressSnapshot{Phase: "idle", ScanID: scanID}
	}
	snap := t.cur
	if snap.Active && !t.started.IsZero() {
		snap.ElapsedMS = time.Since(t.started).Milliseconds()
	}
	return snap
}

// scheduleWarningItem 描述操作时间未落入排班范围的单条提醒摘要
type scheduleWarningItem struct {
	EpisodeID    string `json:"episodeId"`    // 文件夹名
	OperateTime  string `json:"operateTime"`  // 解析到的操作时间
	OperatorCode string `json:"operatorCode"` // 回退或最终归属人员
	Warning      string `json:"warning"`      // 具体未覆盖原因与提示
}

// scanAPIResponse 兼容 ScanResult 字段并附加本次入库汇总与排班来源
type scanAPIResponse struct {
	scanner.ScanResult
	IngestSummary          *statsdb.IngestSummary `json:"ingestSummary,omitempty"`          // 本次入库结果汇总
	ScheduleInfo           string                 `json:"scheduleInfo,omitempty"`           // 本次使用的排班来源说明
	ScheduleUncoveredCount int                    `json:"scheduleUncoveredCount,omitempty"` // 未落入排班时间范围的条数
	ScheduleWarnings       []scheduleWarningItem  `json:"scheduleWarnings,omitempty"`       // 未落入排班范围的明细摘要（最多 50 条）
}

// errorResponse 描述统一错误响应结构体
type errorResponse struct {
	Error string `json:"error"` // 错误描述
}

// openDirRequest 描述打开文件夹请求结构体
type openDirRequest struct {
	Path string `json:"path"` // 待打开的文件夹路径
}

// deleteDirRequest 描述删除单条数据目录请求结构体
type deleteDirRequest struct {
	Path     string `json:"path"`     // 待删除的数据目录路径
	RootPath string `json:"rootPath"` // 当前扫描根目录
	Level    string `json:"level"`    // 当前扫描层级
}

// okResponse 描述操作成功响应结构体
type okResponse struct {
	OK      bool   `json:"ok"`      // 是否成功
	Message string `json:"message"` // 提示信息
}

// NewHandler 构建并返回注册了全部路由的 HTTP 处理器
func NewHandler(cfg Config) (http.Handler, error) {
	subWeb, err := fs.Sub(cfg.WebFS, "web")
	if err != nil {
		return nil, err
	}

	workers := cfg.DefaultWorkers
	if workers <= 0 {
		workers = runtime.NumCPU()
		if workers < 4 {
			workers = 4
		} else if workers > 8 {
			workers = 8
		}
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/config", func(w http.ResponseWriter, r *http.Request) {
		savedCount := 0
		if cfg.Store != nil {
			if c, countErr := cfg.Store.CountEpisodes(); countErr == nil {
				savedCount = c
			}
		}
		uploadActive := 0
		if cfg.Uploader != nil {
			uploadActive = cfg.Uploader.ActiveCount()
		}
		netdiskActive := 0
		if cfg.Netdisk != nil {
			netdiskActive = cfg.Netdisk.ActiveTransferCount()
		}
		writeJSON(w, http.StatusOK, configResponse{
			DefaultRoot:        cfg.DefaultRoot,
			OS:                 runtime.GOOS,
			DefaultWorkers:     workers,
			CanShutdown:        cfg.RequestShutdown != nil && isLoopbackClient(r),
			DBEnabled:          cfg.Store != nil,
			CloudPGEnabled:     cfg.CloudPG != nil,
			DBPath:             cfg.DBPath,
			TotalSavedEpisodes: savedCount,
			UploadActiveCount:  uploadActive,
			NetdiskEnabled:     cfg.Netdisk != nil,
			NetdiskActiveCount: netdiskActive,
		})
	})

	mux.HandleFunc("POST /api/shutdown", func(w http.ResponseWriter, r *http.Request) {
		if cfg.RequestShutdown == nil {
			writeJSON(w, http.StatusServiceUnavailable, errorResponse{Error: "当前服务不支持界面安全退出"})
			return
		}
		if !isSameOriginLoopbackRequest(r) {
			writeJSON(w, http.StatusForbidden, errorResponse{Error: "安全退出仅允许从本机页面发起"})
			return
		}

		globalQCMedia.CancelPrefetch()
		if cfg.Netdisk != nil {
			// 先同步安全退出 file-sync 守护进程，确保返回响应供前端关闭页面前守护进程已退出
			exitCtx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
			_ = cfg.Netdisk.SafeExitWithOptions(exitCtx, netdisk.SafeExitOptions{LogoutSDK: true, DiscardLocalEdit: true})
			cancel()
			cfg.Netdisk.Cancel()
		}
		writeJSON(w, http.StatusOK, okResponse{OK: true, Message: "守护进程与本机服务已安全退出"})
		cfg.RequestShutdown()
	})

	mux.HandleFunc("GET /api/fs/list", func(w http.ResponseWriter, r *http.Request) {
		targetPath := r.URL.Query().Get("path")
		var (
			res fsbrowse.ListResult
			err error
		)
		if r.URL.Query().Get("detect") == "1" {
			res, err = fsbrowse.ListDirectoriesWithDetect(targetPath)
		} else {
			res, err = fsbrowse.ListDirectories(targetPath)
		}
		if err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, res)
	})

	scanTracker := &scanProgressTracker{}

	mux.HandleFunc("GET /api/scan/progress", func(w http.ResponseWriter, r *http.Request) {
		id := strings.TrimSpace(r.URL.Query().Get("id"))
		writeJSON(w, http.StatusOK, scanTracker.snapshot(id))
	})

	mux.HandleFunc("POST /api/scan", func(w http.ResponseWriter, r *http.Request) {
		var req scanRequest
		if err := decodeJSONBody(r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		if strings.TrimSpace(req.Path) == "" {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: "请填写要统计的目录路径"})
			return
		}

		paths := splitScanPaths(req.Path)
		if len(paths) == 0 {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: "请填写有效的目录路径"})
			return
		}

		scanID := strings.TrimSpace(req.ScanID)
		if scanID == "" {
			scanID = fmt.Sprintf("scan_%d", time.Now().UnixNano())
		}
		scanTracker.start(scanID)
		defer scanTracker.finish(scanID)

		autoIncludeFail := true
		if req.AutoIncludeFail != nil {
			autoIncludeFail = *req.AutoIncludeFail
		}
		saveToDB := cfg.Store != nil
		if req.SaveToDB != nil {
			saveToDB = *req.SaveToDB && cfg.Store != nil
		}

		targets, err := scanner.DiscoverScanTargets(paths, autoIncludeFail)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		if len(targets) == 0 {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: "未发现有效的数据目录"})
			return
		}

		var dbRules []schedule.Rule
		var cacheLookup func(scanner.McapCacheLookup) (scanner.McapCacheEntry, bool)
		if cfg.Store != nil {
			dbRules, _ = cfg.Store.ListSchedules()
			cacheIndex, indexErr := cfg.Store.LoadMcapCacheIndex()
			if indexErr == nil && cacheIndex != nil {
				cacheLookup = func(look scanner.McapCacheLookup) (scanner.McapCacheEntry, bool) {
					cached, ok := cacheIndex.Lookup(statsdb.CacheLookupRequest{
						EpisodeID:      look.EpisodeID,
						PrimaryFinFile: look.PrimaryFinFile,
						FinFileSize:    look.FinFileSize,
						FinMtimeNS:     look.FinMtimeNS,
					})
					if !ok {
						return scanner.McapCacheEntry{}, false
					}
					return scanner.McapCacheEntry{
						GlobalStartNS:    cached.GlobalStartNS,
						GlobalEndNS:      cached.GlobalEndNS,
						GlobalDurationNS: cached.GlobalDurationNS,
						TotalMessages:    cached.TotalMessages,
						VideoTopics:      cached.VideoTopics,
					}, true
				}
			} else {
				cacheLookup = func(look scanner.McapCacheLookup) (scanner.McapCacheEntry, bool) {
					cached, ok := cfg.Store.LookupMcapCache(statsdb.CacheLookupRequest{
						EpisodeID:      look.EpisodeID,
						PrimaryFinFile: look.PrimaryFinFile,
						FinFileSize:    look.FinFileSize,
						FinMtimeNS:     look.FinMtimeNS,
					})
					if !ok {
						return scanner.McapCacheEntry{}, false
					}
					return scanner.McapCacheEntry{
						GlobalStartNS:    cached.GlobalStartNS,
						GlobalEndNS:      cached.GlobalEndNS,
						GlobalDurationNS: cached.GlobalDurationNS,
						TotalMessages:    cached.TotalMessages,
						VideoTopics:      cached.VideoTopics,
					}, true
				}
			}
		}

		combined := scanAPIResponse{
			RootPath: strings.Join(paths, "; "),
			Level:    "multi",
			Workers:  workers,
		}
		topicSet := make(map[string]struct{})
		scheduleSources := make([]string, 0, len(targets))
		scheduleSeen := make(map[string]struct{})
		var batch statsdb.SaveBatchRequest
		if saveToDB {
			relTargets := make([]string, 0, len(targets))
			for _, t := range targets {
				relTargets = append(relTargets, schedule.StripDriveToRelativePath(t.Path))
			}
			batch.ScanRelativePath = strings.Join(relTargets, "; ")
		}

		scanTracker.update(scanID, func(s *scanProgressSnapshot) {
			s.TargetTotal = len(targets)
		})

		doneBefore := 0
		prevCacheHits := 0
		for targetIdx, target := range targets {
			scanTracker.update(scanID, func(s *scanProgressSnapshot) {
				s.Phase = "discovering"
				s.TargetIndex = targetIdx + 1
				s.TargetTotal = len(targets)
				s.CurrentTarget = target.Path
				s.Total = 0
				s.Scanned = 0
				s.DoneBefore = doneBefore
				s.CacheHits = prevCacheHits
				s.CurrentGroup = ""
				s.CurrentItem = ""
			})
			diskRules, diskSchedFile, _, foundDiskSched, schedErr := schedule.LoadDiskSchedule(target.Path)

			schedLabel := "目录后缀/未分配"
			dbSchedLabel := schedLabel
			if foundDiskSched {
				relSched := schedule.StripDriveToRelativePath(diskSchedFile)
				if schedErr != nil {
					schedLabel = fmt.Sprintf("磁盘排班解析异常(%s): %v", diskSchedFile, schedErr)
					dbSchedLabel = fmt.Sprintf("磁盘排班解析异常(%s): %v", relSched, schedErr)
				} else {
					schedLabel = "磁盘排班: " + diskSchedFile
					dbSchedLabel = "磁盘排班: " + relSched
				}
			} else if len(dbRules) > 0 {
				schedLabel = fmt.Sprintf("库内排班(%d条)", len(dbRules))
				dbSchedLabel = schedLabel
			}
			if _, ok := scheduleSeen[schedLabel]; !ok {
				scheduleSeen[schedLabel] = struct{}{}
				scheduleSources = append(scheduleSources, schedLabel)
			}

			res, scanErr := scanner.Scan(scanner.ScanOptions{
				Path:         target.Path,
				Workers:      workers,
				SourceBucket: target.SourceBucket,
				CacheLookup:  cacheLookup,
				OnProgress: func(p scanner.ScanProgress) {
					scanTracker.update(scanID, func(s *scanProgressSnapshot) {
						s.Phase = p.Phase
						s.Total = p.Total
						s.Scanned = p.Scanned
						s.DoneBefore = doneBefore
						s.CacheHits = prevCacheHits + p.CacheHits
						s.CurrentGroup = p.CurrentGroup
						s.CurrentItem = p.CurrentItem
					})
				},
			})
			if scanErr != nil {
				writeJSON(w, http.StatusBadRequest, errorResponse{Error: fmt.Sprintf("扫描路径 %s 失败: %v", target.Path, scanErr)})
				return
			}
			for gi := range res.Groups {
				for ii := range res.Groups[gi].Items {
					doneBefore++
					if res.Groups[gi].Items[ii].CacheHit {
						prevCacheHits++
					}
				}
			}

			combined.ElapsedMS += res.ElapsedMS
			if saveToDB {
				batch.ElapsedMS += res.ElapsedMS
				if batch.ScheduleSource == "" {
					batch.ScheduleSource = dbSchedLabel
				} else if !strings.Contains(batch.ScheduleSource, dbSchedLabel) {
					batch.ScheduleSource += "；" + dbSchedLabel
				}
			}
			for gi := range res.Groups {
				for ii := range res.Groups[gi].Items {
					item := &res.Groups[gi].Items[ii]
					match := assignOperatorForItem(*item, diskRules, dbRules)
					item.OperatorCode = match.OperatorCode
					item.OperatorSource = match.Source
					item.MatchedScheduleRule = match.MatchedRule
					item.ScheduleUncovered = match.Uncovered
					item.ScheduleWarning = match.Warning
					if match.Uncovered {
						combined.ScheduleUncoveredCount++
						if len(combined.ScheduleWarnings) < 50 {
							combined.ScheduleWarnings = append(combined.ScheduleWarnings, scheduleWarningItem{
								EpisodeID:    item.Name,
								OperateTime:  item.OperateTime,
								OperatorCode: item.OperatorCode,
								Warning:      match.Warning,
							})
						}
					}

					if saveToDB {
						relPath := schedule.StripDriveToRelativePath(item.Path)
						batch.Episodes = append(batch.Episodes, toIngestRecord(*item, relPath))
					}
				}
			}

			combined.Groups = append(combined.Groups, res.Groups...)
			for _, topic := range res.AvailableTopics {
				topicSet[topic] = struct{}{}
			}
			if combined.DefaultTopic == "" && res.DefaultTopic != "" {
				combined.DefaultTopic = res.DefaultTopic
			}
		}

		combined.AvailableTopics = make([]string, 0, len(topicSet))
		for topic := range topicSet {
			combined.AvailableTopics = append(combined.AvailableTopics, topic)
		}
		sort.Strings(combined.AvailableTopics)
		if len(targets) == 1 && len(combined.Groups) > 0 {
			combined.Level = combined.Groups[0].Level
			combined.RootPath = targets[0].Path
		}
		combined.ScheduleInfo = strings.Join(scheduleSources, "；")

		if saveToDB && len(batch.Episodes) > 0 {
			scanTracker.update(scanID, func(s *scanProgressSnapshot) {
				s.Phase = "saving"
				s.DoneBefore = doneBefore
				s.Scanned = 0
				s.Total = 0
				s.CacheHits = prevCacheHits
			})
			ingestSum, saveErr := cfg.Store.SaveScanBatch(batch)
			if saveErr != nil {
				writeJSON(w, http.StatusInternalServerError, errorResponse{Error: fmt.Sprintf("保存统计数据到 SQLite 失败: %v", saveErr)})
				return
			}
			ingestSum.ScheduleSource = combined.ScheduleInfo
			combined.IngestSummary = &ingestSum
		}

		writeJSON(w, http.StatusOK, combined)
	})

	mux.HandleFunc("POST /api/fs/open", func(w http.ResponseWriter, r *http.Request) {
		var req openDirRequest
		if err := decodeJSONBody(r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		if err := fsbrowse.OpenDirectory(req.Path); err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, okResponse{OK: true, Message: "已打开文件夹"})
	})

	mux.HandleFunc("POST /api/fs/delete", func(w http.ResponseWriter, r *http.Request) {
		var req deleteDirRequest
		if err := decodeJSONBody(r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		err := fsbrowse.DeleteDataDirectory(fsbrowse.DeleteOptions{
			TargetPath: req.Path,
			RootPath:   req.RootPath,
			Level:      req.Level,
		})
		if err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, okResponse{OK: true, Message: "已删除数据目录"})
	})

	mux.HandleFunc("POST /api/fs/eject", func(w http.ResponseWriter, r *http.Request) {
		var req ejectFSRequest
		if err := decodeJSONBody(r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		var targets []string
		if p := strings.TrimSpace(req.Path); p != "" {
			targets = append(targets, p)
		}
		for _, p := range req.Paths {
			if trimmed := strings.TrimSpace(p); trimmed != "" {
				targets = append(targets, trimmed)
			}
		}
		if len(targets) == 0 {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: "缺少待安全退出的目录路径"})
			return
		}

		// 先释放质检视频缓存与转码句柄，防止占盘导致系统卸载失败
		evicted := make(map[string]bool, len(targets))
		evictOnce := func(p string) {
			if p == "" || evicted[p] {
				return
			}
			evicted[p] = true
			globalQCMedia.EvictPath(r.Context(), p)
		}
		for _, p := range targets {
			evictOnce(p)
			if cfg.Uploader != nil {
				for _, rel := range cfg.Uploader.RelatedRootsForDisk(p) {
					evictOnce(rel)
				}
			}
		}

		if cfg.Uploader != nil {
			res, err := cfg.Uploader.SafeEjectPaths(r.Context(), targets)
			if err != nil {
				writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
				return
			}
			writeJSON(w, http.StatusOK, ejectFSResponse{
				OK:           true,
				DiskLabel:    res.DiskLabel,
				EjectedDisks: res.EjectedDisks,
				EjectedRoots: res.EjectedRoots,
				Offline:      res.Offline,
				Message:      res.Message,
			})
			return
		}

		var (
			disks      []string
			allOffline = true
		)
		for _, p := range targets {
			label, offline, err := uploader.EjectDiskPath(r.Context(), p, "")
			if err != nil {
				writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
				return
			}
			if !offline {
				allOffline = false
			}
			if label != "" {
				disks = append(disks, label)
			}
		}
		joined := strings.Join(disks, "、")
		msg := fmt.Sprintf("磁盘 %s 已安全卸载，可放心拔出", joined)
		if allOffline {
			msg = fmt.Sprintf("磁盘 %s 已离线", joined)
		}
		writeJSON(w, http.StatusOK, ejectFSResponse{
			OK:           true,
			DiskLabel:    joined,
			EjectedDisks: disks,
			Offline:      allOffline,
			Message:      msg,
		})
	})

	registerVideoPlayback(mux)
	registerStatsRoutes(mux, cfg.Store)
	registerCloudStatsRoutes(mux, cfg.CloudPG)
	registerUploadRoutes(mux, cfg.Uploader)
	registerNetdiskRoutes(mux, cfg.Netdisk)
	registerUpdateRoutes(mux, cfg.Updater)

	fileServer := http.FileServer(http.FS(subWeb))
	mux.Handle("GET /", fileServer)

	return mux, nil
}

// splitScanPaths 支持在单个输入框中用分号或换行分隔多个扫描目录。
func splitScanPaths(raw string) []string {
	parts := strings.FieldsFunc(raw, func(r rune) bool {
		return r == ';' || r == '；' || r == '\n' || r == '\r'
	})
	paths := make([]string, 0, len(parts))
	for _, part := range parts {
		path := strings.TrimSpace(strings.Trim(part, "\"'`"))
		if path != "" {
			paths = append(paths, path)
		}
	}
	return paths
}

// isLoopbackClient 仅允许通过本机回环地址访问的客户端使用安全退出。
func isLoopbackClient(r *http.Request) bool {
	host := r.Host
	if parsedHost, _, err := net.SplitHostPort(host); err == nil {
		host = parsedHost
	}
	host = strings.Trim(host, "[]")
	if !strings.EqualFold(host, "localhost") {
		ip := net.ParseIP(host)
		if ip == nil || !ip.IsLoopback() {
			return false
		}
	}

	remoteHost, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return false
	}
	remoteIP := net.ParseIP(strings.Trim(remoteHost, "[]"))
	return remoteIP != nil && remoteIP.IsLoopback()
}

// isSameOriginLoopbackRequest 防止跨站请求或远程客户端触发服务退出。
func isSameOriginLoopbackRequest(r *http.Request) bool {
	if !isLoopbackClient(r) {
		return false
	}
	origin := strings.TrimSpace(r.Header.Get("Origin"))
	if origin == "" {
		return false
	}
	parsedOrigin, err := url.Parse(origin)
	if err != nil || parsedOrigin.Host == "" {
		return false
	}
	if parsedOrigin.Scheme != "http" && parsedOrigin.Scheme != "https" {
		return false
	}
	if !strings.EqualFold(parsedOrigin.Host, r.Host) {
		return false
	}
	fetchSite := strings.ToLower(strings.TrimSpace(r.Header.Get("Sec-Fetch-Site")))
	return fetchSite == "" || fetchSite == "same-origin"
}

// decodeJSONBody 解码限制大小后的请求 JSON 体
func decodeJSONBody(r *http.Request, dst any) error {
	dec := json.NewDecoder(io.LimitReader(r.Body, maxScanReqBytes))
	if err := dec.Decode(dst); err != nil {
		if errors.Is(err, io.EOF) {
			return errors.New("请求体不能为空")
		}
		return errors.New("请求 JSON 格式无效")
	}
	return nil
}

// writeJSON 以 UTF-8 JSON 格式输出 HTTP 响应
func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
