package netdisk

import (
	"context"
	"fmt"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"mcap-time/internal/statsdb"
)

// AssignedSyncRequest 描述由「数据上传」扫描/刷新/对账同步到网盘自动队列的具名请求
type AssignedSyncRequest struct {
	Uploaded           []AssignedEpisodeInput // 所有已上传到 OSS、需自动分配到网盘的条目
	UnuploadedByTask   []TaskExcludeGroup     // 各任务目录下尚未上传 OSS 的子目录（待质检/不合格/失败），用于严格排除
	ReplaceAllExisting bool                   // true 表示全量对齐当前已挂载目录；false 表示增量合入
}

// TaskExcludeGroup 描述单个任务目录下需排除的非已上传子目录集合
type TaskExcludeGroup struct {
	TaskDirPath    string   // 任务目录绝对路径
	ExcludeSubdirs []string // 未完成 OSS 上传的条目子目录名列表
}

// netdiskDestKey 生成网盘目标路径归属键（用于区分同一文件在不同网盘目标下的去重作用域）
func netdiskDestKey(cfg statsdb.NetdiskConfig) string {
	ep := strings.ToLower(strings.TrimRight(strings.TrimSpace(cfg.Endpoint), "/"))
	sp := normalizeSpace(cfg.AutoDestSpace)
	if cfg.AutoDestFileID > 0 {
		return fmt.Sprintf("%s|%s|id:%d", ep, sp, cfg.AutoDestFileID)
	}
	return fmt.Sprintf("%s|%s|path:%s", ep, sp, CleanCloudPath(cfg.AutoDestPath))
}

// formatAutoDestLabel 格式化当前网盘默认目标路径的界面展示标签
func formatAutoDestLabel(cfg statsdb.NetdiskConfig) string {
	if strings.TrimSpace(cfg.AutoDestPath) == "" && cfg.AutoDestFileID <= 0 {
		return ""
	}
	return FormatCloudRecordPath(cfg.AutoDestSpace, cfg.AutoDestPath, cfg.AutoDestFileID)
}

// applyZeroIODedupLocked 仅使用 SQLite 已有记录执行零磁盘 I/O 快速去重（绝不读盘算哈希、绝不阻塞上传）
func (m *Manager) applyZeroIODedupLocked(item *AssignedEpisodeItem, cfg statsdb.NetdiskConfig, destKey string) {
	if item == nil || item.Status == "uploading" {
		return
	}
	item.destKey = destKey

	// 1. 零 I/O 复用 OSS upload_records 清单里已经算好的 SHA-256
	if item.ContentSHA256 == "" {
		if sha, _ := m.store.LookupKnownEpisodeSHA256(item.EpisodeID, item.FileName, item.FileSize); sha != "" {
			item.ContentSHA256 = sha
		}
	}

	if !cfg.HashDedupEnabled {
		return
	}

	// 2. 查 SQLite 已登记的同 episode_id 记录（零 I/O）
	if hit, _ := m.store.LookupNetdiskHashByEpisode(destKey, item.EpisodeID, item.FileName, item.FileSize); hit != nil {
		if item.ContentSHA256 == "" && !strings.HasPrefix(hit.ContentSHA256, "ep:") && !strings.HasPrefix(hit.ContentSHA256, "md5:") {
			item.ContentSHA256 = hit.ContentSHA256
		}
		if item.ContentMD5 == "" {
			item.ContentMD5 = hit.ContentMD5
		}
		item.Status = "duplicate"
		item.DedupReason = formatLocalDedupReason(hit, item.EpisodeID)
		item.Message = ""
		return
	}

	// 4. 已有 SHA-256 / MD5 时按内容哈希跨重命名/跨目录去重（零 I/O）
	if item.ContentSHA256 != "" || item.ContentMD5 != "" {
		if hit, _ := m.store.LookupNetdiskHashMatch(destKey, item.ContentSHA256, item.ContentMD5); hit != nil {
			if item.ContentMD5 == "" {
				item.ContentMD5 = hit.ContentMD5
			}
			item.Status = "duplicate"
			item.DedupReason = formatLocalDedupReason(hit, item.EpisodeID)
			item.Message = ""
			return
		}
	}
}

// SyncAssignedEpisodes 接收「数据上传」扫描或状态更新后的已上传数据，自动分配到网盘队列。
// 全程零磁盘哈希 I/O：仅复用已有 SQLite/内存哈希缓存，不抢占磁盘带宽，真正上传时优先交给 file-sync 处理。
func (m *Manager) SyncAssignedEpisodes(req AssignedSyncRequest) {
	if m == nil {
		return
	}
	cfg := m.store.GetNetdiskConfig()
	destKey := netdiskDestKey(cfg)
	now := time.Now().UnixMilli()

	m.assignedMu.Lock()
	if req.ReplaceAllExisting {
		nextUnuploaded := make(map[string][]string, len(req.UnuploadedByTask))
		for _, g := range req.UnuploadedByTask {
			k := normalizePathKey(g.TaskDirPath)
			if k != "" {
				nextUnuploaded[k] = append([]string(nil), g.ExcludeSubdirs...)
			}
		}
		m.unuploadedByTask = nextUnuploaded
	} else {
		for _, g := range req.UnuploadedByTask {
			k := normalizePathKey(g.TaskDirPath)
			if k != "" {
				m.unuploadedByTask[k] = append([]string(nil), g.ExcludeSubdirs...)
			}
		}
	}

	seen := make(map[string]struct{}, len(req.Uploaded))

	for _, in := range req.Uploaded {
		id := strings.ReplaceAll(strings.TrimSpace(in.ID), "\\", "/")
		if id == "" {
			continue
		}
		seen[id] = struct{}{}
		taskPath := filepath.Clean(strings.TrimSpace(in.TaskDirPath))
		if taskPath == "" || taskPath == "." {
			taskPath = filepath.Clean(filepath.Dir(strings.TrimSpace(in.Directory)))
		}
		taskName := strings.TrimSpace(in.TaskDir)
		if taskName == "" {
			taskName = filepath.Base(taskPath)
		}
		src := strings.TrimSpace(in.Source)
		if src == "" {
			src = "scan"
		}

		existing, ok := m.assigned[id]
		if ok {
			fileChanged := existing.FileSize != in.FileSize || int64(existing.FileMtimeMs) != int64(in.MtimeMs) || !strings.EqualFold(existing.FilePath, in.FilePath)
			destChanged := existing.destKey != destKey
			existing.TaskDir = taskName
			existing.TaskDirPath = taskPath
			existing.Directory = filepath.Clean(strings.TrimSpace(in.Directory))
			existing.FileName = in.FileName
			existing.FilePath = in.FilePath
			existing.FileSize = in.FileSize
			existing.FileMtimeMs = in.MtimeMs
			if src == "oss_batch" {
				existing.Source = "oss_batch"
			}
			if fileChanged {
				existing.ContentSHA256 = ""
				existing.ContentMD5 = ""
				existing.Status = "pending"
				existing.DedupReason = ""
				existing.Message = ""
				existing.UpdatedAt = now
				m.applyZeroIODedupLocked(existing, cfg, destKey)
			} else if destChanged && existing.Status != "uploading" {
				if existing.Status == "duplicate" || existing.Status == "uploaded" {
					existing.Status = "pending"
					existing.DedupReason = ""
				}
				existing.UpdatedAt = now
				m.applyZeroIODedupLocked(existing, cfg, destKey)
			} else if existing.Status == "pending" {
				m.applyZeroIODedupLocked(existing, cfg, destKey)
			}
			continue
		}

		item := &AssignedEpisodeItem{
			ID:          id,
			EpisodeID:   strings.TrimSpace(in.EpisodeID),
			TaskDir:     taskName,
			TaskDirPath: taskPath,
			Directory:   filepath.Clean(strings.TrimSpace(in.Directory)),
			FileName:    strings.TrimSpace(in.FileName),
			FilePath:    strings.TrimSpace(in.FilePath),
			FileSize:    in.FileSize,
			FileMtimeMs: in.MtimeMs,
			Status:      "pending",
			Source:      src,
			UpdatedAt:   now,
			destKey:     destKey,
		}
		if item.EpisodeID == "" {
			item.EpisodeID = filepath.Base(item.Directory)
		}
		m.applyZeroIODedupLocked(item, cfg, destKey)
		m.assigned[id] = item
	}

	if req.ReplaceAllExisting {
		for id, cur := range m.assigned {
			if _, keep := seen[id]; !keep && cur.Status != "uploading" {
				delete(m.assigned, id)
			}
		}
	}
	m.assignedMu.Unlock()
	m.hub.TriggerRefresh()
}

func formatLocalDedupReason(hit *statsdb.NetdiskFileHash, curEpisodeID string) string {
	if hit == nil {
		return "哈希命中（网盘已存在）"
	}
	if hit.Source == "cloud_hash" {
		return "云端网盘 MD5 哈希命中（已存在，跳过重复上传）"
	}
	if hit.EpisodeID != "" && hit.EpisodeID != curEpisodeID {
		return fmt.Sprintf("本地哈希库命中（内容与 %s 一致，跳过重复上传）", hit.EpisodeID)
	}
	return "本地去重库命中（已上传网盘，跳过重复上传）"
}

// snapshotAssigned 生成用于前端 SSE 推送的有序自动分配队列及汇总计数
func (m *Manager) snapshotAssigned() ([]AssignedEpisodeItem, AssignedSummary) {
	m.assignedMu.RLock()
	items := make([]AssignedEpisodeItem, 0, len(m.assigned))
	var sum AssignedSummary
	for _, it := range m.assigned {
		cp := *it
		items = append(items, cp)
		sum.Total++
		sum.TotalBytes += cp.FileSize
		switch cp.Status {
		case "pending":
			sum.Pending++
		case "hashing":
			sum.Hashing++
		case "uploading":
			sum.Uploading++
		case "uploaded":
			sum.Uploaded++
		case "duplicate":
			sum.Duplicate++
			sum.DuplicateBytes += cp.FileSize
		case "error":
			sum.Error++
		}
	}
	m.assignedMu.RUnlock()

	sort.Slice(items, func(i, j int) bool {
		if items[i].TaskDir != items[j].TaskDir {
			return items[i].TaskDir < items[j].TaskDir
		}
		return items[i].EpisodeID < items[j].EpisodeID
	})
	return items, sum
}

// StartAutoUploadAssigned 上传优先策略：
// 1. 仅执行零磁盘 I/O 的已有哈希/SQLite 去重（绝不在上传前读盘算大文件哈希阻塞开传）；
// 2. 立即将待传任务目录交给 file-sync 守护进程上传（由 file-sync 原生计算 MD5 并命中云端秒传）；
// 3. 上传完成后再将哈希登记入库，防止同一文件重复计算哈希。
func (m *Manager) StartAutoUploadAssigned(ctx context.Context, failedOSSEpisodes int, forceManual bool) OSSAutoHandoffResult {
	cfg := m.store.GetNetdiskConfig()
	destKey := netdiskDestKey(cfg)
	destLabel := formatAutoDestLabel(cfg)
	res := OSSAutoHandoffResult{
		TriggeredAt: time.Now().UnixMilli(),
		AutoSwitch:  cfg.AutoSwitchToNetdisk && !forceManual,
		TargetView:  "progress",
		FailedCount: failedOSSEpisodes,
		DestLabel:   destLabel,
	}

	if !forceManual && !cfg.AutoUploadAfterOSS {
		res.Status = "skipped_disabled"
		return res
	}
	if !forceManual && !cfg.AutoUploadAllowFailures && failedOSSEpisodes > 0 {
		res.Status = "skipped_failures"
		res.Message = fmt.Sprintf("本批 OSS 上传有 %d 条失败项，按当前策略已跳过自动上传网盘（可在「网盘设置」中调整）", failedOSSEpisodes)
		return res
	}
	if strings.TrimSpace(cfg.AutoDestPath) == "" && cfg.AutoDestFileID <= 0 {
		res.Status = "need_config"
		res.NeedOpenSettings = true
		res.Message = "尚未在「网盘设置 → 线路与传输」中选定网盘目标路径，无法自动开始网盘上传"
		return res
	}

	ready, autoLoggedIn, reason := m.ensureDaemonReadyForHandoff(ctx, cfg)
	res.AutoLoggedIn = autoLoggedIn
	if !ready {
		res.Status = "need_login"
		res.NeedOpenSettings = true
		res.Message = "无法开始网盘上传：" + reason
		return res
	}

	// 1. 零 I/O 快速刷新本地去重状态（仅查内存缓存与 SQLite，绝不读盘算哈希）
	type taskGroup struct {
		taskDirPath    string
		taskDirName    string
		pendingIDs     []string
		pendingSubByID map[string]string
		allowedSubs    map[string]struct{}
		excludeMap     map[string]struct{}
	}
	groups := make(map[string]*taskGroup)
	duplicateCount := 0
	totalPending := 0
	totalAssigned := 0

	m.assignedMu.Lock()
	for _, it := range m.assigned {
		totalAssigned++
		if it.Status == "error" || (it.destKey != destKey && it.Status != "uploading") {
			it.Status = "pending"
			it.DedupReason = ""
			it.Message = ""
		}
		if it.Status == "pending" || it.Status == "hashing" {
			it.Status = "pending"
			m.applyZeroIODedupLocked(it, cfg, destKey)
		}
	}
	for _, it := range m.assigned {
		k := normalizePathKey(it.TaskDirPath)
		if k == "" {
			continue
		}
		switch it.Status {
		case "duplicate":
			duplicateCount++
		case "pending":
			totalPending++
			g, ok := groups[k]
			if !ok {
				g = &taskGroup{
					taskDirPath:    it.TaskDirPath,
					taskDirName:    it.TaskDir,
					pendingSubByID: make(map[string]string),
					allowedSubs:    make(map[string]struct{}),
					excludeMap:     make(map[string]struct{}),
				}
				groups[k] = g
			}
			g.pendingIDs = append(g.pendingIDs, it.ID)
			sub := filepath.Base(filepath.Clean(it.Directory))
			if sub != "" && sub != "." && sub != ".." {
				g.pendingSubByID[it.ID] = sub
				g.allowedSubs[sub] = struct{}{}
			}
		}
	}
	for k, g := range groups {
		for _, sub := range m.unuploadedByTask[k] {
			if sub != "" {
				g.excludeMap[sub] = struct{}{}
			}
		}
		for _, it := range m.assigned {
			if normalizePathKey(it.TaskDirPath) != k {
				continue
			}
			sub := filepath.Base(filepath.Clean(it.Directory))
			if sub == "" || sub == "." || sub == ".." {
				continue
			}
			if it.Status == "uploading" {
				// 正在上传中的同目录条目必须留在白名单内，防止增量补传打断在途任务
				g.allowedSubs[sub] = struct{}{}
			} else if it.Status == "duplicate" || it.Status == "uploaded" || it.Status == "error" {
				g.excludeMap[sub] = struct{}{}
			}
		}
	}
	m.assignedMu.Unlock()

	res.CompletedCount = totalPending
	res.DuplicateCount = duplicateCount

	if len(groups) == 0 {
		// 手动点击「立即上传」时，若当前存在被暂停的同步目录，直接恢复继续上传
		if forceManual {
			if resumed, rErr := m.ResumeAllSyncFolders(ctx); rErr == nil && resumed > 0 {
				res.Status = "started"
				res.StartedDirs = resumed
				res.ReusedDirs = resumed
				res.Message = fmt.Sprintf("已恢复 %d 个暂停中的网盘同步目录上传 → %s", resumed, destLabel)
				return res
			}
		}
		if totalAssigned == 0 {
			res.Status = "skipped_empty"
			res.Message = "当前网盘自动队列中没有待上传的数据"
		} else {
			res.Status = "all_duplicate"
			res.Message = fmt.Sprintf("本地去重核对完成：全部 %d 条数据均已上传网盘或命中重复（跳过 %d 条），无需重复上传", totalAssigned, duplicateCount)
		}
		m.hub.TriggerRefresh()
		return res
	}

	// 确定有待传任务后，实时向 PostgreSQL 抢占内网独占租约：抢到则走内网 Hosts，已被占用或 PG 离线则自动回落公网上传
	_, _ = m.ApplyUploadRouteForUpload(ctx)

	// 2. 立即交给 file-sync 守护进程开始上传（不等待任何磁盘哈希计算）
	existingByLocal := make(map[string]FolderInfo)
	if list, err := m.daemonCli.ListFolders(ctx, []int{1}); err == nil {
		for _, f := range list {
			existingByLocal[normalizePathKey(f.LocalRootPath)] = f
		}
	}

	sortedKeys := make([]string, 0, len(groups))
	for k := range groups {
		sortedKeys = append(sortedKeys, k)
	}
	sort.Strings(sortedKeys)

	var failDetails []string
	var startedNames []string

	for _, k := range sortedKeys {
		g := groups[k]
		baseExcludes := make([]string, 0, len(g.excludeMap))
		for sub := range g.excludeMap {
			baseExcludes = append(baseExcludes, sub)
		}
		allowedSubdirs := make([]string, 0, len(g.allowedSubs))
		for sub := range g.allowedSubs {
			allowedSubdirs = append(allowedSubdirs, sub)
		}

		cleanLocal := filepath.Clean(g.taskDirPath)
		dirName := g.taskDirName
		if dirName == "" {
			dirName = filepath.Base(cleanLocal)
		}

		// 严格对齐 internal/uploader/manifest.go 规则：
		// 白名单放行待传/在途子目录，排除散落文件、yujian、非 *FIN.mcap、隐藏/临时文件及含 .qc_fail 的条目
		aligned := buildAlignedTaskExcludePaths(cleanLocal, taskExcludeBuildRequest{
			AllowedSubdirs: allowedSubdirs,
			UseAllowList:   true,
			BaseExcludes:   baseExcludes,
		})
		activePendingIDs := g.pendingIDs
		if len(aligned.BlockedSubdirs) > 0 {
			blockedSet := make(map[string]struct{}, len(aligned.BlockedSubdirs))
			for _, sub := range aligned.BlockedSubdirs {
				blockedSet[strings.ToLower(sub)] = struct{}{}
			}
			kept := make([]string, 0, len(g.pendingIDs))
			var blockedIDs []string
			for _, id := range g.pendingIDs {
				if _, isBlocked := blockedSet[strings.ToLower(g.pendingSubByID[id])]; isBlocked {
					blockedIDs = append(blockedIDs, id)
				} else {
					kept = append(kept, id)
				}
			}
			if len(blockedIDs) > 0 {
				m.markAssignedStatus(blockedIDs, "error", "数据目录包含不合格标记(.qc_fail)，禁止上传网盘")
				totalPending -= len(blockedIDs)
			}
			activePendingIDs = kept
		}
		if len(activePendingIDs) == 0 {
			res.FailedDirs++
			failDetails = append(failDetails, fmt.Sprintf("%s(待传目录含 .qc_fail 不合格标记，已跳过)", dirName))
			continue
		}

		excludes := aligned.ExcludePaths
		filterNames := aligned.FilterByNames

		if ex, exists := existingByLocal[normalizePathKey(cleanLocal)]; exists {
			toDel, toAdd := diffExcludePaths(ex.ExcludePaths, excludes)
			if len(toDel) > 0 {
				_, _ = m.daemonCli.DelExcludePaths(ctx, ex.LocalRootPath, toDel)
			}
			if len(toAdd) > 0 {
				_, _ = m.daemonCli.AddExcludePaths(ctx, ex.LocalRootPath, toAdd)
			}
			if ex.FolderID > 0 {
				sched := ex.Scheduler
				if strings.TrimSpace(sched) == "" {
					sched = cfg.DefaultScheduler
				}
				_, _ = m.daemonCli.UpdateFolderSetting(ctx, ex.FolderID, SyncSetting{
					Scheduler:     sched,
					AutoBackup:    ex.AutoBackup,
					FirstRun:      ex.FirstRun,
					FilterByNames: filterNames,
				})
			}
			startResp, startErr := m.daemonCli.StartFolder(ctx, ex.LocalRootPath)
			if startErr != nil || startResp == nil || startResp.Code != 0 {
				res.FailedDirs++
				msg := "启动补传失败"
				if startErr != nil {
					msg = startErr.Error()
				} else if startResp != nil {
					msg = fmt.Sprintf("错误码 %d: %s", startResp.Code, startResp.Message)
				}
				failDetails = append(failDetails, fmt.Sprintf("%s(%s)", dirName, msg))
				m.markAssignedStatus(activePendingIDs, "error", msg)
				continue
			}
			res.StartedDirs++
			res.ReusedDirs++
			startedNames = append(startedNames, dirName)
			m.markAssignedStatus(activePendingIDs, "uploading", "已交给网盘上传（file-sync 秒传/续传）")
			m.store.MarkNetdiskFolderRecordStatus(ex.LocalRootPath, "scanning", "自动触发网盘增量补传")
			continue
		}

		item := BatchFolderItem{
			SyncMode:       1,
			LocalRootPath:  cleanLocal,
			RemoteSpace:    cfg.AutoDestSpace,
			ExcludePaths:   excludes,
			FilterByNames:  filterNames,
			Scheduler:      cfg.DefaultScheduler,
			AutoBackup:     true,
			AutoCreatePath: true,
			AutoStart:      true,
		}
		if cfg.AutoDestFileID > 0 {
			item.RemoteParentID = cfg.AutoDestFileID
			item.RemoteParentPath = cfg.AutoDestPath
			item.RemoteSubdir = dirName
			item.RemoteRootPathID = -1
		} else {
			item.RemoteRootPath = joinCloudPath(cfg.AutoDestPath, dirName)
			item.RemoteRootPathID = -1
		}

		batchRes, okCnt := m.BatchCreateFolders(ctx, []BatchFolderItem{item})
		if okCnt > 0 {
			res.StartedDirs++
			startedNames = append(startedNames, dirName)
			m.markAssignedStatus(activePendingIDs, "uploading", "已交给网盘上传（file-sync 秒传/续传）")
		} else {
			res.FailedDirs++
			msg := "创建目录备份失败"
			if len(batchRes) > 0 && batchRes[0].Message != "" {
				msg = batchRes[0].Message
			}
			failDetails = append(failDetails, fmt.Sprintf("%s(%s)", dirName, msg))
			m.markAssignedStatus(activePendingIDs, "error", msg)
		}
	}

	res.TaskDirNames = startedNames
	m.hub.TriggerRefresh()

	if res.StartedDirs == 0 {
		res.Status = "error"
		res.NeedOpenSettings = true
		res.Message = fmt.Sprintf("网盘自动上传启动失败：%s", strings.Join(failDetails, "；"))
		return res
	}

	res.Status = "started"
	dedupSuffix := ""
	if duplicateCount > 0 {
		dedupSuffix = fmt.Sprintf("（缓存去重跳过 %d 条重复）", duplicateCount)
	}
	prefix := "已立即交给网盘开始上传"
	if autoLoggedIn {
		prefix = "已自动登录并立即交给网盘上传"
	}
	if res.FailedDirs > 0 {
		res.Message = fmt.Sprintf("%s：%d 个任务目录 / %d 条数据%s（%d 个目录失败：%s）→ %s",
			prefix, res.StartedDirs, totalPending, dedupSuffix, res.FailedDirs, strings.Join(failDetails, "；"), destLabel)
	} else {
		res.Message = fmt.Sprintf("%s：%d 个任务目录 / %d 条数据%s → %s",
			prefix, res.StartedDirs, totalPending, dedupSuffix, destLabel)
	}
	return res
}

func (m *Manager) markAssignedStatus(ids []string, status, msg string) {
	now := time.Now().UnixMilli()
	m.assignedMu.Lock()
	for _, id := range ids {
		if it, ok := m.assigned[id]; ok {
			it.Status = status
			it.Message = msg
			it.UpdatedAt = now
		}
	}
	m.assignedMu.Unlock()
}

// OnFoldersSnapshotUpdated 由 Hub 在每次刷新同步目录快照后回调：当单向备份目录进入 100% listening 完成态时，
// 零 I/O 直接登记已有哈希（复用 OSS upload_records），仅对无记录项写入去重元数据，不再反复读盘算哈希拖慢网盘。
func (m *Manager) OnFoldersSnapshotUpdated(folders []FolderProgress) {
	if m == nil || len(folders) == 0 {
		return
	}
	cfg := m.store.GetNetdiskConfig()
	destKey := netdiskDestKey(cfg)
	nowSec := time.Now().Unix()
	nowMs := time.Now().UnixMilli()

	var toPersist []statsdb.NetdiskFileHash
	changed := false

	for _, f := range folders {
		if f.SyncMode != 1 || f.StoppedBy != "" || f.IsTransferring {
			continue
		}
		if f.FolderStatus != "listening" || f.Progress < 100 || f.RunningInfo.FailFileCount > 0 {
			continue
		}
		taskKey := normalizePathKey(f.LocalRootPath)
		if taskKey == "" {
			continue
		}
		exSet := make(map[string]struct{}, len(f.ExcludePaths))
		for _, ex := range f.ExcludePaths {
			if norm := normalizeExcludeRelPath(ex); norm != "" {
				exSet[strings.ToLower(norm)] = struct{}{}
			}
		}

		folderPersisted := 0
		m.assignedMu.Lock()
		for _, it := range m.assigned {
			if it.Status != "uploading" || normalizePathKey(it.TaskDirPath) != taskKey {
				continue
			}
			sub := strings.ToLower(filepath.Base(filepath.Clean(it.Directory)))
			if _, excluded := exSet[sub]; excluded {
				continue
			}
			// 若上传期间 OSS 已入库 SHA-256，零 I/O 补齐
			if it.ContentSHA256 == "" {
				if sha, _ := m.store.LookupKnownEpisodeSHA256(it.EpisodeID, it.FileName, it.FileSize); sha != "" {
					it.ContentSHA256 = sha
				}
			}
			it.Status = "uploaded"
			it.Message = "已同步至网盘"
			it.UpdatedAt = nowMs
			changed = true
			folderPersisted++

			shaKey := it.ContentSHA256
			if shaKey == "" && it.ContentMD5 == "" {
				// 零 I/O 占位主键：仅凭 episode_id + 文件大小防止同条目重复上传，不额外读盘算哈希
				shaKey = fmt.Sprintf("ep:%s:%d", it.EpisodeID, it.FileSize)
			}
			toPersist = append(toPersist, statsdb.NetdiskFileHash{
				ContentSHA256: shaKey,
				ContentMD5:    it.ContentMD5,
				DestKey:       destKey,
				EpisodeID:     it.EpisodeID,
				TaskDir:       it.TaskDir,
				FileName:      it.FileName,
				FileSize:      it.FileSize,
				FileMtimeMs:   it.FileMtimeMs,
				RemotePath:    f.RemoteRootPath,
				RemoteFileID:  f.RemoteRootPathID,
				Source:        "local_sync",
				UploadedAt:    nowSec,
			})
		}
		m.assignedMu.Unlock()

		if folderPersisted > 0 {
			m.store.UpsertNetdiskFolderProgress(statsdb.NetdiskFolderProgressUpdate{
				TaskType:      "sync_up",
				LocalPath:     f.LocalRootPath,
				RemotePath:    f.RemoteRootPath,
				RemoteFileID:  f.RemoteRootPathID,
				Status:        "completed",
				Progress:      100,
				TotalFiles:    f.RunningInfo.TotalFileCount,
				FinishedFiles: f.RunningInfo.FinishedFileCount,
				TotalBytes:    f.RunningInfo.TotalSize,
				FinishedBytes: f.RunningInfo.FinishedFileSize,
				Message:       "网盘单向备份完成",
			})
		}
	}

	for _, rec := range toPersist {
		_ = m.store.UpsertNetdiskFileHash(rec)
	}
	if changed {
		// 若全部任务均已传完且本机不再处于活跃上传，立即释放 PG 内网独占租约供其他机器使用
		if !m.isActivelyUploadingNetdisk() {
			relCtx, cancel := context.WithTimeout(m.ctx, 3*time.Second)
			_, _ = m.ApplyUploadRouteToDaemon(relCtx)
			cancel()
		}
		m.hub.TriggerRefresh()
	}
}

// OnFileSyncCompleted 在守护进程 WebSocket 上报单文件同步成功时，将对应主 *FIN.mcap 所属条目实时跃迁为「已上传」并零 I/O 入库去重记录
func (m *Manager) OnFileSyncCompleted(localRootPath, filename string) {
	if m == nil || strings.TrimSpace(localRootPath) == "" || strings.TrimSpace(filename) == "" {
		return
	}
	lowName := strings.ToLower(strings.TrimSpace(filename))
	if !strings.HasSuffix(lowName, "fin.mcap") {
		return
	}

	taskKey := normalizePathKey(localRootPath)
	cfg := m.store.GetNetdiskConfig()
	destKey := netdiskDestKey(cfg)
	nowSec := time.Now().Unix()
	nowMs := time.Now().UnixMilli()

	var toPersist []statsdb.NetdiskFileHash
	changed := false

	m.assignedMu.Lock()
	for _, it := range m.assigned {
		if it.Status != "uploading" && it.Status != "pending" {
			continue
		}
		if normalizePathKey(it.TaskDirPath) != taskKey {
			continue
		}
		if !matchActiveFileToEpisode(*it, localRootPath, filename) {
			continue
		}
		if it.ContentSHA256 == "" {
			if sha, _ := m.store.LookupKnownEpisodeSHA256(it.EpisodeID, it.FileName, it.FileSize); sha != "" {
				it.ContentSHA256 = sha
			}
		}
		it.Status = "uploaded"
		it.TransferStage = "completed"
		it.Progress = 100
		it.SpeedBytesPerSecond = 0
		it.CurrentFile = ""
		it.Message = "已同步至网盘"
		it.UpdatedAt = nowMs
		changed = true

		shaKey := it.ContentSHA256
		if shaKey == "" && it.ContentMD5 == "" {
			shaKey = fmt.Sprintf("ep:%s:%d", it.EpisodeID, it.FileSize)
		}
		toPersist = append(toPersist, statsdb.NetdiskFileHash{
			ContentSHA256: shaKey,
			ContentMD5:    it.ContentMD5,
			DestKey:       destKey,
			EpisodeID:     it.EpisodeID,
			TaskDir:       it.TaskDir,
			FileName:      it.FileName,
			FileSize:      it.FileSize,
			FileMtimeMs:   it.FileMtimeMs,
			RemotePath:    formatAutoDestLabel(cfg),
			RemoteFileID:  cfg.AutoDestFileID,
			Source:        "local_sync",
			UploadedAt:    nowSec,
		})
	}
	m.assignedMu.Unlock()

	for _, rec := range toPersist {
		_ = m.store.UpsertNetdiskFileHash(rec)
	}
	if changed {
		if !m.isActivelyUploadingNetdisk() {
			relCtx, cancel := context.WithTimeout(m.ctx, 3*time.Second)
			_, _ = m.ApplyUploadRouteToDaemon(relCtx)
			cancel()
		}
		m.hub.TriggerRefresh()
	}
}

// PauseAllSyncFolders 暂停所有活跃中的单向备份同步目录（保留断点并立即释放内网独占租约）
func (m *Manager) PauseAllSyncFolders(ctx context.Context) (int, error) {
	list, err := m.daemonCli.ListFolders(ctx, []int{1})
	if err != nil {
		return 0, fmt.Errorf("查询网盘同步目录失败: %w", err)
	}
	paused := 0
	for _, f := range list {
		if f.StoppedBy != "" || strings.EqualFold(f.FolderStatus, "stopped") {
			continue
		}
		resp, sErr := m.daemonCli.StopFolder(ctx, f.LocalRootPath)
		if sErr == nil && resp != nil && resp.Code == 0 {
			paused++
			m.hub.ClearLiveFolder(f.LocalRootPath)
		}
	}
	// 同步标记内存队列中 uploading 条目为 paused，并立即释放 PG 内网独占租约让给其他正在上传的机器
	m.assignedMu.Lock()
	for _, it := range m.assigned {
		if it.Status == "uploading" {
			it.TransferStage = "paused"
			it.SpeedBytesPerSecond = 0
		}
	}
	m.assignedMu.Unlock()
	m.releaseIntranetLeaseOnExit(ctx)
	_, _ = m.ApplyUploadRouteToDaemon(ctx)
	if paused > 0 {
		m.hub.AppendLog(fmt.Sprintf("⏸ 已暂停 %d 个网盘同步目录上传（保留续传断点）", paused))
	}
	m.hub.TriggerRefresh()
	return paused, nil
}

// ResumeAllSyncFolders 恢复所有已暂停或尚未启动的单向备份同步目录（恢复前重新抢占内网独占租约，抢不到则回落公网）
func (m *Manager) ResumeAllSyncFolders(ctx context.Context) (int, error) {
	list, err := m.daemonCli.ListFolders(ctx, []int{1})
	if err != nil {
		return 0, fmt.Errorf("查询网盘同步目录失败: %w", err)
	}
	needResume := func(f FolderInfo) bool {
		return f.StoppedBy != "" ||
			strings.EqualFold(f.FolderStatus, "stopped") ||
			strings.EqualFold(f.FolderStatus, "created")
	}
	hasStopped := false
	for _, f := range list {
		if needResume(f) {
			hasStopped = true
			break
		}
	}
	if hasStopped {
		_, _ = m.ApplyUploadRouteForUpload(ctx)
	}
	resumed := 0
	for _, f := range list {
		if !needResume(f) {
			continue
		}
		resp, sErr := m.daemonCli.StartFolder(ctx, f.LocalRootPath)
		if sErr == nil && resp != nil && resp.Code == 0 {
			resumed++
		}
	}
	if resumed > 0 || !hasStopped {
		m.assignedMu.Lock()
		for _, it := range m.assigned {
			if it.Status == "uploading" && it.TransferStage == "paused" {
				it.TransferStage = "queued"
			}
		}
		m.assignedMu.Unlock()
	}
	if resumed > 0 {
		m.hub.AppendLog(fmt.Sprintf("▶ 已恢复 %d 个网盘同步目录上传", resumed))
	}
	m.hub.TriggerRefresh()
	return resumed, nil
}

// matchActiveFileToEpisode 判断 file-sync 上报的活跃文件名是否归属于指定自动队列条目
func matchActiveFileToEpisode(item AssignedEpisodeItem, folderRoot, rawFilename string) bool {
	fn := strings.TrimSpace(strings.ReplaceAll(rawFilename, "\\", "/"))
	if fn == "" {
		return false
	}
	lowFn := strings.ToLower(fn)
	lowRoot := strings.TrimRight(strings.ToLower(strings.ReplaceAll(strings.TrimSpace(folderRoot), "\\", "/")), "/")
	rel := strings.TrimLeft(lowFn, "/")
	if lowRoot != "" {
		if strings.HasPrefix(lowFn, lowRoot+"/") {
			rel = strings.TrimLeft(strings.TrimPrefix(lowFn, lowRoot+"/"), "/")
		}
	}

	epSubdir := strings.ToLower(filepath.Base(filepath.Clean(item.Directory)))
	epID := strings.ToLower(strings.TrimSpace(item.EpisodeID))
	baseName := strings.ToLower(strings.TrimSpace(item.FileName))

	if strings.Contains(rel, "/") {
		parts := strings.Split(rel, "/")
		first := parts[0]
		if epSubdir != "" && first == epSubdir {
			return true
		}
		if epID != "" && first == epID {
			return true
		}
		if epSubdir != "" && strings.Contains("/"+rel+"/", "/"+epSubdir+"/") {
			return true
		}
		if epID != "" && strings.Contains("/"+rel+"/", "/"+epID+"/") {
			return true
		}
		return false
	}

	if baseName != "" && rel == baseName {
		return true
	}
	if epID != "" && strings.Contains(rel, epID) {
		return true
	}
	return false
}

// enrichAssignedItemsWithFolders 将守护进程目录的实时活跃文件进度与速率映射到对应自动分配条目，供列表字段直接展示
func enrichAssignedItemsWithFolders(items []AssignedEpisodeItem, folders []FolderProgress) ([]AssignedEpisodeItem, AssignedSummary) {
	byTask := make(map[string]FolderProgress, len(folders))
	for _, f := range folders {
		k := normalizePathKey(f.LocalRootPath)
		if k != "" {
			byTask[k] = f
		}
	}

	out := make([]AssignedEpisodeItem, len(items))
	var sum AssignedSummary

	for i, it := range items {
		cur := it
		if cur.Status == "uploaded" {
			cur.Progress = 100
			cur.TransferStage = "completed"
			cur.SpeedBytesPerSecond = 0
		} else if cur.Status != "duplicate" && cur.Status != "error" {
			if f, ok := byTask[normalizePathKey(cur.TaskDirPath)]; ok {
				var matchedFiles []ActiveFileItem
				for _, af := range f.ActiveFiles {
					if matchActiveFileToEpisode(cur, f.LocalRootPath, af.Filename) {
						matchedFiles = append(matchedFiles, af)
					}
				}
				if len(matchedFiles) > 0 {
					cur.Status = "uploading"
					var totalSpeed int64
					chosen := matchedFiles[0]
					for _, af := range matchedFiles {
						totalSpeed += af.Speed
						// 优先展示实际上传（非 hash）或主 FIN.mcap 的进度
						if chosen.SpeedType == "hash" && af.SpeedType != "hash" {
							chosen = af
						} else if strings.HasSuffix(strings.ToLower(af.Filename), "fin.mcap") {
							chosen = af
						}
					}
					cur.SpeedBytesPerSecond = totalSpeed
					cur.Progress = min(max(float64(chosen.Progress), 0), 100)
					cur.CurrentFile = filepath.Base(strings.ReplaceAll(chosen.Filename, "\\", "/"))
					if chosen.SpeedType == "hash" {
						cur.TransferStage = "hashing"
					} else {
						cur.TransferStage = "uploading"
					}
				} else if cur.Status == "uploading" {
					isStopped := f.StoppedBy != "" || f.FolderStatus == "stopped"
					if isStopped {
						cur.TransferStage = "paused"
						cur.SpeedBytesPerSecond = 0
					} else if f.FolderStatus == "scanning" {
						cur.TransferStage = "scanning"
					} else {
						cur.TransferStage = "queued"
					}
				}
			}
		}

		out[i] = cur
		sum.Total++
		sum.TotalBytes += cur.FileSize
		switch cur.Status {
		case "pending":
			sum.Pending++
		case "hashing":
			sum.Hashing++
		case "uploading":
			sum.Uploading++
		case "uploaded":
			sum.Uploaded++
		case "duplicate":
			sum.Duplicate++
			sum.DuplicateBytes += cur.FileSize
		case "error":
			sum.Error++
		}
	}

	return out, sum
}
