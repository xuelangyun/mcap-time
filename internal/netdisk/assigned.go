package netdisk

import (
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"mcap-time/internal/statsdb"
)

// cachedFileHash 缓存在内存中的单文件哈希结果，避免同一未变更文件反复读盘计算
type cachedFileHash struct {
	sha256 string
	md5    string
	size   int64
}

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

func makeFileHashCacheKey(filePath string, fileSize int64, mtimeMs float64) string {
	clean := normalizePathKey(filePath)
	if clean == "" || fileSize <= 0 {
		return ""
	}
	return fmt.Sprintf("%s|%d|%d", clean, fileSize, int64(mtimeMs))
}

func (m *Manager) getCachedFileHash(filePath string, fileSize int64, mtimeMs float64) (cachedFileHash, bool) {
	key := makeFileHashCacheKey(filePath, fileSize, mtimeMs)
	if key == "" {
		return cachedFileHash{}, false
	}
	m.hashCacheMu.RLock()
	v, ok := m.fileHashCache[key]
	m.hashCacheMu.RUnlock()
	return v, ok
}

func (m *Manager) putCachedFileHash(filePath string, fileSize int64, mtimeMs float64, val cachedFileHash) {
	key := makeFileHashCacheKey(filePath, fileSize, mtimeMs)
	if key == "" {
		return
	}
	m.hashCacheMu.Lock()
	if len(m.fileHashCache) > 8192 {
		clear(m.fileHashCache)
	}
	m.fileHashCache[key] = val
	m.hashCacheMu.Unlock()
}

// applyZeroIODedupLocked 仅使用内存哈希缓存与 SQLite 已有记录执行零磁盘 I/O 快速去重（绝不读盘算哈希、绝不阻塞上传）
func (m *Manager) applyZeroIODedupLocked(item *AssignedEpisodeItem, cfg statsdb.NetdiskConfig, destKey string) {
	if item == nil || item.Status == "uploading" {
		return
	}
	item.destKey = destKey

	// 1. 优先查内存哈希缓存（避免重复读盘）
	if item.ContentSHA256 == "" || item.ContentMD5 == "" {
		if c, ok := m.getCachedFileHash(item.FilePath, item.FileSize, item.FileMtimeMs); ok {
			if item.ContentSHA256 == "" {
				item.ContentSHA256 = c.sha256
			}
			if item.ContentMD5 == "" {
				item.ContentMD5 = c.md5
			}
		}
	}

	// 2. 零 I/O 复用 OSS upload_records 清单里已经算好的 SHA-256
	if item.ContentSHA256 == "" {
		if sha, _ := m.store.LookupKnownEpisodeSHA256(item.EpisodeID, item.FileName, item.FileSize); sha != "" {
			item.ContentSHA256 = sha
		}
	}

	if !cfg.HashDedupEnabled {
		return
	}

	// 3. 查 SQLite 已登记的同 episode_id 记录（零 I/O）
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

// RecheckAssignedHashes 由用户手动点击「哈希去重核对」按需触发：
// 计算缺失的 SHA-256/MD5（命中内存缓存的文件不重算）并与本地库 + 云端 NeedHash=1 核对重复项。
func (m *Manager) RecheckAssignedHashes(ctx context.Context) AssignedSummary {
	m.assignedMu.Lock()
	cfg := m.store.GetNetdiskConfig()
	destKey := netdiskDestKey(cfg)
	for _, it := range m.assigned {
		if it.Status == "uploading" {
			continue
		}
		it.destKey = destKey
		if it.Status == "duplicate" || it.Status == "error" {
			it.Status = "pending"
			it.DedupReason = ""
			it.Message = ""
		}
	}
	m.assignedMu.Unlock()

	m.runAssignedHashCheck(ctx, true)
	m.hub.TriggerRefresh()
	_, sum := m.snapshotAssigned()
	return sum
}

func (m *Manager) runAssignedHashCheck(ctx context.Context, includeCloud bool) {
	cfg := m.store.GetNetdiskConfig()
	destKey := netdiskDestKey(cfg)

	m.assignedMu.RLock()
	ids := make([]string, 0, len(m.assigned))
	for id, it := range m.assigned {
		if it.Status == "pending" || (includeCloud && it.Status != "uploading") {
			ids = append(ids, id)
		}
	}
	m.assignedMu.RUnlock()
	sort.Strings(ids)

	var creds AccountCredentials
	cloudReady := false
	if includeCloud && cfg.HashDedupEnabled && (strings.TrimSpace(cfg.AutoDestPath) != "" || cfg.AutoDestFileID > 0) {
		if c, err := m.BuildCloudCredentials(); err == nil {
			creds = c
			cloudReady = true
		}
	}
	cloudCache := newCloudDedupCache(m.cloudCli, creds, cfg.AutoDestSpace, cfg.AutoDestPath, cfg.AutoDestFileID)

	for _, id := range ids {
		if ctx.Err() != nil {
			return
		}
		m.ensureItemHashedAndChecked(ctx, id, cfg, destKey, cloudReady, cloudCache)
	}
}

func (m *Manager) ensureItemHashedAndChecked(
	ctx context.Context,
	id string,
	cfg statsdb.NetdiskConfig,
	destKey string,
	checkCloud bool,
	cloudCache *cloudDedupCache,
) {
	m.assignedMu.Lock()
	it, ok := m.assigned[id]
	if !ok || it.Status == "uploading" {
		m.assignedMu.Unlock()
		return
	}
	m.applyZeroIODedupLocked(it, cfg, destKey)
	if it.Status == "duplicate" && !checkCloud {
		m.assignedMu.Unlock()
		m.hub.TriggerRefresh()
		return
	}
	needCompute := it.ContentSHA256 == "" || (checkCloud && it.ContentMD5 == "")
	filePath := it.FilePath
	dirPath := it.Directory
	epID := it.EpisodeID
	fileName := it.FileName
	fileSize := it.FileSize
	mtimeMs := it.FileMtimeMs
	if needCompute {
		it.Status = "hashing"
		it.Message = "正在计算 SHA-256 / MD5 哈希…"
		it.UpdatedAt = time.Now().UnixMilli()
	}
	m.assignedMu.Unlock()

	if needCompute {
		m.hub.TriggerRefresh()
		shaHex, md5Hex, actualSize, err := m.computeEpisodeDualHash(ctx, filePath, dirPath, fileSize, mtimeMs)
		if err != nil {
			m.assignedMu.Lock()
			if cur, exists := m.assigned[id]; exists && cur.Status == "hashing" {
				cur.Status = "error"
				cur.Message = "哈希计算失败: " + err.Error()
				cur.UpdatedAt = time.Now().UnixMilli()
			}
			m.assignedMu.Unlock()
			m.hub.TriggerRefresh()
			return
		}
		m.assignedMu.Lock()
		if cur, exists := m.assigned[id]; exists {
			cur.ContentSHA256 = shaHex
			cur.ContentMD5 = md5Hex
			if actualSize > 0 {
				cur.FileSize = actualSize
			}
			if cur.Status == "hashing" {
				cur.Status = "pending"
				cur.Message = ""
			}
			cur.UpdatedAt = time.Now().UnixMilli()
		}
		m.assignedMu.Unlock()
	}

	m.assignedMu.RLock()
	it, ok = m.assigned[id]
	if !ok {
		m.assignedMu.RUnlock()
		return
	}
	shaHex := it.ContentSHA256
	md5Hex := it.ContentMD5
	taskDir := it.TaskDir
	mtimeMs = it.FileMtimeMs
	m.assignedMu.RUnlock()

	if !cfg.HashDedupEnabled {
		m.hub.TriggerRefresh()
		return
	}

	// 1. 本地 SQLite 哈希去重库校验
	if hit, err := m.store.LookupNetdiskHashMatch(destKey, shaHex, md5Hex); err == nil && hit != nil {
		m.assignedMu.Lock()
		if cur, exists := m.assigned[id]; exists && cur.Status != "uploading" {
			cur.Status = "duplicate"
			cur.DedupReason = formatLocalDedupReason(hit, epID)
			cur.Message = ""
			cur.destKey = destKey
			cur.UpdatedAt = time.Now().UnixMilli()
		}
		m.assignedMu.Unlock()
		m.hub.TriggerRefresh()
		return
	}

	// 2. 云端网盘实时 MD5 哈希核对（仅手动核对时触发）
	if checkCloud && cloudCache != nil && md5Hex != "" {
		if cloudHit, found := cloudCache.LookupEpisodeFileByMD5(ctx, taskDir, epID, fileName, md5Hex, fileSize); found {
			_ = m.store.UpsertNetdiskFileHash(statsdb.NetdiskFileHash{
				ContentSHA256: shaHex,
				ContentMD5:    md5Hex,
				DestKey:       destKey,
				EpisodeID:     epID,
				TaskDir:       taskDir,
				FileName:      fileName,
				FileSize:      fileSize,
				FileMtimeMs:   mtimeMs,
				RemotePath:    cloudHit.Path,
				RemoteFileID:  cloudHit.ID,
				Source:        "cloud_hash",
				UploadedAt:    time.Now().Unix(),
			})
			m.assignedMu.Lock()
			if cur, exists := m.assigned[id]; exists && cur.Status != "uploading" {
				cur.Status = "duplicate"
				cur.DedupReason = fmt.Sprintf("云端网盘 MD5 哈希命中（已存在：%s）", cloudHit.Name)
				cur.Message = ""
				cur.destKey = destKey
				cur.UpdatedAt = time.Now().UnixMilli()
			}
			m.assignedMu.Unlock()
			m.hub.TriggerRefresh()
			return
		}
	}

	m.hub.TriggerRefresh()
}

// computeEpisodeDualHash 串行流式单遍读取主 *FIN.mcap 文件，同时产出 SHA-256 与 MD5，
// 并按 (路径, 大小, 修改时间) 强缓存结果，确保同一文件绝不重复计算哈希。
func (m *Manager) computeEpisodeDualHash(ctx context.Context, filePath, dirPath string, knownSize int64, knownMtimeMs float64) (shaHex, md5Hex string, size int64, err error) {
	target := strings.TrimSpace(filePath)
	if target == "" && strings.TrimSpace(dirPath) != "" {
		if entries, rErr := os.ReadDir(dirPath); rErr == nil {
			for _, e := range entries {
				if e.IsDir() {
					continue
				}
				low := strings.ToLower(e.Name())
				if strings.HasSuffix(low, "fin.mcap") {
					target = filepath.Join(dirPath, e.Name())
					break
				}
			}
		}
	}
	if target == "" {
		return "", "", 0, fmt.Errorf("未找到主 FIN.mcap 文件")
	}

	fi, statErr := os.Stat(target)
	if statErr != nil {
		return "", "", 0, statErr
	}
	actualSize := fi.Size()
	actualMtimeMs := float64(fi.ModTime().UnixMilli())

	if cached, ok := m.getCachedFileHash(target, actualSize, actualMtimeMs); ok {
		return cached.sha256, cached.md5, cached.size, nil
	}
	if knownSize == actualSize && knownMtimeMs > 0 {
		if cached, ok := m.getCachedFileHash(target, knownSize, knownMtimeMs); ok {
			return cached.sha256, cached.md5, cached.size, nil
		}
	}

	select {
	case m.hashGate <- struct{}{}:
		defer func() { <-m.hashGate }()
	case <-ctx.Done():
		return "", "", 0, ctx.Err()
	}

	// 二次检查缓存，避免并发排队时重复读盘
	if cached, ok := m.getCachedFileHash(target, actualSize, actualMtimeMs); ok {
		return cached.sha256, cached.md5, cached.size, nil
	}

	f, err := os.Open(target)
	if err != nil {
		return "", "", 0, err
	}
	defer f.Close()

	shaH := sha256.New()
	md5H := md5.New()
	mw := io.MultiWriter(shaH, md5H)
	buf := make([]byte, 256*1024)
	var total int64
	for {
		if ctx.Err() != nil {
			return "", "", 0, ctx.Err()
		}
		n, rErr := f.Read(buf)
		if n > 0 {
			_, _ = mw.Write(buf[:n])
			total += int64(n)
		}
		if rErr == io.EOF {
			break
		}
		if rErr != nil {
			return "", "", 0, rErr
		}
	}
	shaOut := hex.EncodeToString(shaH.Sum(nil))
	md5Out := hex.EncodeToString(md5H.Sum(nil))
	resVal := cachedFileHash{sha256: shaOut, md5: md5Out, size: total}
	m.putCachedFileHash(target, actualSize, actualMtimeMs, resVal)
	if knownMtimeMs > 0 && int64(knownMtimeMs) != int64(actualMtimeMs) {
		m.putCachedFileHash(target, total, knownMtimeMs, resVal)
	}
	return shaOut, md5Out, total, nil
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
		taskDirPath string
		taskDirName string
		pendingIDs  []string
		excludeMap  map[string]struct{}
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
					taskDirPath: it.TaskDirPath,
					taskDirName: it.TaskDir,
					excludeMap:  make(map[string]struct{}),
				}
				groups[k] = g
			}
			g.pendingIDs = append(g.pendingIDs, it.ID)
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
			if it.Status == "duplicate" || it.Status == "uploaded" || it.Status == "error" {
				sub := filepath.Base(filepath.Clean(it.Directory))
				if sub != "" && sub != "." && sub != ".." {
					g.excludeMap[sub] = struct{}{}
				}
			}
		}
	}
	m.assignedMu.Unlock()

	res.CompletedCount = totalPending
	res.DuplicateCount = duplicateCount

	if len(groups) == 0 {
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
		excludes := make([]string, 0, len(g.excludeMap))
		for sub := range g.excludeMap {
			excludes = append(excludes, sub)
		}
		sort.Strings(excludes)

		cleanLocal := filepath.Clean(g.taskDirPath)
		dirName := g.taskDirName
		if dirName == "" {
			dirName = filepath.Base(cleanLocal)
		}

		if ex, exists := existingByLocal[normalizePathKey(cleanLocal)]; exists {
			toDel, toAdd := diffExcludePaths(ex.ExcludePaths, excludes)
			if len(toDel) > 0 {
				_, _ = m.daemonCli.DelExcludePaths(ctx, ex.LocalRootPath, toDel)
			}
			if len(toAdd) > 0 {
				_, _ = m.daemonCli.AddExcludePaths(ctx, ex.LocalRootPath, toAdd)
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
				m.markAssignedStatus(g.pendingIDs, "error", msg)
				continue
			}
			res.StartedDirs++
			res.ReusedDirs++
			startedNames = append(startedNames, dirName)
			m.markAssignedStatus(g.pendingIDs, "uploading", "已交给网盘上传（file-sync 秒传/续传）")
			m.store.MarkNetdiskFolderRecordStatus(ex.LocalRootPath, "scanning", "自动触发网盘增量补传")
			continue
		}

		item := BatchFolderItem{
			SyncMode:       1,
			LocalRootPath:  cleanLocal,
			RemoteSpace:    cfg.AutoDestSpace,
			ExcludePaths:   excludes,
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
			m.markAssignedStatus(g.pendingIDs, "uploading", "已交给网盘上传（file-sync 秒传/续传）")
		} else {
			res.FailedDirs++
			msg := "创建目录备份失败"
			if len(batchRes) > 0 && batchRes[0].Message != "" {
				msg = batchRes[0].Message
			}
			failDetails = append(failDetails, fmt.Sprintf("%s(%s)", dirName, msg))
			m.markAssignedStatus(g.pendingIDs, "error", msg)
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
			exSet[strings.ToLower(strings.TrimSpace(ex))] = struct{}{}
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
		if f.StoppedBy != "" || f.FolderStatus == "stopped" {
			continue
		}
		resp, sErr := m.daemonCli.StopFolder(ctx, f.LocalRootPath)
		if sErr == nil && resp != nil && resp.Code == 0 {
			paused++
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
	m.hub.TriggerRefresh()
	return paused, nil
}

// ResumeAllSyncFolders 恢复所有已暂停的单向备份同步目录（恢复前重新抢占内网独占租约，抢不到则回落公网）
func (m *Manager) ResumeAllSyncFolders(ctx context.Context) (int, error) {
	list, err := m.daemonCli.ListFolders(ctx, []int{1})
	if err != nil {
		return 0, fmt.Errorf("查询网盘同步目录失败: %w", err)
	}
	hasStopped := false
	for _, f := range list {
		if f.StoppedBy != "" || f.FolderStatus == "stopped" {
			hasStopped = true
			break
		}
	}
	if hasStopped {
		_, _ = m.ApplyUploadRouteForUpload(ctx)
	}
	resumed := 0
	for _, f := range list {
		if f.StoppedBy == "" && f.FolderStatus != "stopped" {
			continue
		}
		resp, sErr := m.daemonCli.StartFolder(ctx, f.LocalRootPath)
		if sErr == nil && resp != nil && resp.Code == 0 {
			resumed++
		}
	}
	if resumed > 0 {
		m.assignedMu.Lock()
		for _, it := range m.assigned {
			if it.Status == "uploading" && it.TransferStage == "paused" {
				it.TransferStage = "queued"
			}
		}
		m.assignedMu.Unlock()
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

// cloudDedupCache 在单轮手动去重核对期间缓存云端目录层级列表，避免重复请求 /v8/file/list-v2
type cloudDedupCache struct {
	client     *CloudClient
	creds      AccountCredentials
	space      string
	destPath   string
	destFileID int64

	destResolved bool
	destDirID    int64
	destEntries  []CloudEntry
	taskEntries  map[string][]CloudEntry // taskDirName(lower) -> episode dirs
}

func newCloudDedupCache(client *CloudClient, creds AccountCredentials, space, destPath string, destFileID int64) *cloudDedupCache {
	return &cloudDedupCache{
		client:      client,
		creds:       creds,
		space:       normalizeSpace(space),
		destPath:    CleanCloudPath(destPath),
		destFileID:  destFileID,
		taskEntries: make(map[string][]CloudEntry),
	}
}

func (c *cloudDedupCache) ensureDestChildren(ctx context.Context) ([]CloudEntry, bool) {
	if c.destResolved {
		return c.destEntries, c.destDirID >= 0
	}
	c.destResolved = true
	c.destDirID = -1

	parentID := c.destFileID
	parentPath := c.destPath
	if parentID <= 0 {
		if parentPath == "/" || parentPath == "" {
			if c.space == "all" {
				parentID = 0
				parentPath = "/"
			} else {
				return nil, false
			}
		} else {
			res, err := c.client.ResolvePath(ctx, c.creds, c.space, parentPath)
			if err != nil || res == nil {
				return nil, false
			}
			parentID = res.DirID
			parentPath = res.DirPath
		}
	}

	listRes, err := c.client.ListSpaceDir(ctx, c.creds, c.space, parentID, parentPath, false, "")
	if err != nil || listRes == nil {
		return nil, false
	}
	c.destDirID = parentID
	c.destEntries = listRes.Entries
	return c.destEntries, true
}

// LookupEpisodeFileByMD5 按云端 <dest>/<taskDir>/<episodeDir> 路径查询文件列表（NeedHash=1）并比对 MD5 哈希
func (c *cloudDedupCache) LookupEpisodeFileByMD5(ctx context.Context, taskDir, episodeDir, fileName, wantMD5 string, wantSize int64) (CloudEntry, bool) {
	wantMD5 = strings.ToLower(strings.TrimSpace(wantMD5))
	if wantMD5 == "" || c == nil || c.client == nil {
		return CloudEntry{}, false
	}
	destKids, ok := c.ensureDestChildren(ctx)
	if !ok {
		return CloudEntry{}, false
	}

	taskKey := strings.ToLower(strings.TrimSpace(taskDir))
	epDirs, cached := c.taskEntries[taskKey]
	if !cached {
		var taskEntry *CloudEntry
		for i := range destKids {
			if destKids[i].IsDir && strings.EqualFold(destKids[i].Name, taskDir) {
				e := destKids[i]
				taskEntry = &e
				break
			}
		}
		if taskEntry == nil || taskEntry.ID <= 0 {
			c.taskEntries[taskKey] = nil
			return CloudEntry{}, false
		}
		listRes, err := c.client.ListSpaceDir(ctx, c.creds, c.space, taskEntry.ID, taskEntry.Path, false, "")
		if err != nil || listRes == nil {
			c.taskEntries[taskKey] = nil
			return CloudEntry{}, false
		}
		epDirs = listRes.Entries
		c.taskEntries[taskKey] = epDirs
	}
	if len(epDirs) == 0 {
		return CloudEntry{}, false
	}

	var epEntry *CloudEntry
	for i := range epDirs {
		if epDirs[i].IsDir && strings.EqualFold(epDirs[i].Name, episodeDir) {
			e := epDirs[i]
			epEntry = &e
			break
		}
	}
	if epEntry == nil || epEntry.ID <= 0 {
		return CloudEntry{}, false
	}

	filesRes, err := c.client.ListSpaceDir(ctx, c.creds, c.space, epEntry.ID, epEntry.Path, true, "")
	if err != nil || filesRes == nil {
		return CloudEntry{}, false
	}
	for _, f := range filesRes.Entries {
		if f.IsDir {
			continue
		}
		if f.Hash != "" && strings.EqualFold(f.Hash, wantMD5) {
			return f, true
		}
		if fileName != "" && strings.EqualFold(f.Name, fileName) && wantSize > 0 && f.Size == wantSize && f.Hash == "" {
			return f, true
		}
	}
	return CloudEntry{}, false
}
