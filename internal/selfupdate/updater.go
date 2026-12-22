package selfupdate

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	// DefaultRepo 为默认 GitHub 仓库路径（owner/repo）
	DefaultRepo = "xuelangyun/mcap-time"

	minValidBinaryBytes = 512 * 1024        // 可执行文件最小合法体积（512 KiB），防止错误页覆盖原程序
	maxArchiveBytes     = 256 * 1024 * 1024 // 单个更新包上限（256 MiB）
)

// DefaultMirrors 为默认 GitHub 加速代理前缀列表（按顺序自动回退，末尾空串表示直连 GitHub）
var DefaultMirrors = []string{
	"https://xsadwsd.kdns.fr/",
	"https://ghfast.top/",
	"https://gh-proxy.com/",
	"https://mirror.ghproxy.com/",
	"",
}

// Config 定义自我更新管理器的初始化配置
type Config struct {
	Repo           string                // GitHub 仓库（owner/repo），默认 xuelangyun/mcap-time
	CurrentVersion string                // 当前构建版本号（如 v0.0.160 或 dev）
	DefaultProxy   string                // 默认优先使用的 GitHub 加速前缀（可为空）
	IsBusy         func() (bool, string) // 检查当前是否存在活跃上传或扫描任务（返回是否忙碌及原因）
	OnRestart      func()                // 替换完成后触发优雅退出并拉起新进程
}

// ReleaseInfo 描述检测到的 GitHub Release 版本信息
type ReleaseInfo struct {
	TagName     string `json:"tagName"`               // 最新版本标签（如 v0.0.160）
	Name        string `json:"name"`                  // 发布标题
	Body        string `json:"body,omitempty"`        // 更新说明
	PublishedAt string `json:"publishedAt,omitempty"` // 发布时间
	HTMLURL     string `json:"htmlUrl"`               // GitHub Release 页面地址
	AssetName   string `json:"assetName"`             // 匹配当前平台的压缩包名称
	DownloadURL string `json:"downloadUrl"`           // 原始 GitHub 下载地址
	AssetSize   int64  `json:"assetSize,omitempty"`   // 压缩包大小（字节）
	CheckedVia  string `json:"checkedVia,omitempty"`  // 本次检查命中的加速源（空表示直连）
}

// Status 描述自我更新模块对外暴露的完整状态快照
type Status struct {
	CurrentVersion   string       `json:"currentVersion"`             // 当前程序版本
	Repo             string       `json:"repo"`                       // GitHub 仓库
	GOOS             string       `json:"goos"`                       // 当前操作系统
	GOARCH           string       `json:"goarch"`                     // 当前架构
	CanSelfUpdate    bool         `json:"canSelfUpdate"`              // 当前运行环境是否支持自我替换
	SelfUpdateNote   string       `json:"selfUpdateNote,omitempty"`   // 不支持时的原因说明
	Busy             bool         `json:"busy"`                       // 当前后台是否处于上传/扫描忙碌状态
	BusyReason       string       `json:"busyReason,omitempty"`       // 忙碌原因说明
	DefaultMirrors   []string     `json:"defaultMirrors"`             // 内置 GitHub 加速列表
	CustomProxy      string       `json:"customProxy"`                // 用户自定义加速前缀
	Phase            string       `json:"phase"`                      // idle | checking | waiting_idle | downloading | extracting | replacing | restarting | error
	HasUpdate        bool         `json:"hasUpdate"`                  // 是否存在新版本
	Latest           *ReleaseInfo `json:"latest,omitempty"`           // 最新版本信息
	CheckedAt        string       `json:"checkedAt,omitempty"`        // 最近一次检查时间（RFC3339）
	ActiveMirror     string       `json:"activeMirror,omitempty"`     // 当前正在使用的加速源
	DownloadedBytes  int64        `json:"downloadedBytes,omitempty"`  // 已下载字节数
	TotalBytes       int64        `json:"totalBytes,omitempty"`       // 总字节数
	Progress         float64      `json:"progress,omitempty"`         // 下载进度 0..1
	SpeedBytesPerSec float64      `json:"speedBytesPerSec,omitempty"` // 实时下载速度（B/s）
	Message          string       `json:"message,omitempty"`          // 当前阶段提示
	Error            string       `json:"error,omitempty"`            // 最近一次错误信息
}

// Manager 管理基于 GitHub Releases（支持加速代理）的版本检查与自我替换
type Manager struct {
	repo           string
	currentVersion string
	isBusy         func() (bool, string)
	onRestart      func()
	httpClient     *http.Client
	downloadClient *http.Client

	mu            sync.RWMutex
	customProxy   string
	phase         string
	hasUpdate     bool
	latest        *ReleaseInfo
	checkedAt     string
	activeMirror  string
	downloaded    int64
	totalBytes    int64
	progress      float64
	speedBPS      float64
	message       string
	lastError     string
	canSelfUpdate bool
	selfNote      string
	exePath       string
	waitCancel    context.CancelFunc
}

type githubReleaseAPI struct {
	TagName     string `json:"tag_name"`
	Name        string `json:"name"`
	Body        string `json:"body"`
	PublishedAt string `json:"published_at"`
	HTMLURL     string `json:"html_url"`
	Assets      []struct {
		Name               string `json:"name"`
		Size               int64  `json:"size"`
		BrowserDownloadURL string `json:"browser_download_url"`
	} `json:"assets"`
}

var releaseTagHrefRe = regexp.MustCompile(`/releases/tag/(v[0-9A-Za-z._-]+)`)

// NewManager 创建自我更新管理器实例
func NewManager(cfg Config) *Manager {
	repo := strings.TrimSpace(cfg.Repo)
	if repo == "" {
		repo = DefaultRepo
	}
	ver := strings.TrimSpace(cfg.CurrentVersion)
	if ver == "" {
		ver = "dev"
	}
	exePath, canUpdate, note := detectExecutableSelfUpdateCapability()
	return &Manager{
		repo:           repo,
		currentVersion: ver,
		isBusy:         cfg.IsBusy,
		onRestart:      cfg.OnRestart,
		customProxy:    normalizeProxyPrefix(cfg.DefaultProxy),
		phase:          "idle",
		canSelfUpdate:  canUpdate,
		selfNote:       note,
		exePath:        exePath,
		httpClient: &http.Client{
			Timeout: 10 * time.Second,
		},
		downloadClient: &http.Client{
			Timeout: 10 * time.Minute,
		},
	}
}

// ExecutablePath 返回启动时解析到的当前可执行文件真实路径（替换前记录，避免 Linux 替换后 /proc/self/exe 失效）
func (m *Manager) ExecutablePath() string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.exePath
}

// CleanupOldBinary 清理上一次 Windows 自我更新遗留的 .old 备份文件（若旧进程尚未完全释放句柄，后台短暂重试）
func CleanupOldBinary() {
	if runtime.GOOS != "windows" {
		return
	}
	exePath, err := os.Executable()
	if err != nil || exePath == "" {
		return
	}
	if resolved, rErr := filepath.EvalSymlinks(exePath); rErr == nil && resolved != "" {
		exePath = resolved
	}
	oldPath := exePath + ".old"
	if _, err := os.Stat(oldPath); err != nil {
		return
	}
	if err := os.Remove(oldPath); err == nil {
		return
	}
	// Windows 重启瞬间旧进程可能还在释放文件锁，异步重试几次避免残留 .old
	go func(target string) {
		for i := 0; i < 10; i++ {
			time.Sleep(500 * time.Millisecond)
			if err := os.Remove(target); err == nil || os.IsNotExist(err) {
				return
			}
		}
		log.Printf("清理旧版本备份文件失败（%s）：文件仍被占用，下次启动将再次尝试", target)
	}(oldPath)
}

func (m *Manager) queryBusy() (bool, string) {
	if m.isBusy == nil {
		return false, ""
	}
	return m.isBusy()
}

// Status 返回当前更新状态快照
func (m *Manager) Status() Status {
	busy, reason := m.queryBusy()
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.statusLocked(busy, reason)
}

// Check 检查 GitHub 最新 Release 版本（优先走 GitHub 加速代理，失败自动依次回退）
func (m *Manager) Check(ctx context.Context, proxyOverride string, hasProxyOverride bool) (Status, error) {
	busy, reason := m.queryBusy()
	m.mu.Lock()
	if m.phase == "waiting_idle" || m.phase == "downloading" || m.phase == "extracting" || m.phase == "replacing" || m.phase == "restarting" {
		st := m.statusLocked(busy, reason)
		m.mu.Unlock()
		return st, errors.New("当前已在更新流程中，请先等待完成或取消等待")
	}
	if hasProxyOverride {
		m.customProxy = normalizeProxyPrefix(proxyOverride)
	}
	custom := m.customProxy
	m.phase = "checking"
	m.lastError = ""
	m.message = "正在通过 GitHub 加速源检查新版本…"
	m.mu.Unlock()

	mirrors := buildMirrorOrder(custom)
	rel, err := m.fetchLatestRelease(ctx, mirrors)
	now := time.Now().Format(time.RFC3339)
	busy, reason = m.queryBusy()

	m.mu.Lock()
	defer m.mu.Unlock()
	m.checkedAt = now
	if err != nil {
		m.phase = "error"
		m.lastError = err.Error()
		m.message = "检查更新失败"
		return m.statusLocked(busy, reason), err
	}

	m.latest = &rel
	m.hasUpdate = CompareVersion(rel.TagName, m.currentVersion) > 0
	m.phase = "idle"
	m.lastError = ""
	if m.hasUpdate {
		m.message = fmt.Sprintf("发现新版本 %s（当前 %s）", rel.TagName, m.currentVersion)
	} else {
		m.message = fmt.Sprintf("当前已是最新版本（%s）", m.currentVersion)
	}
	return m.statusLocked(busy, reason), nil
}

// StartApply 手动触发更新：若后台忙碌且未强制执行，则自动等待任务空闲后再下载替换重启
func (m *Manager) StartApply(proxyOverride string, hasProxyOverride bool, force bool) (Status, error) {
	busy, reason := m.queryBusy()
	m.mu.Lock()
	if !m.canSelfUpdate {
		note := m.selfNote
		if note == "" {
			note = "当前运行环境不支持自我更新替换"
		}
		st := m.statusLocked(busy, reason)
		m.mu.Unlock()
		return st, errors.New(note)
	}
	if m.phase == "downloading" || m.phase == "extracting" || m.phase == "replacing" || m.phase == "restarting" {
		st := m.statusLocked(busy, reason)
		m.mu.Unlock()
		return st, errors.New("更新已在进行中，请勿重复触发")
	}
	// 若当前正在等待空闲且用户点「强制立即更新」，先取消等待协程再立即执行
	if m.phase == "waiting_idle" {
		if !force {
			st := m.statusLocked(busy, reason)
			m.mu.Unlock()
			return st, nil
		}
		if m.waitCancel != nil {
			m.waitCancel()
			m.waitCancel = nil
		}
	}
	if hasProxyOverride {
		m.customProxy = normalizeProxyPrefix(proxyOverride)
	}
	if m.latest == nil || m.latest.DownloadURL == "" {
		st := m.statusLocked(busy, reason)
		m.mu.Unlock()
		return st, errors.New("尚未获取到新版本下载信息，请先检查更新")
	}
	rel := *m.latest
	custom := m.customProxy
	exePath := m.exePath

	if busy && !force {
		waitCtx, cancel := context.WithCancel(context.Background())
		m.waitCancel = cancel
		m.phase = "waiting_idle"
		m.lastError = ""
		m.downloaded = 0
		m.totalBytes = rel.AssetSize
		m.progress = 0
		m.speedBPS = 0
		m.message = fmt.Sprintf("等待当前任务空闲后自动更新至 %s（%s）", rel.TagName, reason)
		st := m.statusLocked(busy, reason)
		m.mu.Unlock()
		go m.waitForIdleAndApply(waitCtx, rel, custom, exePath)
		return st, nil
	}

	m.phase = "downloading"
	m.lastError = ""
	m.downloaded = 0
	m.totalBytes = rel.AssetSize
	m.progress = 0
	m.speedBPS = 0
	m.message = fmt.Sprintf("准备下载 %s…", rel.AssetName)
	st := m.statusLocked(busy, reason)
	m.mu.Unlock()

	go m.runApply(rel, custom, exePath)
	return st, nil
}

// CancelPending 取消处于「等待空闲后自动更新」状态的更新任务
func (m *Manager) CancelPending() Status {
	busy, reason := m.queryBusy()
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.phase == "waiting_idle" {
		if m.waitCancel != nil {
			m.waitCancel()
			m.waitCancel = nil
		}
		m.phase = "idle"
		m.lastError = ""
		if m.latest != nil && m.hasUpdate {
			m.message = fmt.Sprintf("已取消自动等待，发现新版本 %s（当前 %s）", m.latest.TagName, m.currentVersion)
		} else {
			m.message = "已取消等待更新"
		}
	}
	return m.statusLocked(busy, reason)
}

func (m *Manager) waitForIdleAndApply(ctx context.Context, rel ReleaseInfo, customProxy string, exePath string) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			busy, reason := m.queryBusy()
			if busy {
				m.mu.Lock()
				if m.phase == "waiting_idle" {
					m.message = fmt.Sprintf("等待当前任务空闲后自动更新至 %s（%s）", rel.TagName, reason)
				}
				m.mu.Unlock()
				continue
			}
			m.mu.Lock()
			if m.phase != "waiting_idle" {
				m.mu.Unlock()
				return
			}
			m.waitCancel = nil
			m.phase = "downloading"
			m.message = fmt.Sprintf("当前任务已空闲，开始下载 %s…", rel.AssetName)
			m.mu.Unlock()
			m.runApply(rel, customProxy, exePath)
			return
		}
	}
}

func (m *Manager) runApply(rel ReleaseInfo, customProxy string, exePath string) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	exeDir := filepath.Dir(exePath)
	archiveTmp := filepath.Join(exeDir, fmt.Sprintf(".mcap-time-update-%d.tmp", time.Now().UnixNano()))
	defer func() { _ = os.Remove(archiveTmp) }()

	// 1. 依次尝试 GitHub 加速源下载压缩包
	mirrors := buildMirrorOrder(customProxy)
	if customProxy == "" && rel.CheckedVia != "" {
		mirrors = prioritizeMirror(mirrors, rel.CheckedVia)
	}
	if err := m.downloadWithFallback(ctx, rel.DownloadURL, mirrors, archiveTmp); err != nil {
		m.failApply("下载新版本失败：" + err.Error())
		return
	}

	// 2. 解压可执行文件并做魔数与体积校验
	m.setPhase("extracting", "正在解压并校验可执行文件…")
	stagedBin := filepath.Join(exeDir, fmt.Sprintf(".mcap-time-new-%d%s", time.Now().UnixNano(), exeSuffix()))
	if err := extractTargetBinary(archiveTmp, rel.AssetName, stagedBin); err != nil {
		_ = os.Remove(stagedBin)
		m.failApply("解压或校验更新包失败：" + err.Error())
		return
	}

	// 3. 原子替换当前可执行文件
	m.setPhase("replacing", "正在替换本地程序文件…")
	if err := replaceExecutable(exePath, stagedBin); err != nil {
		_ = os.Remove(stagedBin)
		m.failApply("替换程序文件失败：" + err.Error())
		return
	}

	// 4. 通知前端即将重启，延迟片刻让前端轮询收到 restarting 状态后优雅重启
	m.mu.Lock()
	m.phase = "restarting"
	m.progress = 1
	m.lastError = ""
	m.message = fmt.Sprintf("已更新至 %s，正在重启 MCAP Time…", rel.TagName)
	m.mu.Unlock()

	log.Printf("自我更新成功（%s -> %s），即将重启服务", m.currentVersion, rel.TagName)
	if m.onRestart != nil {
		time.Sleep(800 * time.Millisecond)
		m.onRestart()
	}
}

func (m *Manager) setPhase(phase, msg string) {
	m.mu.Lock()
	m.phase = phase
	m.message = msg
	m.mu.Unlock()
}

func (m *Manager) failApply(errMsg string) {
	log.Printf("自我更新失败: %s", errMsg)
	m.mu.Lock()
	m.phase = "error"
	m.lastError = errMsg
	m.message = "更新失败"
	m.mu.Unlock()
}

func (m *Manager) statusLocked(busy bool, busyReason string) Status {
	var latestCopy *ReleaseInfo
	if m.latest != nil {
		cp := *m.latest
		latestCopy = &cp
	}
	return Status{
		CurrentVersion:   m.currentVersion,
		Repo:             m.repo,
		GOOS:             runtime.GOOS,
		GOARCH:           runtime.GOARCH,
		CanSelfUpdate:    m.canSelfUpdate,
		SelfUpdateNote:   m.selfNote,
		Busy:             busy,
		BusyReason:       busyReason,
		DefaultMirrors:   append([]string(nil), DefaultMirrors...),
		CustomProxy:      m.customProxy,
		Phase:            m.phase,
		HasUpdate:        m.hasUpdate,
		Latest:           latestCopy,
		CheckedAt:        m.checkedAt,
		ActiveMirror:     m.activeMirror,
		DownloadedBytes:  m.downloaded,
		TotalBytes:       m.totalBytes,
		Progress:         m.progress,
		SpeedBytesPerSec: m.speedBPS,
		Message:          m.message,
		Error:            m.lastError,
	}
}

func (m *Manager) fetchLatestRelease(ctx context.Context, mirrors []string) (ReleaseInfo, error) {
	apiRaw := fmt.Sprintf("https://api.github.com/repos/%s/releases/latest", m.repo)
	webRaw := fmt.Sprintf("https://github.com/%s/releases/latest", m.repo)
	wantAsset := expectedAssetName(runtime.GOOS, runtime.GOARCH)
	if wantAsset == "" {
		return ReleaseInfo{}, fmt.Errorf("暂不支持当前平台（%s/%s）的自动打包更新", runtime.GOOS, runtime.GOARCH)
	}

	var errs []string
	// 第一轮：优先通过 GitHub API（经加速源或直连）获取完整 Release 元信息与更新日志
	for _, mirror := range mirrors {
		targetURL := applyMirror(mirror, apiRaw)
		rel, err := m.fetchReleaseViaAPI(ctx, targetURL, mirror, wantAsset)
		if err == nil {
			return rel, nil
		}
		errs = append(errs, fmt.Sprintf("[%s API] %v", mirrorLabel(mirror), err))
	}

	// 第二轮：若 API 触发限流或部分加速站不代理 api.github.com，则通过 releases/latest 页面重定向解析最新 tag
	for _, mirror := range mirrors {
		targetURL := applyMirror(mirror, webRaw)
		rel, err := m.fetchReleaseViaLatestPage(ctx, targetURL, mirror, wantAsset)
		if err == nil {
			return rel, nil
		}
		errs = append(errs, fmt.Sprintf("[%s Latest] %v", mirrorLabel(mirror), err))
	}

	return ReleaseInfo{}, fmt.Errorf("所有 GitHub 加速源均检查失败：%s", strings.Join(errs, "；"))
}

func (m *Manager) fetchReleaseViaAPI(ctx context.Context, url, mirror, wantAsset string) (ReleaseInfo, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return ReleaseInfo{}, err
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("User-Agent", "mcap-time-updater/"+m.currentVersion)

	resp, err := m.httpClient.Do(req)
	if err != nil {
		return ReleaseInfo{}, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return ReleaseInfo{}, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if err != nil {
		return ReleaseInfo{}, err
	}
	var api githubReleaseAPI
	if err := json.Unmarshal(body, &api); err != nil {
		return ReleaseInfo{}, fmt.Errorf("解析 JSON 失败: %w", err)
	}
	if strings.TrimSpace(api.TagName) == "" {
		return ReleaseInfo{}, errors.New("返回内容缺少 tag_name")
	}

	downloadURL := fmt.Sprintf("https://github.com/%s/releases/download/%s/%s", m.repo, api.TagName, wantAsset)
	var assetSize int64
	matchedAsset := false
	for _, a := range api.Assets {
		if strings.EqualFold(a.Name, wantAsset) && a.BrowserDownloadURL != "" {
			downloadURL = a.BrowserDownloadURL
			assetSize = a.Size
			matchedAsset = true
			break
		}
	}
	if len(api.Assets) > 0 && !matchedAsset {
		return ReleaseInfo{}, fmt.Errorf("版本 %s 尚未包含当前平台（%s/%s）的发布包 %s", api.TagName, runtime.GOOS, runtime.GOARCH, wantAsset)
	}
	htmlURL := api.HTMLURL
	if htmlURL == "" {
		htmlURL = fmt.Sprintf("https://github.com/%s/releases/tag/%s", m.repo, api.TagName)
	}
	name := api.Name
	if name == "" {
		name = "MCAP Time " + api.TagName
	}
	return ReleaseInfo{
		TagName:     api.TagName,
		Name:        name,
		Body:        strings.TrimSpace(api.Body),
		PublishedAt: api.PublishedAt,
		HTMLURL:     htmlURL,
		AssetName:   wantAsset,
		DownloadURL: downloadURL,
		AssetSize:   assetSize,
		CheckedVia:  mirror,
	}, nil
}

func (m *Manager) fetchReleaseViaLatestPage(ctx context.Context, url, mirror, wantAsset string) (ReleaseInfo, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return ReleaseInfo{}, err
	}
	req.Header.Set("User-Agent", "mcap-time-updater/"+m.currentVersion)

	resp, err := m.httpClient.Do(req)
	if err != nil {
		return ReleaseInfo{}, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return ReleaseInfo{}, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	tag := extractTagFromURL(resp.Request.URL.String())
	if tag == "" {
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 512<<10))
		if match := releaseTagHrefRe.FindSubmatch(snippet); len(match) >= 2 {
			tag = string(match[1])
		}
	}
	if tag == "" {
		return ReleaseInfo{}, errors.New("未能解析最新 Release 标签")
	}
	return ReleaseInfo{
		TagName:     tag,
		Name:        "MCAP Time " + tag,
		HTMLURL:     fmt.Sprintf("https://github.com/%s/releases/tag/%s", m.repo, tag),
		AssetName:   wantAsset,
		DownloadURL: fmt.Sprintf("https://github.com/%s/releases/download/%s/%s", m.repo, tag, wantAsset),
		CheckedVia:  mirror,
	}, nil
}

func (m *Manager) downloadWithFallback(ctx context.Context, rawURL string, mirrors []string, destPath string) error {
	var errs []string
	for _, mirror := range mirrors {
		targetURL := applyMirror(mirror, rawURL)
		m.mu.Lock()
		m.activeMirror = mirrorLabel(mirror)
		m.downloaded = 0
		m.progress = 0
		m.speedBPS = 0
		m.message = fmt.Sprintf("正在通过 %s 下载更新包…", m.activeMirror)
		m.mu.Unlock()

		if err := m.downloadSingle(ctx, targetURL, destPath); err == nil {
			return nil
		} else {
			errs = append(errs, fmt.Sprintf("[%s] %v", mirrorLabel(mirror), err))
		}
	}
	return errors.New(strings.Join(errs, "；"))
}

func (m *Manager) downloadSingle(ctx context.Context, url, destPath string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	req.Header.Set("User-Agent", "mcap-time-updater/"+m.currentVersion)

	resp, err := m.downloadClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	if resp.ContentLength > maxArchiveBytes {
		return fmt.Errorf("更新包体积异常（%d 字节）", resp.ContentLength)
	}

	out, err := os.OpenFile(destPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	defer out.Close()

	total := resp.ContentLength
	m.mu.Lock()
	if total > 0 {
		m.totalBytes = total
	}
	m.mu.Unlock()

	buf := make([]byte, 64*1024)
	var written int64
	lastTick := time.Now()
	var lastBytes int64

	for {
		n, rErr := resp.Body.Read(buf)
		if n > 0 {
			if written+int64(n) > maxArchiveBytes {
				return errors.New("更新包超过允许大小上限")
			}
			if _, wErr := out.Write(buf[:n]); wErr != nil {
				return wErr
			}
			written += int64(n)
			now := time.Now()
			if now.Sub(lastTick) >= 200*time.Millisecond {
				dt := now.Sub(lastTick).Seconds()
				speed := float64(written-lastBytes) / dt
				m.mu.Lock()
				m.downloaded = written
				if m.totalBytes > 0 {
					m.progress = float64(written) / float64(m.totalBytes)
					if m.progress > 1 {
						m.progress = 1
					}
				}
				m.speedBPS = speed
				m.mu.Unlock()
				lastTick = now
				lastBytes = written
			}
		}
		if rErr == io.EOF {
			break
		}
		if rErr != nil {
			return rErr
		}
	}

	if written < minValidBinaryBytes {
		return fmt.Errorf("下载文件过小（%d 字节），可能被代理拦截", written)
	}
	if err := out.Sync(); err != nil {
		return err
	}
	m.mu.Lock()
	m.downloaded = written
	if m.totalBytes <= 0 {
		m.totalBytes = written
	}
	m.progress = 1
	m.mu.Unlock()
	return nil
}

// extractTargetBinary 从 .zip（Windows）或 .tar.gz（Linux）中提取目标可执行文件并校验文件头魔数
func extractTargetBinary(archivePath, assetName, destBinPath string) error {
	return extractTargetBinaryFor(archivePath, assetName, destBinPath, runtime.GOOS)
}

func extractTargetBinaryFor(archivePath, assetName, destBinPath, targetGOOS string) error {
	lower := strings.ToLower(assetName)
	wantName := "mcap-time" + exeSuffixFor(targetGOOS)
	var err error
	switch {
	case strings.HasSuffix(lower, ".zip"):
		if targetGOOS == "linux" {
			return fmt.Errorf("Linux 平台不支持从 .zip 提取更新包：%s", assetName)
		}
		err = extractFromZip(archivePath, wantName, destBinPath)
	case strings.HasSuffix(lower, ".tar.gz") || strings.HasSuffix(lower, ".tgz"):
		if targetGOOS == "windows" {
			return fmt.Errorf("Windows 平台不支持从 .tar.gz 提取更新包：%s", assetName)
		}
		err = extractFromTarGz(archivePath, wantName, destBinPath)
	default:
		return fmt.Errorf("不支持的归档格式：%s", assetName)
	}
	if err != nil {
		return err
	}
	return validateBinaryFileFor(destBinPath, targetGOOS)
}

func extractFromZip(archivePath, wantName, destBinPath string) error {
	zr, err := zip.OpenReader(archivePath)
	if err != nil {
		return fmt.Errorf("打开 zip 失败: %w", err)
	}
	defer zr.Close()

	for _, f := range zr.File {
		if f.FileInfo().IsDir() {
			continue
		}
		base := filepath.Base(f.Name)
		if !strings.EqualFold(base, wantName) {
			continue
		}
		rc, err := f.Open()
		if err != nil {
			return err
		}
		defer rc.Close()
		return writeExtractedBinary(rc, destBinPath)
	}
	return fmt.Errorf("压缩包中未找到 %s", wantName)
}

func extractFromTarGz(archivePath, wantName, destBinPath string) error {
	f, err := os.Open(archivePath)
	if err != nil {
		return err
	}
	defer f.Close()

	gz, err := gzip.NewReader(f)
	if err != nil {
		return fmt.Errorf("解压 gzip 失败: %w", err)
	}
	defer gz.Close()

	tr := tar.NewReader(gz)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return fmt.Errorf("读取 tar 失败: %w", err)
		}
		if hdr.Typeflag != tar.TypeReg {
			continue
		}
		if !strings.EqualFold(filepath.Base(hdr.Name), wantName) {
			continue
		}
		return writeExtractedBinary(tr, destBinPath)
	}
	return fmt.Errorf("压缩包中未找到 %s", wantName)
}

func writeExtractedBinary(r io.Reader, destBinPath string) error {
	out, err := os.OpenFile(destBinPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o755)
	if err != nil {
		return err
	}
	defer out.Close()
	if _, err := io.Copy(out, io.LimitReader(r, maxArchiveBytes)); err != nil {
		return err
	}
	return out.Sync()
}

func validateBinaryFileFor(path, targetGOOS string) error {
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	if info.Size() < minValidBinaryBytes {
		return fmt.Errorf("解压出的可执行文件体积过小（%d 字节）", info.Size())
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	header := make([]byte, 4)
	if _, err := io.ReadFull(f, header); err != nil {
		return err
	}
	switch targetGOOS {
	case "windows":
		if !bytes.HasPrefix(header, []byte{'M', 'Z'}) {
			return errors.New("文件头校验失败：不是有效的 Windows PE 可执行文件")
		}
	case "linux":
		if !bytes.HasPrefix(header, []byte{0x7f, 'E', 'L', 'F'}) {
			return errors.New("文件头校验失败：不是有效的 Linux ELF 可执行文件")
		}
	}
	return nil
}

// replaceExecutable 原子替换当前可执行文件（Windows 先将运行中的旧 exe 重命名为 .old 再移入新文件；Linux 保留可执行权限并原地原子覆盖）
func replaceExecutable(exePath, stagedNewPath string) error {
	if runtime.GOOS == "windows" {
		oldPath := exePath + ".old"
		_ = os.Remove(oldPath)
		if err := os.Rename(exePath, oldPath); err != nil {
			return fmt.Errorf("重命名旧版本文件失败: %w", err)
		}
		if err := os.Rename(stagedNewPath, exePath); err != nil {
			// 回滚原程序，避免目录无可执行文件
			_ = os.Rename(oldPath, exePath)
			return fmt.Errorf("写入新版本文件失败: %w", err)
		}
		return nil
	}
	mode := os.FileMode(0o755)
	if info, err := os.Stat(exePath); err == nil {
		mode = info.Mode().Perm() | 0o111
	}
	if err := os.Chmod(stagedNewPath, mode); err != nil {
		return err
	}
	if err := os.Rename(stagedNewPath, exePath); err != nil {
		return fmt.Errorf("替换可执行文件失败: %w", err)
	}
	return nil
}

func detectExecutableSelfUpdateCapability() (string, bool, string) {
	if expectedAssetName(runtime.GOOS, runtime.GOARCH) == "" {
		return "", false, fmt.Sprintf("当前平台（%s/%s）暂无预编译发布包", runtime.GOOS, runtime.GOARCH)
	}
	exePath, err := os.Executable()
	if err != nil || exePath == "" {
		return "", false, "无法获取当前可执行文件路径"
	}
	if resolved, rErr := filepath.EvalSymlinks(exePath); rErr == nil && resolved != "" {
		exePath = resolved
	}
	lowerDir := strings.ToLower(filepath.Dir(exePath))
	tempDir := strings.ToLower(filepath.Clean(os.TempDir()))
	if strings.HasPrefix(lowerDir, tempDir) || strings.Contains(lowerDir, "go-build") {
		return exePath, false, "当前为 go run 开发模式运行，请使用编译后的可执行文件执行自我更新"
	}
	return exePath, true, ""
}

func expectedAssetName(goos, goarch string) string {
	switch {
	case goos == "windows" && goarch == "amd64":
		return "mcap-time-windows-amd64.zip"
	case goos == "linux" && goarch == "amd64":
		return "mcap-time-linux-amd64.tar.gz"
	default:
		return ""
	}
}

func exeSuffix() string {
	return exeSuffixFor(runtime.GOOS)
}

func exeSuffixFor(goos string) string {
	if goos == "windows" {
		return ".exe"
	}
	return ""
}

// CompareVersion 比较两个版本号（支持 v0.0.160 / 1.2.3 / dev），返回 >0 表示 a 新于 b
func CompareVersion(a, b string) int {
	na := strings.TrimSpace(a)
	nb := strings.TrimSpace(b)
	if na == nb {
		return 0
	}
	pa, okA := parseVersionTuple(na)
	pb, okB := parseVersionTuple(nb)
	if okA && !okB {
		// 本地 dev 构建视为低于正式 Release
		return 1
	}
	if !okA && okB {
		return -1
	}
	if !okA && !okB {
		return strings.Compare(na, nb)
	}
	maxLen := len(pa)
	if len(pb) > maxLen {
		maxLen = len(pb)
	}
	for i := 0; i < maxLen; i++ {
		va, vb := 0, 0
		if i < len(pa) {
			va = pa[i]
		}
		if i < len(pb) {
			vb = pb[i]
		}
		if va != vb {
			if va > vb {
				return 1
			}
			return -1
		}
	}
	return 0
}

func parseVersionTuple(v string) ([]int, bool) {
	s := strings.TrimPrefix(strings.TrimPrefix(strings.TrimSpace(v), "v"), "V")
	if idx := strings.IndexAny(s, "-+"); idx >= 0 {
		s = s[:idx]
	}
	if s == "" {
		return nil, false
	}
	parts := strings.Split(s, ".")
	nums := make([]int, 0, len(parts))
	for _, p := range parts {
		n, err := strconv.Atoi(p)
		if err != nil || n < 0 {
			return nil, false
		}
		nums = append(nums, n)
	}
	return nums, len(nums) > 0
}

func normalizeProxyPrefix(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if !strings.HasPrefix(s, "http://") && !strings.HasPrefix(s, "https://") {
		s = "https://" + s
	}
	if !strings.HasSuffix(s, "/") {
		s += "/"
	}
	return s
}

func buildMirrorOrder(customProxy string) []string {
	seen := make(map[string]struct{}, len(DefaultMirrors)+1)
	out := make([]string, 0, len(DefaultMirrors)+1)
	add := func(p string) {
		if _, ok := seen[p]; ok {
			return
		}
		seen[p] = struct{}{}
		out = append(out, p)
	}
	if custom := normalizeProxyPrefix(customProxy); custom != "" {
		add(custom)
	}
	for _, m := range DefaultMirrors {
		add(normalizeProxyPrefix(m))
	}
	return out
}

func prioritizeMirror(mirrors []string, preferred string) []string {
	pref := normalizeProxyPrefix(preferred)
	out := make([]string, 0, len(mirrors)+1)
	out = append(out, pref)
	for _, m := range mirrors {
		if m != pref {
			out = append(out, m)
		}
	}
	return out
}

func applyMirror(mirrorPrefix, rawURL string) string {
	p := normalizeProxyPrefix(mirrorPrefix)
	if p == "" {
		return rawURL
	}
	return p + rawURL
}

func mirrorLabel(mirrorPrefix string) string {
	p := strings.TrimSuffix(normalizeProxyPrefix(mirrorPrefix), "/")
	if p == "" {
		return "GitHub 直连"
	}
	return p
}

func extractTagFromURL(rawURL string) string {
	if match := releaseTagHrefRe.FindStringSubmatch(rawURL); len(match) >= 2 {
		return match[1]
	}
	return ""
}
