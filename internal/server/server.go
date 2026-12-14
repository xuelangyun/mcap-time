package server

import (
	"encoding/json"
	"fmt"
	"errors"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/url"
	"runtime"
	"sort"
	"strings"

	"mcap-time/internal/fsbrowse"
	"mcap-time/internal/scanner"
)

const maxScanReqBytes = 1 << 20 // 限制扫描请求 JSON 体为 1 MiB

// Config 定义 HTTP 服务的启动配置
type Config struct {
	DefaultRoot     string   // 界面自动填充的默认目录路径
	DefaultWorkers  int      // 扫描并发度（<=1 为单线程顺序扫描）
	WebFS           fs.FS    // 嵌入的静态资源文件系统
	DesktopWindow   bool     // 是否由本地独立窗口承载页面
	RequestShutdown func()   // 收到本机安全退出请求时触发
}

// configResponse 描述 /api/config 接口返回结构体
type configResponse struct {
	DefaultRoot    string `json:"defaultRoot"`    // 默认路径
	OS             string `json:"os"`             // 运行操作系统（windows / linux 等）
	DefaultWorkers int    `json:"defaultWorkers"` // 默认扫描协程数
	CanShutdown    bool   `json:"canShutdown"`    // 当前连接是否允许安全关闭本机服务
	DesktopWindow  bool   `json:"desktopWindow"`  // 是否启用关闭窗口即退出
}

// scanRequest 描述 /api/scan 请求结构体
type scanRequest struct {
	Path string `json:"path"` // 待扫描的目录路径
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
		workers = 1
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/config", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, configResponse{
			DefaultRoot:    cfg.DefaultRoot,
			OS:             runtime.GOOS,
			DefaultWorkers: workers,
			CanShutdown:    cfg.RequestShutdown != nil && isLoopbackClient(r),
			DesktopWindow:  cfg.DesktopWindow,
		})
	})

	// 独立桌面窗口关闭时通过 sendBeacon 通知主进程，确保关闭窗口后同步停止本机服务。
	mux.HandleFunc("POST /api/window/closed", func(w http.ResponseWriter, r *http.Request) {
		if !cfg.DesktopWindow || cfg.RequestShutdown == nil {
			writeJSON(w, http.StatusNotFound, errorResponse{Error: "当前服务未启用独立窗口退出"})
			return
		}
		if !isSameOriginLoopbackRequest(r) {
			writeJSON(w, http.StatusForbidden, errorResponse{Error: "窗口退出通知仅允许从本机页面发起"})
			return
		}
		writeJSON(w, http.StatusOK, okResponse{OK: true, Message: "已收到窗口关闭通知"})
		cfg.RequestShutdown()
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

		writeJSON(w, http.StatusOK, okResponse{OK: true, Message: "已收到安全退出请求"})
		cfg.RequestShutdown()
	})

	mux.HandleFunc("GET /api/fs/list", func(w http.ResponseWriter, r *http.Request) {
		targetPath := r.URL.Query().Get("path")
		res, err := fsbrowse.ListDirectories(targetPath)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, res)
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

		combined := scanner.ScanResult{
			RootPath: strings.Join(paths, "; "),
			Level:    "multi",
			Workers:  workers,
		}
		topicSet := make(map[string]struct{})
		for _, path := range paths {
			res, err := scanner.Scan(scanner.ScanOptions{Path: path, Workers: workers})
			if err != nil {
				writeJSON(w, http.StatusBadRequest, errorResponse{Error: fmt.Sprintf("扫描路径 %s 失败: %v", path, err)})
				return
			}
			combined.ElapsedMS += res.ElapsedMS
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
		if len(paths) == 1 {
			if len(combined.Groups) > 0 {
				combined.Level = combined.Groups[0].Level
			}
			combined.RootPath = paths[0]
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

	registerVideoPlayback(mux)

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
