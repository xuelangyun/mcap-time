package netdisk

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// DaemonClient 封装对本机 file-sync 守护进程的全部 HTTP 控制调用
// 显式关闭系统代理（Proxy: nil），确保 127.0.0.1 流量永远不会被系统代理劫持
type DaemonClient struct {
	mu        sync.RWMutex
	host      string
	port      int
	authToken string
	http      *http.Client
}

// NewDaemonClient 创建指向本机 file-sync 守护进程的 HTTP 客户端
func NewDaemonClient(host string, port int, authToken string) *DaemonClient {
	if strings.TrimSpace(host) == "" {
		host = "127.0.0.1"
	}
	transport := &http.Transport{
		Proxy:               nil,
		MaxIdleConns:        32,
		IdleConnTimeout:     60 * time.Second,
		TLSHandshakeTimeout: 5 * time.Second,
	}
	return &DaemonClient{
		host:      host,
		port:      port,
		authToken: authToken,
		http: &http.Client{
			Transport: transport,
			Timeout:   35 * time.Second,
		},
	}
}

// SetTarget 动态切换守护进程主机、端口与访问令牌
func (c *DaemonClient) SetTarget(host string, port int, authToken string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if strings.TrimSpace(host) != "" {
		c.host = strings.TrimSpace(host)
	}
	if port > 0 {
		c.port = port
	}
	c.authToken = authToken
}

// Target 返回当前守护进程目标参数（host, port, authToken）
func (c *DaemonClient) Target() (string, int, string) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.host, c.port, c.authToken
}

// BaseURL 返回 http://host:port 形式的守护进程地址
func (c *DaemonClient) BaseURL() string {
	host, port, _ := c.Target()
	return fmt.Sprintf("http://%s:%d", host, port)
}

func (c *DaemonClient) doJSON(ctx context.Context, method, path string, reqBody any) (*BaseResponse, error) {
	host, port, token := c.Target()
	fullURL := fmt.Sprintf("http://%s:%d%s", host, port, path)

	var bodyReader io.Reader
	if reqBody != nil {
		b, err := json.Marshal(reqBody)
		if err != nil {
			return nil, err
		}
		bodyReader = bytes.NewReader(b)
	}

	req, err := http.NewRequestWithContext(ctx, method, fullURL, bodyReader)
	if err != nil {
		return nil, err
	}
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json; charset=utf-8")
	}
	if token != "" {
		req.Header.Set("X-File-Sync-Token", token)
	}

	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, 16*1024*1024))
	if err != nil {
		return nil, err
	}

	var env BaseResponse
	if err := json.Unmarshal(raw, &env); err != nil {
		return nil, fmt.Errorf("HTTP %d 解析守护进程响应失败: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	return &env, nil
}

// Ping 检查守护进程是否在线及是否已完成网盘会话初始化
func (c *DaemonClient) Ping(ctx context.Context) (reachable bool, initialized bool, statusText string, err error) {
	resp, err := c.doJSON(ctx, http.MethodGet, "/api/ping", nil)
	if err != nil {
		return false, false, "offline", err
	}
	var dataStr string
	_ = json.Unmarshal(resp.Data, &dataStr)
	if resp.Code == 0 && strings.EqualFold(strings.TrimSpace(dataStr), "running") {
		return true, true, "running", nil
	}
	if resp.Code == 0 {
		msg := dataStr
		if msg == "" {
			msg = resp.Message
		}
		lower := strings.ToLower(msg)
		if strings.Contains(lower, "not init") || strings.Contains(msg, "未初始化") {
			return true, false, msg, nil
		}
		return true, true, msg, nil
	}
	return true, false, resp.Message, nil
}

// Init 登录并初始化网盘守护进程会话
func (c *DaemonClient) Init(ctx context.Context, input InitInput) (*BaseResponse, error) {
	if input.Lang == "" {
		input.Lang = "zh-CN"
	}
	if input.AppVersion == "" {
		input.AppVersion = "8.3.0"
	}
	if input.ProjectName == "" {
		input.ProjectName = "netdisk-file-sync"
	}
	input.API.ListV2 = true
	input.API.Websocket = true
	input.API.BatchUpload = true
	input.API.SyncPoll = false
	input.Feature.SetLastModifyTime = true
	input.Feature.ClearLocalEditCache = true
	input.Feature.AutoLockFileForLocalEdit = false
	input.Feature.FileSyncNotice = false
	return c.doJSON(ctx, http.MethodPost, "/api/init", input)
}

// Logout 注销当前守护进程网盘会话
func (c *DaemonClient) Logout(ctx context.Context) (*BaseResponse, error) {
	return c.doJSON(ctx, http.MethodPost, "/api/logout", struct{}{})
}

// Stop 请求守护进程优雅退出
func (c *DaemonClient) Stop(ctx context.Context) (*BaseResponse, error) {
	return c.doJSON(ctx, http.MethodPost, "/api/stop", struct{}{})
}

// SetSpeedLimit 设置全局上传/下载限速（Byte/s，0 不限速）
func (c *DaemonClient) SetSpeedLimit(ctx context.Context, limit SpeedLimit) (*BaseResponse, error) {
	return c.doJSON(ctx, http.MethodPost, "/api/speedLimit", limit)
}

// SetTransferConcurrentLimit 设置并发上传/下载任务数上限
func (c *DaemonClient) SetTransferConcurrentLimit(ctx context.Context, limit TransferConcurrentLimit) (*BaseResponse, error) {
	return c.doJSON(ctx, http.MethodPost, "/api/file/setTransferTaskLimit", limit)
}

// SetNetworkProxy 更新守护进程出站代理（用于热切换本地路由代理）
func (c *DaemonClient) SetNetworkProxy(ctx context.Context, proxy NetworkProxy) (*BaseResponse, error) {
	return c.doJSON(ctx, http.MethodPost, "/api/networkProxy", proxy)
}

// ListFolders 查询指定同步模式下的目录任务与实时进度
func (c *DaemonClient) ListFolders(ctx context.Context, syncModes []int) ([]FolderInfo, error) {
	q := url.Values{}
	if len(syncModes) == 0 {
		syncModes = []int{0, 1, 2}
	}
	for _, m := range syncModes {
		q.Add("SyncMode", strconv.Itoa(m))
	}
	resp, err := c.doJSON(ctx, http.MethodGet, "/api/folder/list?"+q.Encode(), nil)
	if err != nil {
		return nil, err
	}
	if resp.Code != 0 {
		return nil, fmt.Errorf("code %d: %s", resp.Code, resp.Message)
	}
	var folders []FolderInfo
	if len(resp.Data) > 0 && string(resp.Data) != "null" {
		if err := json.Unmarshal(resp.Data, &folders); err != nil {
			return nil, err
		}
	}
	if folders == nil {
		folders = []FolderInfo{}
	}
	return folders, nil
}

type localRootPathPayload struct {
	LocalRootPath string `json:"LocalRootPath"`
}

// CheckOverlap 检测本地目录是否与已有同步目录存在父子重叠
func (c *DaemonClient) CheckOverlap(ctx context.Context, localPath string) (*BaseResponse, error) {
	return c.doJSON(ctx, http.MethodPost, "/api/folder/checkOverlap", localRootPathPayload{
		LocalRootPath: localPath,
	})
}

// CreateFolder 创建同步/单向备份目录配置
func (c *DaemonClient) CreateFolder(ctx context.Context, input CreateFolderInput) (*BaseResponse, error) {
	if input.ExcludePaths == nil {
		input.ExcludePaths = []string{}
	}
	if input.FilterByNames == nil {
		input.FilterByNames = []string{}
	}
	if input.RemoteRootPathID == 0 {
		input.RemoteRootPathID = -1
	}
	if input.Scheduler == "" {
		if input.SyncMode == 0 {
			input.Scheduler = "@scheduler 20s"
		} else {
			input.Scheduler = "@scheduler 00:00-23:59 10m"
		}
	}
	return c.doJSON(ctx, http.MethodPost, "/api/folder/create", input)
}

// CreateAndStartFolder 创建并启动同步目录，包含官方脚本同款 canonical-path 二次唤醒保护（防停留在 created）
func (c *DaemonClient) CreateAndStartFolder(ctx context.Context, input CreateFolderInput) (*BaseResponse, error) {
	createResp, err := c.CreateFolder(ctx, input)
	if err != nil {
		return nil, err
	}
	if createResp.Code != 0 {
		return createResp, nil
	}

	targetLocal := input.LocalRootPath
	var createdInfo FolderInfo
	if err := json.Unmarshal(createResp.Data, &createdInfo); err == nil && createdInfo.LocalRootPath != "" {
		targetLocal = createdInfo.LocalRootPath
	}

	startResp, err := c.StartFolder(ctx, targetLocal)
	if err != nil {
		return createResp, err
	}
	if startResp.Code != 0 {
		return startResp, nil
	}

	var startedInfo FolderInfo
	if err := json.Unmarshal(startResp.Data, &startedInfo); err == nil && startedInfo.FolderStatus == "created" {
		for i := 0; i < 4; i++ {
			select {
			case <-ctx.Done():
				return startResp, nil
			case <-time.After(1 * time.Second):
			}
			folders, listErr := c.ListFolders(ctx, []int{input.SyncMode})
			if listErr != nil {
				continue
			}
			var match *FolderInfo
			for idx := range folders {
				if folders[idx].LocalRootPath == targetLocal || folders[idx].LocalRootPath == input.LocalRootPath {
					match = &folders[idx]
					break
				}
			}
			if match == nil {
				continue
			}
			if match.FolderStatus == "scanning" || match.FolderStatus == "transferring" || match.FolderStatus == "listening" {
				break
			}
			if match.FolderStatus == "created" && match.LastSyncTime != 0 {
				if retryResp, retryErr := c.StartFolder(ctx, match.LocalRootPath); retryErr == nil {
					startResp = retryResp
				}
				break
			}
		}
	}
	return startResp, nil
}

// StartFolder 启动或恢复指定本地目录的同步任务
func (c *DaemonClient) StartFolder(ctx context.Context, localPath string) (*BaseResponse, error) {
	return c.doJSON(ctx, http.MethodPost, "/api/folder/start", localRootPathPayload{
		LocalRootPath: localPath,
	})
}

// StopFolder 暂停指定本地目录的同步任务（保留配置与断点）
func (c *DaemonClient) StopFolder(ctx context.Context, localPath string) (*BaseResponse, error) {
	return c.doJSON(ctx, http.MethodPost, "/api/folder/stop", localRootPathPayload{
		LocalRootPath: localPath,
	})
}

// DeleteFolder 移除同步目录规则（不删除本地和云端文件）
func (c *DaemonClient) DeleteFolder(ctx context.Context, localPath string) (*BaseResponse, error) {
	return c.doJSON(ctx, http.MethodPost, "/api/folder/delete", localRootPathPayload{
		LocalRootPath: localPath,
	})
}

type folderExcludePayload struct {
	LocalRootPath string   `json:"LocalRootPath"`
	ExcludePaths  []string `json:"ExcludePaths"`
}

// AddExcludePaths 向已有同步目录追加排除子路径（跳过未上传/待质检子目录）
func (c *DaemonClient) AddExcludePaths(ctx context.Context, localPath string, paths []string) (*BaseResponse, error) {
	if len(paths) == 0 {
		return &BaseResponse{Code: 0, Message: "OK"}, nil
	}
	return c.doJSON(ctx, http.MethodPost, "/api/folder/add/excludePath", folderExcludePayload{
		LocalRootPath: localPath,
		ExcludePaths:  paths,
	})
}

// DelExcludePaths 从已有同步目录移除排除子路径（放行新完成 OSS 上传的条目）
func (c *DaemonClient) DelExcludePaths(ctx context.Context, localPath string, paths []string) (*BaseResponse, error) {
	if len(paths) == 0 {
		return &BaseResponse{Code: 0, Message: "OK"}, nil
	}
	return c.doJSON(ctx, http.MethodPost, "/api/folder/del/excludePath", folderExcludePayload{
		LocalRootPath: localPath,
		ExcludePaths:  paths,
	})
}

type folderSettingPayload struct {
	FolderID uint64      `json:"FolderId"`
	Setting  SyncSetting `json:"Setting"`
}

// UpdateFolderSetting 更新已有同步目录的调度周期与 FilterByNames 过滤规则
func (c *DaemonClient) UpdateFolderSetting(ctx context.Context, folderID uint64, setting SyncSetting) (*BaseResponse, error) {
	if folderID == 0 {
		return &BaseResponse{Code: 0, Message: "OK"}, nil
	}
	if setting.FilterByNames == nil {
		setting.FilterByNames = []string{}
	}
	return c.doJSON(ctx, http.MethodPost, "/api/folder/setting", folderSettingPayload{
		FolderID: folderID,
		Setting:  setting,
	})
}

// ListExceptions 查询指定目录的同步异常明细
func (c *DaemonClient) ListExceptions(ctx context.Context, folderID uint64, offset, limit int) (*BaseResponse, error) {
	if limit <= 0 {
		limit = 50
	}
	path := fmt.Sprintf("/api/exception/list?FolderId=%d&Offset=%d&Limit=%d", folderID, offset, limit)
	return c.doJSON(ctx, http.MethodGet, path, nil)
}

// ListFolderSyncLogs 查询指定目录的同步日志
func (c *DaemonClient) ListFolderSyncLogs(ctx context.Context, folderID uint64, offset, limit int) (*BaseResponse, error) {
	if limit <= 0 {
		limit = 50
	}
	path := fmt.Sprintf("/api/folder-sync-log/list?FolderId=%d&Offset=%d&Limit=%d", folderID, offset, limit)
	return c.doJSON(ctx, http.MethodGet, path, nil)
}

// UploadFiles 提交单次批量文件/文件夹上传任务
func (c *DaemonClient) UploadFiles(ctx context.Context, req FileTransferRequest) (*BaseResponse, error) {
	return c.doJSON(ctx, http.MethodPost, "/api/file/upload", req)
}

type fileListPayload struct {
	Direction string `json:"Direction"`
	Queue     string `json:"Queue"`
	Offset    int    `json:"Offset"`
	Size      int    `json:"Size"`
}

// ListFiles 查询单次上传/下载传输队列进度
func (c *DaemonClient) ListFiles(ctx context.Context, direction, queue string, offset, size int) (*FileListData, error) {
	if size <= 0 {
		size = 100
	}
	resp, err := c.doJSON(ctx, http.MethodPost, "/api/file/list", fileListPayload{
		Direction: direction,
		Queue:     queue,
		Offset:    offset,
		Size:      size,
	})
	if err != nil {
		return nil, err
	}
	if resp.Code != 0 {
		return nil, fmt.Errorf("code %d: %s", resp.Code, resp.Message)
	}
	var out FileListData
	if len(resp.Data) > 0 && string(resp.Data) != "null" {
		if err := json.Unmarshal(resp.Data, &out); err != nil {
			return nil, err
		}
	}
	if out.TaskList == nil {
		out.TaskList = []TransferTask{}
	}
	return &out, nil
}

// FileActionDirectionPayload 对应按方向操作传输队列的请求体
type FileActionDirectionPayload struct {
	Direction string `json:"Direction"`
}

// FileAction 转发单次传输队列控制指令（/api/file/<endpoint>）
func (c *DaemonClient) FileAction(ctx context.Context, endpoint string, rawPayload json.RawMessage) (*BaseResponse, error) {
	var body any
	if len(bytes.TrimSpace(rawPayload)) > 0 {
		body = rawPayload
	} else {
		body = struct{}{}
	}
	return c.doJSON(ctx, http.MethodPost, "/api/file/"+endpoint, body)
}

// FileDirectionAction 按方向执行全部开始/全部暂停/全部取消等队列操作
func (c *DaemonClient) FileDirectionAction(ctx context.Context, endpoint, direction string) (*BaseResponse, error) {
	return c.doJSON(ctx, http.MethodPost, "/api/file/"+endpoint, FileActionDirectionPayload{
		Direction: direction,
	})
}

type editLocalLogoutPayload struct {
	Discard bool `json:"Discard"`
}

// EditLocalLogout 检查或放弃本地编辑锁，用于安全退出前确认
func (c *DaemonClient) EditLocalLogout(ctx context.Context, discard bool) (*EditLocalLogoutResult, error) {
	resp, err := c.doJSON(ctx, http.MethodPost, "/api/edit-local/logout", editLocalLogoutPayload{
		Discard: discard,
	})
	if err != nil {
		return nil, err
	}
	if resp.Code != 0 {
		return nil, fmt.Errorf("code %d: %s", resp.Code, resp.Message)
	}
	out := &EditLocalLogoutResult{Ready: true, Outstanding: []string{}}
	if len(resp.Data) > 0 && string(resp.Data) != "null" {
		_ = json.Unmarshal(resp.Data, out)
	}
	if out.Outstanding == nil {
		out.Outstanding = []string{}
	}
	return out, nil
}

// ListRunningSessions 查询运行中的批次传输会话数量（direction: 0=上传, 1=下载）
func (c *DaemonClient) ListRunningSessions(ctx context.Context, direction uint8) (int, error) {
	path := fmt.Sprintf("/api/file-session/listRunningSessions?Direction=%d", direction)
	resp, err := c.doJSON(ctx, http.MethodGet, path, nil)
	if err != nil {
		return 0, err
	}
	if resp.Code != 0 {
		return 0, fmt.Errorf("code %d: %s", resp.Code, resp.Message)
	}
	trimmed := bytes.TrimSpace(resp.Data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return 0, nil
	}
	if trimmed[0] == '[' {
		var items []json.RawMessage
		if json.Unmarshal(trimmed, &items) == nil {
			return len(items), nil
		}
	}
	var obj map[string]json.RawMessage
	if json.Unmarshal(trimmed, &obj) == nil {
		for _, k := range []string{"Sessions", "Items", "List", "Data"} {
			if raw, ok := obj[k]; ok {
				var items []json.RawMessage
				if json.Unmarshal(raw, &items) == nil {
					return len(items), nil
				}
			}
		}
	}
	return 0, nil
}

type sessionDirectionPayload struct {
	Direction uint8 `json:"Direction"`
}

// StopAllSessionTasks 暂停指定方向的全部批次传输会话
func (c *DaemonClient) StopAllSessionTasks(ctx context.Context, direction uint8) (*BaseResponse, error) {
	return c.doJSON(ctx, http.MethodPost, "/api/file-session/stopAllTask", sessionDirectionPayload{
		Direction: direction,
	})
}

// StartAllSessionTasks 恢复指定方向的全部批次传输会话
func (c *DaemonClient) StartAllSessionTasks(ctx context.Context, direction uint8) (*BaseResponse, error) {
	return c.doJSON(ctx, http.MethodPost, "/api/file-session/startAllTask", sessionDirectionPayload{
		Direction: direction,
	})
}
