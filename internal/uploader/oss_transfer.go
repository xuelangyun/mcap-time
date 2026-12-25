package uploader

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aliyun/alibabacloud-oss-go-sdk-v2/oss"
	"github.com/aliyun/alibabacloud-oss-go-sdk-v2/oss/credentials"
)

const (
	adaptiveMinPartSize     int64 = 4 * 1024 * 1024
	adaptiveHardMaxPartSize int64 = 5 * 1024 * 1024 * 1024
	smallPartSize           int64 = DefaultPartSize
)

var (
	// ErrCredentialsExpired 表示 OSS 临时 STS 凭据已过期或失效，需要重新授权刷新
	ErrCredentialsExpired = errors.New("OSS 临时上传凭据已过期")
	// ErrTransferStalled 表示单文件在超时窗口内没有任何字节进展
	ErrTransferStalled = errors.New("上传长时间无字节进展")

	probeMinSec = 1.0
	probeMaxSec = 30.0

	reAliyunEndpointRegion = regexp.MustCompile(`(?i)(?:^|\.)oss-([a-z0-9-]+?)(?:-internal|-accelerate|-overseas)?\.aliyuncs\.com$`)
)

// UploadPartPlan 描述单文件采用的自适应分片大小、分片总数与并发度
type UploadPartPlan struct {
	PartSize  int64 `json:"partSize"`  // 分片大小（字节）
	PartCount int   `json:"partCount"` // 分片总数
	Parallel  int   `json:"parallel"`  // 单文件分片并发数
}

// CalcAdaptivePartSize 采用 8 MiB 标准分片以加快尾片收敛与重传恢复；仅当超大文件逼近 OSS 10000 分片硬上限时按 8 MiB 步长抬升
func CalcAdaptivePartSize(fileSize int64) int64 {
	if fileSize <= MultipartThreshold {
		return smallPartSize
	}
	ceilDiv := func(a, b int64) int64 {
		return (a + b - 1) / b
	}
	partSize := smallPartSize
	for ceilDiv(fileSize, partSize) >= int64(oss.MaxUploadParts) && partSize < adaptiveHardMaxPartSize {
		partSize += smallPartSize
	}
	if partSize > adaptiveHardMaxPartSize {
		partSize = adaptiveHardMaxPartSize
	}
	if partSize > fileSize {
		partSize = fileSize
	}
	return partSize
}

// CalcPerFileParallelLimit 按当前数据包并发数与总分片流预算计算单文件分片并发上限（单包最高 12 路，多包总流数控制在约 24~32 路）
func CalcPerFileParallelLimit(pkgConcurrency int) int {
	if pkgConcurrency < 1 {
		pkgConcurrency = 1
	}
	perFile := TargetTotalPartStreams / pkgConcurrency
	if perFile < 4 {
		perFile = 4
	}
	if perFile > MaxPartParallel {
		perFile = MaxPartParallel
	}
	return perFile
}

// CalcAdaptiveParallel 依据分片数量与并发上限计算单文件分片并发度
func CalcAdaptiveParallel(fileSize, partSize int64, parallelLimit int) int {
	if fileSize <= MultipartThreshold || partSize <= 0 {
		return 1
	}
	partCount := int((fileSize + partSize - 1) / partSize)
	if partCount <= 1 {
		return 1
	}
	var parallel int
	switch {
	case partCount < 2:
		parallel = 1
	case partCount < 4:
		parallel = 2
	case partCount <= 8:
		parallel = 4
	case partCount <= 20:
		parallel = 6
	case partCount <= 64:
		parallel = 8
	default:
		parallel = MaxPartParallel
	}
	if parallelLimit > 0 && parallel > parallelLimit {
		parallel = parallelLimit
	}
	if parallel > partCount {
		parallel = partCount
	}
	if parallel < 1 {
		parallel = 1
	}
	return parallel
}

// BuildUploadPartPlan 生成单文件本次上传的分片计划（小于阈值时走直传）
func BuildUploadPartPlan(fileSize int64, parallelLimit int) UploadPartPlan {
	if parallelLimit <= 0 {
		parallelLimit = MaxPartParallel
	}
	if fileSize <= 0 {
		return UploadPartPlan{PartSize: 0, PartCount: 1, Parallel: 1}
	}
	if fileSize <= MultipartThreshold {
		return UploadPartPlan{PartSize: fileSize, PartCount: 1, Parallel: 1}
	}
	partSize := CalcAdaptivePartSize(fileSize)
	partCount := max(int((fileSize+partSize-1)/partSize), 1)
	return UploadPartPlan{
		PartSize:  partSize,
		PartCount: partCount,
		Parallel:  CalcAdaptiveParallel(fileSize, partSize, parallelLimit),
	}
}

var (
	sharedOSSHttpOnce  sync.Once
	sharedOSSTransport *http.Transport
)

// deadlineConn 为底层 TCP 连接附加独立的读/写空闲超时，避免半开连接或单分片卡死久挂
type deadlineConn struct {
	net.Conn
	readTimeout       time.Duration
	writeTimeout      time.Duration
	lastReadDeadline  atomic.Int64
	lastWriteDeadline atomic.Int64
}

// deadlineRefreshStep 计算连接超时续期节流步长（生产 90s/30s 场景固定 500ms 减少系统调用，短超时测试自动按 1/4 缩放）
func deadlineRefreshStep(timeout time.Duration) int64 {
	step := 500 * time.Millisecond
	if quarter := timeout / 4; quarter > 0 && quarter < step {
		step = quarter
	}
	return int64(step)
}

func (c *deadlineConn) refreshReadDeadline() {
	if c.readTimeout <= 0 {
		return
	}
	nowNs := time.Now().UnixNano()
	prev := c.lastReadDeadline.Load()
	if nowNs-prev >= deadlineRefreshStep(c.readTimeout) && c.lastReadDeadline.CompareAndSwap(prev, nowNs) {
		_ = c.Conn.SetReadDeadline(time.Unix(0, nowNs).Add(c.readTimeout))
	}
}

func (c *deadlineConn) refreshWriteDeadline() {
	if c.writeTimeout <= 0 {
		return
	}
	nowNs := time.Now().UnixNano()
	prev := c.lastWriteDeadline.Load()
	if nowNs-prev >= deadlineRefreshStep(c.writeTimeout) && c.lastWriteDeadline.CompareAndSwap(prev, nowNs) {
		_ = c.Conn.SetWriteDeadline(time.Unix(0, nowNs).Add(c.writeTimeout))
	}
}

func (c *deadlineConn) Read(b []byte) (int, error) {
	c.refreshReadDeadline()
	n, err := c.Conn.Read(b)
	if err == nil && n > 0 {
		c.refreshReadDeadline()
	}
	return n, err
}

func (c *deadlineConn) Write(b []byte) (int, error) {
	// HTTP/1.1 Keep-Alive 复用连接在持续上传大分片期间，readLoop 处于阻塞等待响应态；
	// 活跃写入时同步续期读超时，避免复用连接误触发读超时打断正在上传的分片。
	c.refreshWriteDeadline()
	c.refreshReadDeadline()
	n, err := c.Conn.Write(b)
	if err == nil && n > 0 {
		c.refreshWriteDeadline()
		c.refreshReadDeadline()
	}
	return n, err
}

// streamProgressTracker 在 Multipart 分片 HTTP 写入层实时追踪真实字节进展，并在单片失败重试时精确回滚逻辑进度
type streamProgressTracker struct {
	mu         sync.Mutex
	credit     int64
	onChunk    func(delta int64)
	onRollback func(delta int64)
	onPartErr  func(partNum string, statusCode int, err error)
}

func (t *streamProgressTracker) addCredit(n int64) {
	if t == nil || n <= 0 {
		return
	}
	t.mu.Lock()
	t.credit += n
	t.mu.Unlock()
}

func (t *streamProgressTracker) reconcileConfirmed(inc int64) int64 {
	if t == nil || inc <= 0 {
		return inc
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.credit <= 0 {
		return inc
	}
	taken := min(inc, t.credit)
	t.credit -= taken
	return inc - taken
}

type streamProgressCtxKey struct{}

func withStreamProgress(ctx context.Context, tracker *streamProgressTracker) context.Context {
	if tracker == nil {
		return ctx
	}
	return context.WithValue(ctx, streamProgressCtxKey{}, tracker)
}

func streamProgressFromContext(ctx context.Context) *streamProgressTracker {
	if ctx == nil {
		return nil
	}
	v, _ := ctx.Value(streamProgressCtxKey{}).(*streamProgressTracker)
	return v
}

type partStreamState struct {
	mu       sync.Mutex
	sent     int64
	finished bool
	tracker  *streamProgressTracker
}

func (s *partStreamState) recordChunk(n int64) {
	if n <= 0 {
		return
	}
	s.mu.Lock()
	if s.finished {
		s.mu.Unlock()
		return
	}
	s.sent += n
	if s.tracker != nil && s.tracker.onChunk != nil {
		s.tracker.onChunk(n)
	}
	s.mu.Unlock()
}

func (s *partStreamState) resetBeforeRetry() {
	s.mu.Lock()
	prev := s.sent
	s.sent = 0
	s.mu.Unlock()
	if prev > 0 && s.tracker != nil && s.tracker.onRollback != nil {
		s.tracker.onRollback(prev)
	}
}

func (s *partStreamState) finish() int64 {
	s.mu.Lock()
	s.finished = true
	prev := s.sent
	s.sent = 0
	s.mu.Unlock()
	return prev
}

type countingReadCloser struct {
	rc    io.ReadCloser
	state *partStreamState
}

func (c *countingReadCloser) Read(p []byte) (int, error) {
	n, err := c.rc.Read(p)
	if n > 0 && c.state != nil {
		c.state.recordChunk(int64(n))
	}
	return n, err
}

func (c *countingReadCloser) Close() error {
	return c.rc.Close()
}

// progressRoundTripper 包装底层 HTTP 传输层，在不改变 SDK 断点续传与重传逻辑的前提下拦截 UploadPart 实时读取字节
type progressRoundTripper struct {
	base http.RoundTripper
}

func (rt *progressRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	base := rt.base
	if base == nil {
		base = http.DefaultTransport
	}
	tracker := streamProgressFromContext(req.Context())
	if tracker == nil || req.Method != http.MethodPut || req.Body == nil || req.URL == nil || req.URL.Query().Get("uploadId") == "" {
		return base.RoundTrip(req)
	}

	state := &partStreamState{tracker: tracker}
	cloned := *req
	cloned.Body = &countingReadCloser{
		rc:    req.Body,
		state: state,
	}
	if req.GetBody != nil {
		origGetBody := req.GetBody
		cloned.GetBody = func() (io.ReadCloser, error) {
			state.resetBeforeRetry()
			body, err := origGetBody()
			if err != nil || body == nil {
				return body, err
			}
			return &countingReadCloser{
				rc:    body,
				state: state,
			}, nil
		}
	}

	resp, err := base.RoundTrip(&cloned)
	prev := state.finish()
	if err != nil || resp == nil || resp.StatusCode >= 300 {
		if prev > 0 && tracker.onRollback != nil {
			tracker.onRollback(prev)
		}
		if tracker.onPartErr != nil {
			code := 0
			if resp != nil {
				code = resp.StatusCode
			}
			tracker.onPartErr(req.URL.Query().Get("partNumber"), code, err)
		}
		return resp, err
	}
	if prev > 0 {
		tracker.addCredit(prev)
	}
	return resp, nil
}

// sharedUploadTransport 返回全局共用的 HTTP/1.1 Keep-Alive 连接池，附加 socket 级空闲超时避免单分片久挂
func sharedUploadTransport() *http.Transport {
	sharedOSSHttpOnce.Do(func() {
		dialer := &net.Dialer{
			Timeout:   8 * time.Second,
			KeepAlive: 20 * time.Second,
		}
		sharedOSSTransport = &http.Transport{
			Proxy: http.ProxyFromEnvironment,
			DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
				rawConn, err := dialer.DialContext(ctx, network, addr)
				if err != nil {
					return nil, err
				}
				return &deadlineConn{
					Conn:         rawConn,
					readTimeout:  SocketReadTimeout,
					writeTimeout: SocketWriteTimeout,
				}, nil
			},
			ForceAttemptHTTP2:     false,
			MaxIdleConns:          256,
			MaxIdleConnsPerHost:   128,
			IdleConnTimeout:       60 * time.Second,
			TLSHandshakeTimeout:   10 * time.Second,
			ExpectContinueTimeout: 1 * time.Second,
			ResponseHeaderTimeout: OSSReadWriteTimeout,
			WriteBufferSize:       128 * 1024,
			ReadBufferSize:        32 * 1024,
			DisableCompression:    true,
		}
	})
	return sharedOSSTransport
}

// OSSClientOptions 描述构建高效率阿里云 OSS 客户端的参数
type OSSClientOptions struct {
	Endpoint        string        // OSS 服务端点（支持 https:// 或主机名）
	Region          string        // 区域（默认 cn-beijing）
	Bucket          string        // 目标桶名
	AccessKeyID     string        // AK
	AccessKeySecret string        // SK
	SecurityToken   string        // 可选 STS 安全令牌
	NetWaitMinutes  float64       // 断网等待恢复分钟预算（0 表示不等待）
	StallTimeout    time.Duration // 无字节进展超时（<=0 使用默认 60s）
	UsePathStyle    bool          // 测试自定义 mock 端点时可启用路径风格
	HTTPClient      *http.Client  // 可选自定义 HTTP 客户端（供测试注入）
	NetWaitCallback func(ev string, waited float64, errText string)
}

// OSSTransferClient 封装基于阿里云 OSS Go SDK v2 的高效率直传、分片续传与断网恢复能力
type OSSTransferClient struct {
	opts       OSSClientOptions
	endpoint   string
	client     *oss.Client
	probeHTTP  *http.Client
	waitedMu   sync.Mutex
	waitedUsed float64
}

func parseOSSRegionAndEndpoint(rawEndpoint, fallbackRegion string) (endpoint, region string) {
	ep := strings.TrimSpace(rawEndpoint)
	if ep == "" {
		ep = PublicOSSEndpoint
	}
	if !strings.Contains(ep, "://") {
		ep = "https://" + ep
	}
	reg := strings.TrimSpace(fallbackRegion)
	if reg == "" {
		reg = AllowedRegion
	}
	if u, err := url.Parse(ep); err == nil && u.Hostname() != "" {
		if m := reAliyunEndpointRegion.FindStringSubmatch(strings.ToLower(u.Hostname())); m != nil {
			reg = m[1]
		}
	}
	return ep, reg
}

// NewOSSTransferClient 创建高效率纯 Go 阿里云 OSS 客户端
func NewOSSTransferClient(opts OSSClientOptions) (*OSSTransferClient, error) {
	if strings.TrimSpace(opts.AccessKeyID) == "" || strings.TrimSpace(opts.AccessKeySecret) == "" {
		return nil, fmt.Errorf("OSS 上传凭据无效")
	}
	if strings.TrimSpace(opts.Bucket) == "" {
		return nil, fmt.Errorf("OSS Bucket 不能为空")
	}
	if opts.StallTimeout <= 0 {
		opts.StallTimeout = StallTimeout
	}
	ep, reg := parseOSSRegionAndEndpoint(opts.Endpoint, opts.Region)
	cred := credentials.NewStaticCredentialsProvider(opts.AccessKeyID, opts.AccessKeySecret, opts.SecurityToken)

	buildCfg := func(maxAttempts int, rwTimeout time.Duration, httpCli *http.Client) *oss.Config {
		cfg := oss.LoadDefaultConfig().
			WithCredentialsProvider(cred).
			WithEndpoint(ep).
			WithRegion(reg).
			WithUsePathStyle(opts.UsePathStyle).
			WithRetryMaxAttempts(maxAttempts).
			WithConnectTimeout(10 * time.Second).
			WithReadWriteTimeout(rwTimeout)
		if httpCli != nil {
			cfg = cfg.WithHttpClient(httpCli)
		}
		return cfg
	}

	var mainHTTP *http.Client
	if opts.HTTPClient != nil {
		baseTr := opts.HTTPClient.Transport
		if baseTr == nil {
			baseTr = http.DefaultTransport
		}
		cp := *opts.HTTPClient
		cp.Transport = &progressRoundTripper{base: baseTr}
		mainHTTP = &cp
	} else {
		mainHTTP = &http.Client{Transport: &progressRoundTripper{base: sharedUploadTransport()}}
	}

	var probeHTTP *http.Client
	if opts.HTTPClient != nil {
		cp := *opts.HTTPClient
		cp.Timeout = 5 * time.Second
		cp.CheckRedirect = func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		}
		probeHTTP = &cp
	} else {
		probeHTTP = &http.Client{
			Transport: sharedUploadTransport(),
			Timeout:   5 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	}

	return &OSSTransferClient{
		opts:      opts,
		endpoint:  ep,
		client:    oss.NewClient(buildCfg(4, OSSReadWriteTimeout, mainHTTP)),
		probeHTTP: probeHTTP,
	}, nil
}

// LooksNetwork 判断错误是否属于瞬时网络故障或可自动等待恢复的 5xx/429 错误
func LooksNetwork(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) {
		return false
	}
	if _, ok := errors.AsType[net.Error](err); ok {
		return true
	}
	if svcErr, ok := errors.AsType[*oss.ServiceError](err); ok {
		return svcErr.StatusCode == 408 || svcErr.StatusCode == 429 || svcErr.StatusCode >= 500
	}
	s := strings.ToLower(err.Error())
	for _, kw := range []string{
		"timeout", "timed out", "connection reset", "connection refused",
		"connection aborted", "broken pipe", "eof", "no such host",
		"temporary failure", "network is unreachable", "no route to host",
		"tls handshake", "server closed idle connection", "dial tcp",
		"read tcp", "write tcp", "http2: client connection lost",
		"serviceunavailable", "internalerror", "requesttimeout",
	} {
		if strings.Contains(s, kw) {
			return true
		}
	}
	return false
}

func isOSSNoSuchKey(err error) bool {
	if err == nil {
		return false
	}
	if svcErr, ok := errors.AsType[*oss.ServiceError](err); ok {
		if svcErr.StatusCode == http.StatusNotFound || svcErr.Code == "NoSuchKey" {
			return true
		}
	}
	msg := err.Error()
	return strings.Contains(msg, "NoSuchKey") || strings.Contains(msg, "StatusCode: 404") || strings.Contains(msg, "status code 404")
}

func isOSSNoSuchUpload(err error) bool {
	if err == nil {
		return false
	}
	var svcErr *oss.ServiceError
	if errors.As(err, &svcErr) && svcErr.Code == "NoSuchUpload" {
		return true
	}
	return strings.Contains(err.Error(), "NoSuchUpload")
}

func isOSSTokenExpired(err error) bool {
	if err == nil {
		return false
	}
	if svcErr, ok := errors.AsType[*oss.ServiceError](err); ok {
		switch svcErr.Code {
		case "SecurityTokenExpired", "InvalidAccessKeyId":
			return true
		}
	}
	msg := err.Error()
	return strings.Contains(msg, "SecurityTokenExpired") || strings.Contains(msg, "InvalidAccessKeyId")
}

// testBucket 使用轻量无签名 HEAD 探测目标 OSS 端点连通性，避免受限临时 STS 凭据无桶级 ListObjects 权限时返回 403 误判持续断网
func (c *OSSTransferClient) testBucket(ctx context.Context) error {
	probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	probeURL := c.endpoint
	if u, err := url.Parse(c.endpoint); err == nil && u.Host != "" {
		if c.opts.UsePathStyle {
			u.Path = "/" + strings.TrimLeft(c.opts.Bucket, "/") + "/"
		} else {
			u.Host = c.opts.Bucket + "." + u.Host
			u.Path = "/"
		}
		probeURL = u.String()
	}

	req, err := http.NewRequestWithContext(probeCtx, http.MethodHead, probeURL, nil)
	if err != nil {
		return err
	}
	resp, err := c.probeHTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusRequestTimeout || resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= http.StatusInternalServerError {
		return fmt.Errorf("OSS 端点暂不可用（HTTP %d）", resp.StatusCode)
	}
	return nil
}

func (c *OSSTransferClient) waitNetworkIfAllowed(ctx context.Context, cause error) error {
	budgetSec := c.opts.NetWaitMinutes * 60.0
	if budgetSec <= 0 || !LooksNetwork(cause) {
		return cause
	}
	c.waitedMu.Lock()
	rem := budgetSec - c.waitedUsed
	c.waitedMu.Unlock()
	if rem <= 0 {
		return fmt.Errorf("网络中断超过 %g 分钟仍未恢复，已保留断点: %w", c.opts.NetWaitMinutes, cause)
	}

	// 先立刻探测一次目标 OSS 端点连通性：若端点可达说明仅是单连接瞬时抖动（EOF/reset/单次超时），
	// 短退避后直接交由上层重试，绝不误报全局「网络中断」。
	if probeErr := c.testBucket(ctx); probeErr == nil {
		timer := time.NewTimer(300 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
			return nil
		}
	} else if ctx.Err() != nil {
		return ctx.Err()
	}

	t0 := time.Now()
	downEmitted := false
	resolved := false
	defer func() {
		// 只要触发过 down 回调，即使等待期间因暂停/取消/切目录触发 ctx.Done() 也必须清理，杜绝断网提示永久残留
		if downEmitted && !resolved && c.opts.NetWaitCallback != nil {
			c.opts.NetWaitCallback("cancelled", time.Since(t0).Seconds(), "")
		}
	}()
	if c.opts.NetWaitCallback != nil {
		c.opts.NetWaitCallback("down", 0, cause.Error())
		downEmitted = true
	}
	sleepSec := probeMinSec
	for {
		waited := time.Since(t0).Seconds()
		if waited >= rem {
			resolved = true
			if c.opts.NetWaitCallback != nil {
				c.opts.NetWaitCallback("giveup", waited, cause.Error())
			}
			return fmt.Errorf("网络中断超过 %g 分钟仍未恢复，已保留断点: %w", c.opts.NetWaitMinutes, cause)
		}
		waitDur := math.Min(sleepSec, rem-waited)
		if waitDur > 0 {
			timer := time.NewTimer(time.Duration(waitDur * float64(time.Second)))
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
		waited = time.Since(t0).Seconds()
		if c.opts.NetWaitCallback != nil {
			c.opts.NetWaitCallback("tick", waited, "")
		}
		if probeErr := c.testBucket(ctx); probeErr == nil {
			c.waitedMu.Lock()
			c.waitedUsed += waited
			c.waitedMu.Unlock()
			resolved = true
			if c.opts.NetWaitCallback != nil {
				c.opts.NetWaitCallback("up", waited, "")
			}
			return nil
		}
		sleepSec = math.Min(sleepSec*1.5, probeMaxSec)
	}
}

func (c *OSSTransferClient) runWithRetry(ctx context.Context, op func() error) error {
	tries := 0
	nets := 0
	quickNetRetries := 0
	budgetSec := c.opts.NetWaitMinutes * 60.0
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := op()
		if err == nil {
			return nil
		}
		if isOSSNoSuchKey(err) || ctx.Err() != nil {
			return err
		}
		if isOSSTokenExpired(err) {
			return fmt.Errorf("%w: %v", ErrCredentialsExpired, err)
		}
		if budgetSec > 0 && LooksNetwork(err) && nets < 60 {
			// 首次遇到单连接偶发抖动时先快速重试 1 次，避免无谓进入断网探测
			if quickNetRetries == 0 {
				quickNetRetries++
				timer := time.NewTimer(300 * time.Millisecond)
				select {
				case <-ctx.Done():
					timer.Stop()
					return ctx.Err()
				case <-timer.C:
				}
				continue
			}
			nets++
			if werr := c.waitNetworkIfAllowed(ctx, err); werr != nil {
				return werr
			}
			continue
		}
		tries++
		if tries >= 3 {
			return err
		}
		timer := time.NewTimer(time.Duration(tries) * 300 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

// CheckRemoteFileMatches 检查 OSS 上是否已存在同大小且 x-oss-meta-sha256 一致的对象（用于续传秒跳）
func (c *OSSTransferClient) CheckRemoteFileMatches(ctx context.Context, key string, expectedSize int64, expectedSHA256 string) (bool, error) {
	var matched bool
	err := c.runWithRetry(ctx, func() error {
		matched = false
		res, headErr := c.client.HeadObject(ctx, &oss.HeadObjectRequest{
			Bucket: new(c.opts.Bucket),
			Key:    new(key),
		})
		if headErr != nil {
			if isOSSNoSuchKey(headErr) {
				return nil
			}
			return headErr
		}
		if res.ContentLength != expectedSize {
			return nil
		}
		for k, v := range res.Metadata {
			if strings.EqualFold(k, "sha256") && strings.EqualFold(strings.TrimSpace(v), strings.TrimSpace(expectedSHA256)) {
				matched = true
				return nil
			}
		}
		return nil
	})
	if err != nil {
		return false, err
	}
	return matched, nil
}

type ossUploadCheckpointData struct {
	FilePath string
	FileMeta struct {
		Size         int64
		LastModified string
	}
	ObjectInfo struct {
		Name string
	}
	PartSize   int64
	UploadInfo struct {
		UploadId string
	}
}

type ossUploadCheckpoint struct {
	Magic string
	MD5   string
	Data  ossUploadCheckpointData
}

func consecutiveOSSPartOffset(nextPart int32, parts []oss.Part, partSize int64) (int32, bool) {
	for _, part := range parts {
		if part.PartNumber != nextPart || part.Size != partSize {
			return nextPart, false
		}
		nextPart++
	}
	return nextPart, true
}

func checkpointScanDirs(ckptDir string) []string {
	if ckptDir == "" {
		return nil
	}
	clean := filepath.Clean(ckptDir)
	dirs := []string{clean}
	if parent := filepath.Dir(clean); parent != "" && parent != clean {
		dirs = append(dirs, parent)
	}
	return dirs
}

func ensureCheckpointDirWithSep(ckptDir string) string {
	clean := filepath.Clean(ckptDir)
	if clean == "" || clean == "." {
		return ckptDir
	}
	sep := string(os.PathSeparator)
	if strings.HasSuffix(clean, sep) {
		return clean
	}
	return clean + sep
}

func clearOSSUploadCheckpoints(localPath, ckptDir string) {
	if ckptDir == "" {
		return
	}
	absPath, err := filepath.Abs(localPath)
	if err != nil {
		absPath = localPath
	}
	srcHash := md5.Sum([]byte(absPath))
	prefix := hex.EncodeToString(srcHash[:]) + "-"
	for _, dir := range checkpointScanDirs(ckptDir) {
		entries, err := os.ReadDir(dir)
		if err != nil {
			continue
		}
		for _, entry := range entries {
			name := entry.Name()
			if !entry.IsDir() && strings.HasPrefix(name, prefix) && strings.HasSuffix(name, oss.CheckpointFileSuffixUploader) {
				_ = os.Remove(filepath.Join(dir, name))
			}
		}
	}
}

func (c *OSSTransferClient) checkpointResumeBytes(ctx context.Context, localPath, key, ckptDir string, partSize int64) int64 {
	if ckptDir == "" || partSize <= 0 {
		return 0
	}
	info, err := os.Stat(localPath)
	if err != nil {
		return 0
	}
	absPath, err := filepath.Abs(localPath)
	if err != nil {
		return 0
	}
	srcHash := md5.Sum([]byte(absPath))
	prefix := hex.EncodeToString(srcHash[:]) + "-"
	objectName := "oss://" + c.opts.Bucket + "/" + key

	for _, dir := range checkpointScanDirs(ckptDir) {
		entries, err := os.ReadDir(dir)
		if err != nil {
			continue
		}
		for _, entry := range entries {
			name := entry.Name()
			if entry.IsDir() || !strings.HasPrefix(name, prefix) || !strings.HasSuffix(name, oss.CheckpointFileSuffixUploader) {
				continue
			}
			data, err := os.ReadFile(filepath.Join(dir, name))
			if err != nil {
				continue
			}
			var cp ossUploadCheckpoint
			if json.Unmarshal(data, &cp) != nil {
				continue
			}
			if cp.Magic != oss.CheckpointMagic ||
				cp.Data.FilePath != localPath ||
				cp.Data.FileMeta.Size != info.Size() ||
				cp.Data.FileMeta.LastModified != info.ModTime().String() ||
				cp.Data.ObjectInfo.Name != objectName ||
				cp.Data.PartSize != partSize ||
				cp.Data.UploadInfo.UploadId == "" {
				continue
			}
			encoded, err := json.Marshal(cp.Data)
			if err != nil {
				continue
			}
			sum := md5.Sum(encoded)
			if cp.MD5 != hex.EncodeToString(sum[:]) {
				continue
			}
			paginator := oss.NewListPartsPaginator(c.client, &oss.ListPartsRequest{
				Bucket:   new(c.opts.Bucket),
				Key:      new(key),
				UploadId: new(cp.Data.UploadInfo.UploadId),
			})
			checkPart := int32(1)
		outer:
			for paginator.HasNext() {
				page, err := paginator.NextPage(ctx)
				if err != nil {
					return 0
				}
				var consecutive bool
				checkPart, consecutive = consecutiveOSSPartOffset(checkPart, page.Parts, partSize)
				if !consecutive {
					break outer
				}
			}
			return int64(checkPart-1) * partSize
		}
	}
	return 0
}

// UploadFileRequest 描述单文件上传至阿里云 OSS 的具名参数
type UploadFileRequest struct {
	LocalPath     string                                           // 本地文件绝对路径
	Key           string                                           // OSS 对象 Key（含前缀与相对路径）
	Size          int64                                            // 文件大小（字节）
	SHA256        string                                           // 本地 SHA-256（写入 x-oss-meta-sha256）
	CheckpointDir string                                           // .ucp 分片断点目录
	ParallelLimit int                                              // 当前允许的最大分片并发度
	OnProgress    func(delta int64)                                // 逻辑进度增量回调（含断点续传恢复与重试回滚）
	OnTraffic     func(delta int64)                                // 实际网络流量增量回调（不含已续传字节）
	OnPlan        func(UploadPartPlan)                             // 通知本文件实际使用的分片计划
	OnPartRetry   func(partNum string, statusCode int, err error)  // 可选：单片超时或瞬时故障触发自动重传时的诊断回调
}

// UploadFile 执行单文件上传（小文件直传 / 大文件自适应分片 + .ucp 续传 + 无进展看门狗）
func (c *OSSTransferClient) UploadFile(ctx context.Context, req UploadFileRequest) error {
	if req.Size < 0 {
		return fmt.Errorf("本地文件大小无效: %s", req.LocalPath)
	}
	plan := BuildUploadPartPlan(req.Size, req.ParallelLimit)
	if req.OnPlan != nil {
		req.OnPlan(plan)
	}

	useCheckpoint := req.Size >= MultipartThreshold && req.CheckpointDir != ""
	if useCheckpoint {
		if err := os.MkdirAll(req.CheckpointDir, 0o700); err != nil {
			return fmt.Errorf("创建 OSS checkpoint 目录失败: %w", err)
		}
	}

	var reported int64
	var progMu sync.Mutex
	rollbackProgress := func() {
		progMu.Lock()
		n := reported
		reported = 0
		progMu.Unlock()
		if n > 0 && req.OnProgress != nil {
			req.OnProgress(-n)
		}
	}

	err := c.runWithRetry(ctx, func() error {
		rollbackProgress()
		resumeBytes := int64(0)
		if useCheckpoint {
			resumeBytes = c.checkpointResumeBytes(ctx, req.LocalPath, req.Key, req.CheckpointDir, plan.PartSize)
		}
		resumePending := resumeBytes > 0

		attemptCtx, cancelAttempt := context.WithCancel(ctx)
		defer cancelAttempt()

		var lastProgressNs atomic.Int64
		lastProgressNs.Store(time.Now().UnixNano())
		var stalled atomic.Bool

		// 单文件无字节进展看门狗：避免网络静默卡死占用槽位
		wdDone := make(chan struct{})
		go func() {
			ticker := time.NewTicker(5 * time.Second)
			defer ticker.Stop()
			defer close(wdDone)
			for {
				select {
				case <-attemptCtx.Done():
					return
				case <-ticker.C:
					elapsed := time.Since(time.Unix(0, lastProgressNs.Load()))
					if elapsed >= c.opts.StallTimeout {
						stalled.Store(true)
						cancelAttempt()
						return
					}
				}
			}
		}()

		var tracker *streamProgressTracker
		uploadCtx := attemptCtx
		if req.Size >= MultipartThreshold {
			tracker = &streamProgressTracker{
				onChunk: func(delta int64) {
					lastProgressNs.Store(time.Now().UnixNano())
					progMu.Lock()
					reported += delta
					progMu.Unlock()
					if req.OnProgress != nil {
						req.OnProgress(delta)
					}
					if req.OnTraffic != nil {
						req.OnTraffic(delta)
					}
				},
				onRollback: func(delta int64) {
					progMu.Lock()
					if delta > reported {
						delta = reported
					}
					reported -= delta
					progMu.Unlock()
					if delta > 0 && req.OnProgress != nil {
						req.OnProgress(-delta)
					}
				},
				onPartErr: func(partNum string, statusCode int, err error) {
					if req.OnPartRetry == nil || attemptCtx.Err() != nil {
						return
					}
					if LooksNetwork(err) || statusCode == http.StatusRequestTimeout || statusCode == http.StatusTooManyRequests || statusCode >= http.StatusInternalServerError {
						req.OnPartRetry(partNum, statusCode, err)
					}
				},
			}
			uploadCtx = withStreamProgress(attemptCtx, tracker)
		}

		uploader := oss.NewUploader(c.client, func(uo *oss.UploaderOptions) {
			uo.PartSize = plan.PartSize
			uo.ParallelNum = plan.Parallel
			uo.LeavePartsOnError = true
			if useCheckpoint {
				uo.EnableCheckpoint = true
				// SDK 内部会对其再做一次 filepath.Dir，附带路径分隔符确保 .ucp 准确落入目标子目录
				uo.CheckpointDir = ensureCheckpointDirWithSep(req.CheckpointDir)
			}
		})

		putReq := &oss.PutObjectRequest{
			Bucket: new(c.opts.Bucket),
			Key:    new(req.Key),
			Metadata: map[string]string{
				"sha256": req.SHA256,
			},
			ProgressFn: func(inc, transferred, total int64) {
				if inc <= 0 {
					return
				}
				lastProgressNs.Store(time.Now().UnixNano())
				progMu.Lock()
				// 断点续传恢复瞬间 SDK 会一次性上报历史已传字节，不计入实时网络流量
				isResume := resumePending && inc == resumeBytes && transferred == resumeBytes
				resumePending = false
				if isResume {
					reported += inc
					progMu.Unlock()
					if req.OnProgress != nil {
						req.OnProgress(inc)
					}
					return
				}
				rem := inc
				if tracker != nil {
					rem = tracker.reconcileConfirmed(inc)
				}
				if rem <= 0 {
					progMu.Unlock()
					return
				}
				reported += rem
				progMu.Unlock()
				if req.OnProgress != nil {
					req.OnProgress(rem)
				}
				if req.OnTraffic != nil {
					req.OnTraffic(rem)
				}
			},
		}

		var uerr error
		if req.Size < MultipartThreshold {
			f, openErr := os.Open(req.LocalPath)
			if openErr != nil {
				cancelAttempt()
				<-wdDone
				return openErr
			}
			putReq.Body = f
			_, uerr = c.client.PutObject(uploadCtx, putReq)
			_ = f.Close()
		} else {
			_, uerr = uploader.UploadFile(uploadCtx, putReq, req.LocalPath)
		}

		cancelAttempt()
		<-wdDone

		if uerr != nil {
			rollbackProgress()
			if stalled.Load() {
				return fmt.Errorf("%w（超过 %s 无传输进展，已保留断点）", ErrTransferStalled, c.opts.StallTimeout)
			}
			if isOSSNoSuchUpload(uerr) {
				clearOSSUploadCheckpoints(req.LocalPath, req.CheckpointDir)
			}
			return uerr
		}

		// 若文件恰好为 0 字节或 SDK 未补齐尾部回调，确保进度收口到 req.Size
		progMu.Lock()
		rem := req.Size - reported
		if rem > 0 {
			reported = req.Size
		}
		progMu.Unlock()
		if rem > 0 && req.OnProgress != nil {
			req.OnProgress(rem)
		}
		return nil
	})
	if err != nil {
		rollbackProgress()
	}
	return err
}
