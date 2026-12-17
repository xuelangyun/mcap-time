package uploader

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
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
	adaptiveMinPartSize      int64 = 4 * 1024 * 1024
	adaptiveMaxIdealPartSize int64 = 64 * 1024 * 1024
	adaptiveHardMaxPartSize  int64 = 5 * 1024 * 1024 * 1024
	adaptiveMaxPartNumInner  int64 = 1000
	adaptiveMaxIdealPartNum  int64 = 500
	adaptiveAlignBytes       int64 = 1024 * 1024
	smallPartSize            int64 = 8 * 1024 * 1024
)

var (
	// ErrCredentialsExpired 表示 OSS 临时 STS 凭据已过期或失效，需要重新授权刷新
	ErrCredentialsExpired = errors.New("OSS 临时上传凭据已过期")
	// ErrTransferStalled 表示单文件在超时窗口内没有任何字节进展
	ErrTransferStalled = errors.New("上传长时间无字节进展")

	probeMinSec = 5.0
	probeMaxSec = 60.0

	reAliyunEndpointRegion = regexp.MustCompile(`(?i)(?:^|\.)oss-([a-z0-9-]+?)(?:-internal|-accelerate|-overseas)?\.aliyuncs\.com$`)
)

// UploadPartPlan 描述单文件采用的自适应分片大小、分片总数与并发度
type UploadPartPlan struct {
	PartSize  int64 `json:"partSize"`  // 分片大小（字节）
	PartCount int   `json:"partCount"` // 分片总数
	Parallel  int   `json:"parallel"`  // 单文件分片并发数
}

// CalcAdaptivePartSize 按文件大小动态计算分片尺寸（1 MiB 对齐，兼顾吞吐与 OSS 10000 分片上限）
func CalcAdaptivePartSize(fileSize int64) int64 {
	if fileSize <= MultipartThreshold {
		return smallPartSize
	}
	ceilDiv := func(a, b int64) int64 {
		return (a + b - 1) / b
	}
	partSize := ceilDiv(fileSize, adaptiveMaxPartNumInner)
	if partSize < adaptiveMinPartSize {
		partSize = adaptiveMinPartSize
	}
	if partSize > adaptiveHardMaxPartSize {
		partSize = adaptiveHardMaxPartSize
	}
	partCount := ceilDiv(fileSize, partSize)
	for partCount > adaptiveMaxIdealPartNum && partSize < adaptiveMaxIdealPartSize {
		nextCount := partCount / 5
		if nextCount < 1 {
			nextCount = 1
		}
		partCount = nextCount
		partSize = ceilDiv(fileSize, partCount)
	}
	partSize = ceilDiv(partSize, adaptiveAlignBytes) * adaptiveAlignBytes
	if partSize > adaptiveMaxIdealPartSize {
		partSize = adaptiveMaxIdealPartSize
	}
	if partSize > fileSize {
		partSize = fileSize
	}
	for ceilDiv(fileSize, partSize) >= int64(oss.MaxUploadParts) && partSize < adaptiveHardMaxPartSize {
		partSize += adaptiveMinPartSize
	}
	if partSize > adaptiveHardMaxPartSize {
		partSize = adaptiveHardMaxPartSize
	}
	return partSize
}

// CalcAdaptiveParallel 依据分片数量阶梯计算单文件分片并发度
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
	case partCount <= 20:
		parallel = 4
	case partCount <= 300:
		parallel = 8
	case partCount <= 500:
		parallel = 10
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
	partCount := int((fileSize + partSize - 1) / partSize)
	if partCount < 1 {
		partCount = 1
	}
	return UploadPartPlan{
		PartSize:  partSize,
		PartCount: partCount,
		Parallel:  CalcAdaptiveParallel(fileSize, partSize, parallelLimit),
	}
}

var (
	sharedOSSHttpOnce sync.Once
	sharedOSSTransport *http.Transport
)

// sharedUploadTransport 返回全局共用的 HTTP/1.1 Keep-Alive 连接池，避免 HTTP/2 单连接队头阻塞
func sharedUploadTransport() *http.Transport {
	sharedOSSHttpOnce.Do(func() {
		sharedOSSTransport = &http.Transport{
			Proxy: http.ProxyFromEnvironment,
			DialContext: (&net.Dialer{
				Timeout:   10 * time.Second,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			ForceAttemptHTTP2:     false,
			MaxIdleConns:          256,
			MaxIdleConnsPerHost:   128,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   10 * time.Second,
			ExpectContinueTimeout: 1 * time.Second,
			ResponseHeaderTimeout: 180 * time.Second,
			WriteBufferSize:       64 * 1024,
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
	StallTimeout    time.Duration // 无字节进展超时（<=0 使用默认 180s）
	UsePathStyle    bool          // 测试自定义 mock 端点时可启用路径风格
	HTTPClient      *http.Client  // 可选自定义 HTTP 客户端（供测试注入）
	NetWaitCallback func(ev string, waited float64, errText string)
}

// OSSTransferClient 封装基于阿里云 OSS Go SDK v2 的高效率直传、分片续传与断网恢复能力
type OSSTransferClient struct {
	opts       OSSClientOptions
	client     *oss.Client
	probeCli   *oss.Client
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

	mainHTTP := opts.HTTPClient
	if mainHTTP == nil {
		mainHTTP = &http.Client{Transport: sharedUploadTransport()}
	}
	probeHTTP := opts.HTTPClient
	if probeHTTP == nil {
		probeHTTP = &http.Client{Transport: sharedUploadTransport(), Timeout: 8 * time.Second}
	}

	return &OSSTransferClient{
		opts:     opts,
		client:   oss.NewClient(buildCfg(4, 180*time.Second, mainHTTP)),
		probeCli: oss.NewClient(buildCfg(1, 8*time.Second, probeHTTP)),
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
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	var svcErr *oss.ServiceError
	if errors.As(err, &svcErr) {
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
	var svcErr *oss.ServiceError
	if errors.As(err, &svcErr) {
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
	var svcErr *oss.ServiceError
	if errors.As(err, &svcErr) {
		switch svcErr.Code {
		case "SecurityTokenExpired", "InvalidAccessKeyId":
			return true
		}
	}
	msg := err.Error()
	return strings.Contains(msg, "SecurityTokenExpired") || strings.Contains(msg, "InvalidAccessKeyId")
}

func (c *OSSTransferClient) testBucket(ctx context.Context) error {
	probeCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	_, err := c.probeCli.ListObjectsV2(probeCtx, &oss.ListObjectsV2Request{
		Bucket:  oss.Ptr(c.opts.Bucket),
		MaxKeys: 1,
	})
	return err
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

	t0 := time.Now()
	if c.opts.NetWaitCallback != nil {
		c.opts.NetWaitCallback("down", 0, cause.Error())
	}
	sleepSec := probeMinSec
	for {
		waited := time.Since(t0).Seconds()
		if waited >= rem {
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
	budgetSec := c.opts.NetWaitMinutes * 60.0
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := op()
		if err == nil {
			return nil
		}
		if isOSSNoSuchKey(err) || errors.Is(err, context.Canceled) {
			return err
		}
		if isOSSTokenExpired(err) {
			return fmt.Errorf("%w: %v", ErrCredentialsExpired, err)
		}
		if budgetSec > 0 && LooksNetwork(err) && nets < 60 {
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
			Bucket: oss.Ptr(c.opts.Bucket),
			Key:    oss.Ptr(key),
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
	for _, dir := range []string{ckptDir, filepath.Dir(ckptDir)} {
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

	for _, dir := range []string{ckptDir, filepath.Dir(ckptDir)} {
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
				Bucket:   oss.Ptr(c.opts.Bucket),
				Key:      oss.Ptr(key),
				UploadId: oss.Ptr(cp.Data.UploadInfo.UploadId),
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
	LocalPath     string             // 本地文件绝对路径
	Key           string             // OSS 对象 Key（含前缀与相对路径）
	Size          int64              // 文件大小（字节）
	SHA256        string             // 本地 SHA-256（写入 x-oss-meta-sha256）
	CheckpointDir string             // .ucp 分片断点目录
	ParallelLimit int                // 当前允许的最大分片并发度
	OnProgress    func(delta int64)  // 逻辑进度增量回调（含断点续传恢复与重试回滚）
	OnTraffic     func(delta int64)  // 实际网络流量增量回调（不含已续传字节）
	OnPlan        func(UploadPartPlan) // 通知本文件实际使用的分片计划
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
			ticker := time.NewTicker(10 * time.Second)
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

		uploader := oss.NewUploader(c.client, func(uo *oss.UploaderOptions) {
			uo.PartSize = plan.PartSize
			uo.ParallelNum = plan.Parallel
			uo.LeavePartsOnError = true
			if useCheckpoint {
				uo.EnableCheckpoint = true
				uo.CheckpointDir = req.CheckpointDir
			}
		})

		putReq := &oss.PutObjectRequest{
			Bucket: oss.Ptr(c.opts.Bucket),
			Key:    oss.Ptr(req.Key),
			Metadata: map[string]string{
				"sha256": req.SHA256,
			},
			ProgressFn: func(inc, transferred, total int64) {
				if inc <= 0 {
					return
				}
				lastProgressNs.Store(time.Now().UnixNano())
				progMu.Lock()
				reported += inc
				progMu.Unlock()
				if req.OnProgress != nil {
					req.OnProgress(inc)
				}
				// 断点续传恢复瞬间 SDK 会一次性上报历史已传字节，不计入实时网络流量
				if resumePending && inc == resumeBytes && transferred == resumeBytes {
					resumePending = false
					return
				}
				resumePending = false
				if req.OnTraffic != nil {
					req.OnTraffic(inc)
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
			_, uerr = c.client.PutObject(attemptCtx, putReq)
			_ = f.Close()
		} else {
			_, uerr = uploader.UploadFile(attemptCtx, putReq, req.LocalPath)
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
