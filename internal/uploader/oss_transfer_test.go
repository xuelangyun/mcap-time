package uploader

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type mockOSSServer struct {
	mu           sync.Mutex
	objects      map[string][]byte
	objectMetas  map[string]map[string]string
	multiparts   map[string]map[int][]byte
	partMeta     map[string]map[string]string
	sawSTSTokens []string
}

func newMockOSSServer() *mockOSSServer {
	return &mockOSSServer{
		objects:     make(map[string][]byte),
		objectMetas: make(map[string]map[string]string),
		multiparts:  make(map[string]map[int][]byte),
		partMeta:    make(map[string]map[string]string),
	}
}

func (s *mockOSSServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if tok := r.Header.Get("x-oss-security-token"); tok != "" {
		s.mu.Lock()
		s.sawSTSTokens = append(s.sawSTSTokens, tok)
		s.mu.Unlock()
	}

	// Path-style: /<bucket>/<key...>
	key := strings.TrimPrefix(r.URL.Path, "/"+AllowedBucket+"/")
	q := r.URL.Query()

	switch {
	case r.Method == http.MethodHead:
		s.mu.Lock()
		data, ok := s.objects[key]
		metas := s.objectMetas[key]
		s.mu.Unlock()
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		for k, v := range metas {
			w.Header().Set("x-oss-meta-"+k, v)
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.WriteHeader(http.StatusOK)

	case r.Method == http.MethodPost && q.Has("uploads"):
		uploadID := "mpu-1"
		metas := make(map[string]string)
		for hk, hv := range r.Header {
			lk := strings.ToLower(hk)
			if strings.HasPrefix(lk, "x-oss-meta-") && len(hv) > 0 {
				metas[strings.TrimPrefix(lk, "x-oss-meta-")] = hv[0]
			}
		}
		s.mu.Lock()
		s.multiparts[uploadID] = make(map[int][]byte)
		s.partMeta[uploadID] = metas
		s.mu.Unlock()
		w.Header().Set("Content-Type", "application/xml")
		_, _ = fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><InitiateMultipartUploadResult><Bucket>%s</Bucket><Key>%s</Key><UploadId>%s</UploadId></InitiateMultipartUploadResult>`, AllowedBucket, key, uploadID)

	case r.Method == http.MethodPut && q.Get("uploadId") != "":
		uploadID := q.Get("uploadId")
		partNum, _ := strconv.Atoi(q.Get("partNumber"))
		body, _ := io.ReadAll(r.Body)
		sum := md5.Sum(body)
		etag := `"` + hex.EncodeToString(sum[:]) + `"`
		s.mu.Lock()
		if s.multiparts[uploadID] != nil {
			s.multiparts[uploadID][partNum] = body
		}
		s.mu.Unlock()
		w.Header().Set("ETag", etag)
		w.WriteHeader(http.StatusOK)

	case r.Method == http.MethodPost && q.Get("uploadId") != "":
		uploadID := q.Get("uploadId")
		s.mu.Lock()
		parts := s.multiparts[uploadID]
		var full bytes.Buffer
		for i := 1; i <= len(parts); i++ {
			full.Write(parts[i])
		}
		s.objects[key] = full.Bytes()
		s.objectMetas[key] = s.partMeta[uploadID]
		s.mu.Unlock()
		w.Header().Set("Content-Type", "application/xml")
		_, _ = fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><CompleteMultipartUploadResult><Bucket>%s</Bucket><Key>%s</Key><ETag>"done"</ETag></CompleteMultipartUploadResult>`, AllowedBucket, key)

	case r.Method == http.MethodPut:
		body, _ := io.ReadAll(r.Body)
		metas := make(map[string]string)
		for hk, hv := range r.Header {
			lk := strings.ToLower(hk)
			if strings.HasPrefix(lk, "x-oss-meta-") && len(hv) > 0 {
				metas[strings.TrimPrefix(lk, "x-oss-meta-")] = hv[0]
			}
		}
		s.mu.Lock()
		s.objects[key] = body
		s.objectMetas[key] = metas
		s.mu.Unlock()
		w.WriteHeader(http.StatusOK)

	default:
		w.WriteHeader(http.StatusOK)
	}
}

func TestOSSTransferClientDirectAndMultipartMetadata(t *testing.T) {
	mock := newMockOSSServer()
	srv := httptest.NewServer(mock)
	defer srv.Close()

	cli, err := NewOSSTransferClient(OSSClientOptions{
		Endpoint:        srv.URL,
		Region:          AllowedRegion,
		Bucket:          AllowedBucket,
		AccessKeyID:     "sts-ak",
		AccessKeySecret: "sts-sk",
		SecurityToken:   "sts-token-xyz",
		NetWaitMinutes:  0,
		UsePathStyle:    true,
		HTTPClient:      srv.Client(),
	})
	if err != nil {
		t.Fatalf("创建 OSSTransferClient 失败: %v", err)
	}

	tmpDir := t.TempDir()
	// 1) 测试小文件直传
	smallData := []byte("hello-mcap-inspector")
	smallSum := sha256.Sum256(smallData)
	smallHex := hex.EncodeToString(smallSum[:])
	smallFile := filepath.Join(tmpDir, "meta.json")
	if err := os.WriteFile(smallFile, smallData, 0o600); err != nil {
		t.Fatal(err)
	}

	if err := cli.UploadFile(context.Background(), UploadFileRequest{
		LocalPath: smallFile,
		Key:       "sup/task/ep/meta.json",
		Size:      int64(len(smallData)),
		SHA256:    smallHex,
	}); err != nil {
		t.Fatalf("直传失败: %v", err)
	}
	matched, err := cli.CheckRemoteFileMatches(context.Background(), "sup/task/ep/meta.json", int64(len(smallData)), smallHex)
	if err != nil || !matched {
		t.Fatalf("直传后 HeadObject 校验未命中: matched=%v err=%v", matched, err)
	}

	// 2) 测试大文件分片上传透传 x-oss-meta-sha256
	bigSize := int(MultipartThreshold + 2*1024*1024)
	bigData := bytes.Repeat([]byte("A"), bigSize)
	bigSum := sha256.Sum256(bigData)
	bigHex := hex.EncodeToString(bigSum[:])
	bigFile := filepath.Join(tmpDir, "big.FIN.mcap")
	if err := os.WriteFile(bigFile, bigData, 0o600); err != nil {
		t.Fatal(err)
	}

	if err := cli.UploadFile(context.Background(), UploadFileRequest{
		LocalPath:     bigFile,
		Key:           "sup/task/ep/big.FIN.mcap",
		Size:          int64(bigSize),
		SHA256:        bigHex,
		CheckpointDir: filepath.Join(tmpDir, "ckpt"),
		ParallelLimit: 4,
	}); err != nil {
		t.Fatalf("分片上传失败: %v", err)
	}

	matchedBig, err := cli.CheckRemoteFileMatches(context.Background(), "sup/task/ep/big.FIN.mcap", int64(bigSize), bigHex)
	if err != nil || !matchedBig {
		t.Fatalf("分片上传后 HeadObject x-oss-meta-sha256 校验未命中: matched=%v err=%v", matchedBig, err)
	}
	if len(mock.sawSTSTokens) == 0 || mock.sawSTSTokens[0] != "sts-token-xyz" {
		t.Fatalf("未观察到 STS Token 请求头: %+v", mock.sawSTSTokens)
	}
}

func TestOSSTransferStreamingProgressRollbackAndHeadProbe(t *testing.T) {
	mock := newMockOSSServer()
	var part2FailOnce atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut && r.URL.Query().Get("uploadId") != "" && r.URL.Query().Get("partNumber") == "2" {
			if part2FailOnce.CompareAndSwap(false, true) {
				// 读入部分请求体后模拟 503 抖动，验证流式进度准确回滚且触发重传诊断回调
				_, _ = io.CopyN(io.Discard, r.Body, 256*1024)
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
		}
		mock.ServeHTTP(w, r)
	}))
	defer srv.Close()

	cli, err := NewOSSTransferClient(OSSClientOptions{
		Endpoint:        srv.URL,
		Region:          AllowedRegion,
		Bucket:          AllowedBucket,
		AccessKeyID:     "sts-ak",
		AccessKeySecret: "sts-sk",
		SecurityToken:   "sts-token-stream",
		NetWaitMinutes:  0,
		UsePathStyle:    true,
		HTTPClient:      srv.Client(),
	})
	if err != nil {
		t.Fatalf("创建 OSSTransferClient 失败: %v", err)
	}

	tmpDir := t.TempDir()
	bigSize := int(MultipartThreshold + 2*1024*1024)
	bigData := bytes.Repeat([]byte("B"), bigSize)
	bigSum := sha256.Sum256(bigData)
	bigHex := hex.EncodeToString(bigSum[:])
	bigFile := filepath.Join(tmpDir, "stream.FIN.mcap")
	if err := os.WriteFile(bigFile, bigData, 0o600); err != nil {
		t.Fatal(err)
	}

	var progMu sync.Mutex
	var progSum int64
	var progEvents int
	var rollbackSeen bool
	var retriedPart string

	if err := cli.UploadFile(context.Background(), UploadFileRequest{
		LocalPath:     bigFile,
		Key:           "sup/task/ep/stream.FIN.mcap",
		Size:          int64(bigSize),
		SHA256:        bigHex,
		CheckpointDir: filepath.Join(tmpDir, "ckpt"),
		ParallelLimit: 4,
		OnProgress: func(delta int64) {
			progMu.Lock()
			progSum += delta
			progEvents++
			if delta < 0 {
				rollbackSeen = true
			}
			progMu.Unlock()
		},
		OnPartRetry: func(partNum string, statusCode int, _ error) {
			progMu.Lock()
			if retriedPart == "" {
				retriedPart = partNum
			}
			progMu.Unlock()
		},
	}); err != nil {
		t.Fatalf("分片流式上传失败: %v", err)
	}

	progMu.Lock()
	gotSum := progSum
	gotEvents := progEvents
	gotRollback := rollbackSeen
	gotRetried := retriedPart
	progMu.Unlock()

	if gotSum != int64(bigSize) {
		t.Fatalf("流式进度累计应精确等于文件大小 %d，实际 %d", bigSize, gotSum)
	}
	if gotEvents <= 4 {
		t.Fatalf("期望流式字节回调触发多次，实际仅 %d 次", gotEvents)
	}
	if !gotRollback {
		t.Fatalf("单片 503 失败重传时应触发逻辑进度回滚")
	}
	if gotRetried != "2" {
		t.Fatalf("期望记录分片 #2 重传回调，实际 %q", gotRetried)
	}

	// 验证 testBucket 对 403（受限 STS 无桶根 ListObjects 权限）视为网络连通，对 503 视为不可用
	var probeStatus atomic.Int32
	probeStatus.Store(http.StatusForbidden)
	probeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(int(probeStatus.Load()))
	}))
	defer probeSrv.Close()

	probeCli, err := NewOSSTransferClient(OSSClientOptions{
		Endpoint:        probeSrv.URL,
		Region:          AllowedRegion,
		Bucket:          AllowedBucket,
		AccessKeyID:     "sts-ak",
		AccessKeySecret: "sts-sk",
		SecurityToken:   "sts-tok",
		UsePathStyle:    true,
		HTTPClient:      probeSrv.Client(),
	})
	if err != nil {
		t.Fatalf("创建探测客户端失败: %v", err)
	}
	if err := probeCli.testBucket(context.Background()); err != nil {
		t.Fatalf("HEAD 返回 403 时应判定 OSS 网关连通，实际报错: %v", err)
	}
	probeStatus.Store(http.StatusServiceUnavailable)
	if err := probeCli.testBucket(context.Background()); err == nil {
		t.Fatalf("HEAD 返回 503 时应判定 OSS 端点暂不可用")
	}
}

func TestDeadlineConnWriteExtendsReadDeadline(t *testing.T) {
	if SocketReadTimeout != 90*time.Second || OSSReadWriteTimeout != 90*time.Second {
		t.Fatalf("期望 SocketReadTimeout 与 OSSReadWriteTimeout 对齐 90s，实际 %v / %v", SocketReadTimeout, OSSReadWriteTimeout)
	}
	if StallTimeout != 60*time.Second {
		t.Fatalf("期望 StallTimeout 为 60s，实际 %v", StallTimeout)
	}

	clientRaw, serverRaw := net.Pipe()
	defer clientRaw.Close()
	defer serverRaw.Close()

	dc := &deadlineConn{
		Conn:         clientRaw,
		readTimeout:  120 * time.Millisecond,
		writeTimeout: 120 * time.Millisecond,
	}

	// 模拟复用连接在活跃分片写入期间 readLoop 阻塞等待响应：总写入时长 240ms > readTimeout(120ms)，不应误触读超时
	readDone := make(chan error, 1)
	go func() {
		buf := make([]byte, 8)
		n, err := dc.Read(buf)
		if err != nil {
			readDone <- err
			return
		}
		if string(buf[:n]) != "OK" {
			readDone <- fmt.Errorf("意外响应: %q", string(buf[:n]))
			return
		}
		readDone <- nil
	}()

	serverDone := make(chan struct{})
	go func() {
		defer close(serverDone)
		buf := make([]byte, 64)
		for i := 0; i < 6; i++ {
			if _, err := serverRaw.Read(buf); err != nil {
				return
			}
		}
		_, _ = serverRaw.Write([]byte("OK"))
	}()

	for i := 0; i < 6; i++ {
		if _, err := dc.Write([]byte("chunk")); err != nil {
			t.Fatalf("第 %d 次写入失败: %v", i+1, err)
		}
		time.Sleep(40 * time.Millisecond)
	}
	<-serverDone
	if err := <-readDone; err != nil {
		t.Fatalf("活跃写入期间不应触发读超时，实际错误: %v", err)
	}

	// 停止写入且对端无响应时，应在 120ms 读超时后及时返回 timeout 错误
	buf := make([]byte, 8)
	start := time.Now()
	_, err := dc.Read(buf)
	if err == nil {
		t.Fatalf("空闲读超过 readTimeout 应返回超时错误")
	}
	if ne, ok := err.(net.Error); !ok || !ne.Timeout() {
		t.Fatalf("期望超时类型 net.Error，实际: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 600*time.Millisecond {
		t.Fatalf("空闲读超时耗时异常过长: %v", elapsed)
	}
}

func TestWaitNetworkIfAllowedProbePreventsFalseDownAndCancelCleansUp(t *testing.T) {
	// 1. 端点 HEAD 可达时（模拟单连接偶发 EOF/reset 抖动），不应触发 down 回调
	okSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer okSrv.Close()

	var okEvents []string
	okCli, err := NewOSSTransferClient(OSSClientOptions{
		Endpoint:        okSrv.URL,
		Region:          AllowedRegion,
		Bucket:          AllowedBucket,
		AccessKeyID:     "ak",
		AccessKeySecret: "sk",
		NetWaitMinutes:  1,
		UsePathStyle:    true,
		HTTPClient:      okSrv.Client(),
		NetWaitCallback: func(ev string, _ float64, _ string) {
			okEvents = append(okEvents, ev)
		},
	})
	if err != nil {
		t.Fatalf("NewOSSTransferClient(ok) 失败: %v", err)
	}
	if err := okCli.waitNetworkIfAllowed(context.Background(), fmt.Errorf("read tcp: connection reset by peer")); err != nil {
		t.Fatalf("端点可达时 waitNetworkIfAllowed 应静默返回 nil 允许重试，实际: %v", err)
	}
	if len(okEvents) != 0 {
		t.Fatalf("端点可达时不应误报网络中断回调，实际回调: %v", okEvents)
	}

	// 2. 端点真正不可用（返回 503）且等待期间 ctx 被取消时，必须先发 down 再经 defer 发 cancelled 清理
	downSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer downSrv.Close()

	var downMu sync.Mutex
	var downEvents []string
	downHit := make(chan struct{}, 1)
	downCli, err := NewOSSTransferClient(OSSClientOptions{
		Endpoint:        downSrv.URL,
		Region:          AllowedRegion,
		Bucket:          AllowedBucket,
		AccessKeyID:     "ak",
		AccessKeySecret: "sk",
		NetWaitMinutes:  1,
		UsePathStyle:    true,
		HTTPClient:      downSrv.Client(),
		NetWaitCallback: func(ev string, _ float64, _ string) {
			downMu.Lock()
			downEvents = append(downEvents, ev)
			downMu.Unlock()
			if ev == "down" {
				select {
				case downHit <- struct{}{}:
				default:
				}
			}
		},
	})
	if err != nil {
		t.Fatalf("NewOSSTransferClient(down) 失败: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- downCli.waitNetworkIfAllowed(ctx, fmt.Errorf("read tcp: i/o timeout"))
	}()

	select {
	case <-downHit:
		cancel()
	case <-time.After(3 * time.Second):
		cancel()
		t.Fatalf("等待触发 down 回调超时")
	}

	if err := <-errCh; !errors.Is(err, context.Canceled) {
		t.Fatalf("取消等待应返回 context.Canceled，实际: %v", err)
	}
	downMu.Lock()
	gotEvents := append([]string(nil), downEvents...)
	downMu.Unlock()
	if len(gotEvents) < 2 || gotEvents[0] != "down" || gotEvents[len(gotEvents)-1] != "cancelled" {
		t.Fatalf("取消断网等待后必须触发 cancelled 清理回调，实际回调序列: %v", gotEvents)
	}
}
