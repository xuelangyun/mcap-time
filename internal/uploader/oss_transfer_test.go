package uploader

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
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
