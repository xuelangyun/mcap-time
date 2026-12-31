package netdisk

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/md5"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha1"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"mcap-time/internal/statsdb"
)

// 默认对齐 SiMiYun 8.3.0 桌面客户端身份标识，可通过网盘设置或环境变量覆写
const (
	defaultDesktopClientID     = "d6n6Hy8CtSFEVqNh"
	defaultDesktopClientSecret = "e6yvZuKEBZQe9TdA"
	defaultDesktopAppVersion   = "8.3.0"
	defaultDesktopAppType      = 3
)

// ErrNeedClientSecret 表示服务端要求配置厂商 SDK ClientID/ClientSecret 或改用 AK/SK
var ErrNeedClientSecret = errors.New("需要配置网盘 SDK 的 ClientID / ClientSecret 或改用 AccessKey / SecretKey")

// AccountCredentials 描述直连网盘 v8 REST API 所需的认证与网络路由参数
type AccountCredentials struct {
	Endpoint            string
	ClientUUID          string
	ClientID            string
	ClientSecret        string
	AuthMode            string // "pwd" | "aksk"
	Username            string
	Password            string
	TenantCode          string
	TenantID            int
	AccountType         string
	CountryCode         string
	AccessKey           string
	SecretKey           string
	ProxyHTTP           string
	ProxyHTTPS          string
	NoProxy             string
	HostsMappingEnabled bool
	HostsMappings       []statsdb.NetdiskHostMapping
}

// CloudEntry 描述网盘目录或文件条目
type CloudEntry struct {
	ID       int64  `json:"id"`
	ParentID int64  `json:"parentId"`
	Name     string `json:"name"`
	Path     string `json:"path"`
	IsDir    bool   `json:"isDir"`
	Size     int64  `json:"size"`
	ModTime  int64  `json:"modTime"`
	Hash     string `json:"hash,omitempty"` // 云端文件 MD5 哈希（list-v2 NeedHash=1 返回）
}

// CloudBreadcrumb 描述云端目录导航面包屑段
type CloudBreadcrumb struct {
	ID   int64  `json:"id"`
	Name string `json:"name"`
	Path string `json:"path"`
}

// ListDirResult 描述云端目录浏览响应结构
type ListDirResult struct {
	Space          string            `json:"space"`
	CurrentID      int64             `json:"currentId"`
	CurrentPath    string            `json:"currentPath"`
	WriteErrorCode int               `json:"writeErrorCode,omitempty"`
	HasMore        bool              `json:"hasMore"`
	Total          int               `json:"total"`
	Entries        []CloudEntry      `json:"entries"`
	Breadcrumbs    []CloudBreadcrumb `json:"breadcrumbs,omitempty"`
}

// ResolvePathResult 描述按路径逐级解析云端目录的结果
type ResolvePathResult struct {
	Space       string            `json:"space"`
	DirID       int64             `json:"dirId"`
	DirPath     string            `json:"dirPath"`
	Breadcrumbs []CloudBreadcrumb `json:"breadcrumbs"`
	Target      *CloudEntry       `json:"target,omitempty"`
}

type apiResponse struct {
	Code       int             `json:"Code"`
	RequestID  string          `json:"RequestId"`
	Message    string          `json:"Message"`
	DisplayMsg string          `json:"DisplayMsg"`
	Content    json.RawMessage `json:"Content"`
}

func (r *apiResponse) isOK() bool {
	return r.Code == 200000 || r.Code == 0
}

func (r *apiResponse) errText() string {
	msg := strings.TrimSpace(r.DisplayMsg)
	if msg == "" {
		msg = strings.TrimSpace(r.Message)
	}
	if msg == "" {
		msg = "unknown error"
	}
	return fmt.Sprintf("服务错误 %d: %s", r.Code, msg)
}

type sessionState struct {
	fingerprint  string
	endpoint     string
	basePath     string
	clientUUID   string
	clientID     string
	clientSecret string
	accessKey    string
	secretKey    string
	httpClient   *http.Client
	loggedInAt   time.Time
}

// CloudClient 管理直连网盘 v8.3.0 REST API（用于云端目录浏览、建目录、部门空间自动建子目录与连通性测试）
type CloudClient struct {
	mu          sync.Mutex
	sess        *sessionState
	failedMu    sync.RWMutex
	failedHosts map[string]time.Time // 内网 Hosts 短暂不可达负缓存（key: ip:port），避免脱离内网后重复等待超时
}

// NewCloudClient 创建直连网盘云端 REST 客户端
func NewCloudClient() *CloudClient {
	return &CloudClient{
		failedHosts: make(map[string]time.Time),
	}
}

// Reset 清除缓存的直连会话与内网不可达负缓存（切换账号或修改 Hosts/SDK 凭据后调用）
func (c *CloudClient) Reset() {
	c.mu.Lock()
	c.sess = nil
	c.mu.Unlock()
	c.failedMu.Lock()
	clear(c.failedHosts)
	c.failedMu.Unlock()
}

// TestConnection 主动执行一次带签名的网盘连通性与鉴权测试，返回耗时毫秒
func (c *CloudClient) TestConnection(ctx context.Context, creds AccountCredentials) (int64, error) {
	start := time.Now()
	testClient := NewCloudClient()
	_, err := testClient.ListSpaceDir(ctx, creds, "all", 0, "/", false, "")
	return time.Since(start).Milliseconds(), err
}

func credentialsFingerprint(creds AccountCredentials) string {
	return strings.Join([]string{
		strings.TrimRight(strings.TrimSpace(creds.Endpoint), "/"),
		creds.AuthMode,
		creds.Username,
		creds.TenantCode,
		strconv.Itoa(creds.TenantID),
		creds.AccessKey,
		creds.ClientUUID,
		creds.ClientID,
		creds.ProxyHTTP,
		creds.ProxyHTTPS,
		strconv.FormatBool(creds.HostsMappingEnabled),
		encodeHostsFingerprint(creds.HostsMappings),
	}, "|")
}

func encodeHostsFingerprint(mappings []statsdb.NetdiskHostMapping) string {
	if len(mappings) == 0 {
		return ""
	}
	parts := make([]string, 0, len(mappings))
	for _, m := range mappings {
		ip := strings.TrimSpace(m.IP)
		host := strings.ToLower(strings.TrimSpace(m.Host))
		if ip != "" && host != "" {
			parts = append(parts, ip+"="+host)
		}
	}
	return strings.Join(parts, ",")
}

const (
	cloudHostsDialTimeout       = 2500 * time.Millisecond
	cloudHostsFailureCacheTTL   = 30 * time.Second
)

func buildCloudHTTPClient(proxyHTTP, proxyHTTPS, noProxy string, hostsEnabled bool, mappings []statsdb.NetdiskHostMapping) *http.Client {
	return buildCloudHTTPClientWithCache(proxyHTTP, proxyHTTPS, noProxy, hostsEnabled, mappings, cloudHostsDialTimeout, nil, nil)
}

func buildCloudHTTPClientWithTimeout(proxyHTTP, proxyHTTPS, noProxy string, hostsEnabled bool, mappings []statsdb.NetdiskHostMapping, hostsTimeout time.Duration) *http.Client {
	return buildCloudHTTPClientWithCache(proxyHTTP, proxyHTTPS, noProxy, hostsEnabled, mappings, hostsTimeout, nil, nil)
}

func buildCloudHTTPClientWithCache(
	proxyHTTP, proxyHTTPS, noProxy string,
	hostsEnabled bool,
	mappings []statsdb.NetdiskHostMapping,
	hostsTimeout time.Duration,
	failedMu *sync.RWMutex,
	failedHosts map[string]time.Time,
) *http.Client {
	if hostsTimeout <= 0 {
		hostsTimeout = cloudHostsDialTimeout
	}
	if failedMu == nil || failedHosts == nil {
		failedMu = &sync.RWMutex{}
		failedHosts = make(map[string]time.Time)
	}
	dialer := &net.Dialer{
		Timeout:   10 * time.Second,
		KeepAlive: 30 * time.Second,
	}
	hostMap := make(map[string]string)
	if hostsEnabled {
		for _, m := range mappings {
			ip := strings.TrimSpace(m.IP)
			host := strings.ToLower(strings.TrimSpace(m.Host))
			if ip != "" && host != "" {
				hostMap[host] = ip
			}
		}
	}
	tr := &http.Transport{
		MaxIdleConns:        16,
		IdleConnTimeout:     60 * time.Second,
		TLSHandshakeTimeout: 10 * time.Second,
		Proxy:               nil, // 显式禁用系统代理，绝不走环境变量或操作系统代理
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			if len(hostMap) > 0 {
				host, port, err := net.SplitHostPort(addr)
				if err == nil {
					if ip, ok := hostMap[strings.ToLower(host)]; ok {
						hostAddr := net.JoinHostPort(ip, port)
						skipHosts := false
						failedMu.RLock()
						if until, failed := failedHosts[hostAddr]; failed && time.Now().Before(until) {
							skipHosts = true
						}
						failedMu.RUnlock()

						if !skipHosts {
							// 优先尝试内网 Hosts，不可达时记录 30s 负缓存并自动回退直连 DNS（不走系统代理）
							hCtx, cancel := context.WithTimeout(ctx, hostsTimeout)
							conn, hErr := dialer.DialContext(hCtx, network, hostAddr)
							cancel()
							if hErr == nil {
								return conn, nil
							}
							if ctx.Err() != nil {
								return nil, ctx.Err()
							}
							failedMu.Lock()
							failedHosts[hostAddr] = time.Now().Add(cloudHostsFailureCacheTTL)
							failedMu.Unlock()
						}
					}
				}
			}
			return dialer.DialContext(ctx, network, addr)
		},
	}
	if strings.TrimSpace(proxyHTTP) != "" || strings.TrimSpace(proxyHTTPS) != "" {
		tr.Proxy = func(req *http.Request) (*url.URL, error) {
			host := strings.ToLower(req.URL.Hostname())
			if _, mapped := hostMap[host]; mapped {
				return nil, nil
			}
			if matchesNoProxy(host, noProxy) {
				return nil, nil
			}
			raw := proxyHTTPS
			if req.URL.Scheme == "http" && strings.TrimSpace(proxyHTTP) != "" {
				raw = proxyHTTP
			}
			if strings.TrimSpace(raw) == "" {
				raw = proxyHTTP
			}
			if strings.TrimSpace(raw) == "" {
				return nil, nil
			}
			return url.Parse(strings.TrimSpace(raw))
		}
	}
	return &http.Client{
		Transport: tr,
		Timeout:   15 * time.Second,
	}
}

func (c *CloudClient) ensureSession(ctx context.Context, creds AccountCredentials, forceRelogin bool) (*sessionState, error) {
	creds.Endpoint = strings.TrimRight(strings.TrimSpace(creds.Endpoint), "/")
	if creds.Endpoint == "" {
		return nil, fmt.Errorf("请先在「网盘设置」弹框中配置并登录网盘账号")
	}
	parsedEp, err := url.Parse(creds.Endpoint)
	if err != nil || parsedEp.Scheme == "" || parsedEp.Host == "" {
		return nil, fmt.Errorf("无效的网盘地址 Endpoint: %s", creds.Endpoint)
	}

	if strings.TrimSpace(creds.ClientID) == "" {
		creds.ClientID = strings.TrimSpace(os.Getenv("NETDISK_CLIENT_ID"))
	}
	if strings.TrimSpace(creds.ClientSecret) == "" {
		creds.ClientSecret = strings.TrimSpace(os.Getenv("NETDISK_CLIENT_SECRET"))
	}
	if strings.TrimSpace(creds.ClientID) == "" && strings.TrimSpace(creds.ClientSecret) == "" {
		creds.ClientID = defaultDesktopClientID
		creds.ClientSecret = defaultDesktopClientSecret
	}

	fp := credentialsFingerprint(creds)

	c.mu.Lock()
	if !forceRelogin && c.sess != nil && c.sess.fingerprint == fp && c.sess.accessKey != "" && c.sess.secretKey != "" {
		s := c.sess
		c.mu.Unlock()
		return s, nil
	}
	c.mu.Unlock()

	// 控制面（密码登录与云端目录查询/建目录）统一优先走内网 Hosts（2.5s 不可达自动回退直连 DNS，绝不走系统代理）
	effectiveHosts := creds.HostsMappings
	if len(effectiveHosts) == 0 {
		effectiveHosts = statsdb.DefaultNetdiskHostMappings()
	}
	c.failedMu.Lock()
	if c.failedHosts == nil {
		c.failedHosts = make(map[string]time.Time)
	}
	failedMap := c.failedHosts
	c.failedMu.Unlock()

	hc := buildCloudHTTPClientWithCache(
		creds.ProxyHTTP,
		creds.ProxyHTTPS,
		creds.NoProxy,
		len(effectiveHosts) > 0,
		effectiveHosts,
		cloudHostsDialTimeout,
		&c.failedMu,
		failedMap,
	)
	sess := &sessionState{
		fingerprint:  fp,
		endpoint:     creds.Endpoint,
		basePath:     strings.TrimRight(parsedEp.Path, "/"),
		clientUUID:   creds.ClientUUID,
		clientID:     creds.ClientID,
		clientSecret: creds.ClientSecret,
		httpClient:   hc,
	}

	if creds.AuthMode == "aksk" || (creds.AccessKey != "" && creds.SecretKey != "" && creds.Password == "") {
		if creds.AccessKey == "" || creds.SecretKey == "" {
			return nil, fmt.Errorf("AK/SK 模式需要提供 AccessKey 和 SecretKey")
		}
		sess.accessKey = creds.AccessKey
		sess.secretKey = creds.SecretKey
		sess.loggedInAt = time.Now()
	} else {
		if creds.Username == "" || creds.Password == "" {
			return nil, fmt.Errorf("网盘账号缺少用户名或密码，请先在「网盘设置」中保存网盘账号")
		}
		ak, sk, err := loginWithPassword(ctx, sess, creds)
		if err != nil {
			return nil, err
		}
		sess.accessKey = ak
		sess.secretKey = sk
		sess.loggedInAt = time.Now()
	}

	c.mu.Lock()
	c.sess = sess
	c.mu.Unlock()
	return sess, nil
}

func fetchServerPublicKey(ctx context.Context, hc *http.Client, endpoint string) (*rsa.PublicKey, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/open-info/server-key", nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept-Language", "zh-CN")
	resp, err := hc.Do(req)
	if err != nil {
		return nil, fmt.Errorf("请求网盘公钥失败: %w", err)
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1024*1024))
	if err != nil {
		return nil, err
	}
	var env apiResponse
	if err := json.Unmarshal(raw, &env); err != nil {
		return nil, fmt.Errorf("解析公钥响应失败 (HTTP %d): %w", resp.StatusCode, err)
	}
	if !env.isOK() {
		return nil, fmt.Errorf("获取网盘公钥失败: %s", env.errText())
	}
	var keyObj struct {
		Key string `json:"Key"`
	}
	if err := json.Unmarshal(env.Content, &keyObj); err != nil || strings.TrimSpace(keyObj.Key) == "" {
		return nil, fmt.Errorf("网盘公钥内容为空（请检查 Endpoint 是否包含 /v8）")
	}
	block, _ := pem.Decode([]byte(keyObj.Key))
	if block == nil {
		return nil, fmt.Errorf("无效的 PEM 公钥格式")
	}
	pubAny, err := x509.ParsePKIXPublicKey(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("解析 RSA 公钥失败: %w", err)
	}
	pub, ok := pubAny.(*rsa.PublicKey)
	if !ok {
		return nil, fmt.Errorf("网盘公钥不是 RSA 类型")
	}
	return pub, nil
}

func pkcs7Pad(data []byte, blockSize int) []byte {
	padLen := blockSize - (len(data) % blockSize)
	padding := bytes.Repeat([]byte{byte(padLen)}, padLen)
	return append(data, padding...)
}

func pkcs7Unpad(data []byte, blockSize int) ([]byte, error) {
	if len(data) == 0 || len(data)%blockSize != 0 {
		return nil, fmt.Errorf("invalid padded length")
	}
	padLen := int(data[len(data)-1])
	if padLen == 0 || padLen > blockSize || padLen > len(data) {
		return nil, fmt.Errorf("invalid pkcs7 padding")
	}
	for i := len(data) - padLen; i < len(data); i++ {
		if int(data[i]) != padLen {
			return nil, fmt.Errorf("invalid pkcs7 padding byte")
		}
	}
	return data[:len(data)-padLen], nil
}

func aesCBCEncrypt(key, iv, plain []byte) ([]byte, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	padded := pkcs7Pad(plain, block.BlockSize())
	out := make([]byte, len(padded))
	cipher.NewCBCEncrypter(block, iv).CryptBlocks(out, padded)
	return out, nil
}

func aesCBCDecrypt(key, iv, ciphertext []byte) ([]byte, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	if len(ciphertext) == 0 || len(ciphertext)%block.BlockSize() != 0 {
		return nil, fmt.Errorf("invalid AES ciphertext length: %d", len(ciphertext))
	}
	out := make([]byte, len(ciphertext))
	cipher.NewCBCDecrypter(block, iv).CryptBlocks(out, ciphertext)
	return pkcs7Unpad(out, block.BlockSize())
}

func loginWithPassword(ctx context.Context, sess *sessionState, creds AccountCredentials) (string, string, error) {
	pub, err := fetchServerPublicKey(ctx, sess.httpClient, sess.endpoint)
	if err != nil {
		return "", "", err
	}

	rawK := make([]byte, 8)
	rawI := make([]byte, 8)
	if _, err := rand.Read(rawK); err != nil {
		return "", "", err
	}
	if _, err := rand.Read(rawI); err != nil {
		return "", "", err
	}
	keyHex := hex.EncodeToString(rawK)
	ivHex := hex.EncodeToString(rawI)

	aesSpecBytes, err := json.Marshal(struct {
		K string `json:"K"`
		I string `json:"I"`
	}{K: keyHex, I: ivHex})
	if err != nil {
		return "", "", err
	}

	rsaCipher, err := rsa.EncryptPKCS1v15(rand.Reader, pub, aesSpecBytes)
	if err != nil {
		return "", "", fmt.Errorf("RSA 加密登录密钥失败: %w", err)
	}
	encData := url.QueryEscape(base64.StdEncoding.EncodeToString(rsaCipher))

	hostName, _ := os.Hostname()
	if strings.TrimSpace(hostName) == "" {
		hostName = "not-set"
	}
	verMac := hmac.New(sha1.New, []byte(sess.clientSecret))
	verMac.Write([]byte(sess.clientUUID))
	verification := hex.EncodeToString(verMac.Sum(nil))

	type devOSInfo struct {
		OSType     string `json:"OSType"`
		OSPlatform string `json:"OSPlatform"`
		OSArch     string `json:"OSArch"`
		OSRelease  string `json:"OSRelease"`
	}
	type loginDevInfo struct {
		Info         devOSInfo `json:"Info"`
		Name         string    `json:"Name"`
		Type         int       `json:"Type"`
		AppId        string    `json:"AppId"`
		Verification string    `json:"Verification"`
	}

	loginInfo := struct {
		U           string       `json:"U"`
		P           string       `json:"P"`
		AccountType string       `json:"AccountType,omitempty"`
		TenantId    int          `json:"TenantId,omitempty"`
		TenantCode  string       `json:"TenantCode,omitempty"`
		CountryCode string       `json:"CountryCode,omitempty"`
		DevInfo     loginDevInfo `json:"DevInfo"`
	}{
		U:           strings.TrimSpace(creds.Username),
		P:           creds.Password,
		AccountType: strings.ToLower(strings.TrimSpace(creds.AccountType)),
		TenantId:    creds.TenantID,
		TenantCode:  strings.TrimSpace(creds.TenantCode),
		CountryCode: strings.TrimSpace(creds.CountryCode),
		DevInfo: loginDevInfo{
			Info: devOSInfo{
				OSType:     runtime.GOOS,
				OSPlatform: runtime.GOOS,
				OSArch:     runtime.GOARCH,
				OSRelease:  "not-set",
			},
			Name:         hostName,
			Type:         3,
			AppId:        sess.clientID,
			Verification: verification,
		},
	}
	infoPlain, err := json.Marshal(loginInfo)
	if err != nil {
		return "", "", err
	}
	infoCipher, err := aesCBCEncrypt([]byte(keyHex), []byte(ivHex), infoPlain)
	if err != nil {
		return "", "", fmt.Errorf("AES 加密登录信息失败: %w", err)
	}
	encInfo := url.QueryEscape(base64.StdEncoding.EncodeToString(infoCipher))

	form := url.Values{}
	form.Set("Data", encData)
	form.Set("Info", encInfo)
	form.Set("RememberMe", "1")
	formBody := form.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, sess.endpoint+"/account/login", strings.NewReader(formBody))
	if err != nil {
		return "", "", err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept-Language", "zh-CN")
	req.Header.Set("S-Cid", sess.clientUUID)
	req.Header.Set("S-Aid", sess.clientID)
	req.Header.Set("S-Date", formatGMT(time.Now()))
	req.Header.Set("S-Ver", fmt.Sprintf("%s:%d", defaultDesktopAppVersion, defaultDesktopAppType))
	req.Header.Set("User-Agent", "netdisk-file-sync/8.3.0")
	if strings.TrimSpace(creds.TenantCode) != "" {
		req.Header.Set("X-Tenant-Code", strings.TrimSpace(creds.TenantCode))
	}
	if creds.TenantID > 0 {
		req.Header.Set("X-Tenant-Id", strconv.Itoa(creds.TenantID))
	}

	resp, err := sess.httpClient.Do(req)
	if err != nil {
		return "", "", fmt.Errorf("请求网盘登录接口失败: %w", err)
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, 2*1024*1024))
	if err != nil {
		return "", "", err
	}
	var env apiResponse
	if err := json.Unmarshal(raw, &env); err != nil {
		return "", "", fmt.Errorf("解析登录响应失败 (HTTP %d): %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	if !env.isOK() {
		if env.Code == 400001 || env.Code == 401001 || strings.Contains(strings.ToLower(env.Message), "client") || strings.Contains(strings.ToLower(env.Message), "sign") {
			return "", "", fmt.Errorf("%s（%w）", env.errText(), ErrNeedClientSecret)
		}
		return "", "", fmt.Errorf("网盘直连登录失败: %s", env.errText())
	}

	var contentObj struct {
		Data string `json:"Data"`
	}
	var b64Cipher string
	if err := json.Unmarshal(env.Content, &contentObj); err == nil && strings.TrimSpace(contentObj.Data) != "" {
		b64Cipher = strings.TrimSpace(contentObj.Data)
	} else {
		var s string
		if err := json.Unmarshal(env.Content, &s); err == nil {
			b64Cipher = strings.TrimSpace(s)
		}
	}
	if b64Cipher == "" {
		return "", "", fmt.Errorf("登录响应缺少加密凭据数据")
	}
	cipherBytes, err := base64.StdEncoding.DecodeString(b64Cipher)
	if err != nil {
		return "", "", fmt.Errorf("解码登录密文失败: %w", err)
	}
	plainBytes, err := aesCBCDecrypt([]byte(keyHex), []byte(ivHex), cipherBytes)
	if err != nil {
		return "", "", fmt.Errorf("解密登录凭据失败: %w", err)
	}

	var tokenPayload struct {
		AccessKey       string `json:"AccessKey"`
		SecretKey       string `json:"SecretKey"`
		NeedPwd         bool   `json:"NeedPwd"`
		PwdChangeReason string `json:"PwdChangeReason"`
		ErrorType       string `json:"ErrorType"`
	}
	if err := json.Unmarshal(bytes.TrimSpace(plainBytes), &tokenPayload); err != nil {
		return "", "", fmt.Errorf("解析登录凭据 JSON 失败: %w", err)
	}
	if tokenPayload.NeedPwd {
		return "", "", fmt.Errorf("账号需先修改密码 (%s)", tokenPayload.PwdChangeReason)
	}
	if tokenPayload.AccessKey == "" || tokenPayload.SecretKey == "" {
		if tokenPayload.ErrorType != "" {
			return "", "", fmt.Errorf("登录被拦截 (%s)", tokenPayload.ErrorType)
		}
		return "", "", fmt.Errorf("登录响应未返回 AccessKey 或 SecretKey")
	}
	return tokenPayload.AccessKey, tokenPayload.SecretKey, nil
}

func formatGMT(t time.Time) string {
	return t.UTC().Format("Mon, 02 Jan 2006 15:04:05 GMT")
}

// signRequest 按 SiMiYun 8.3.0 控制面 HMAC-SHA1 规范对请求头与路径签名
func signRequest(req *http.Request, sess *sessionState, bodyBytes []byte) {
	headers := map[string]string{
		"S-Cid":           sess.clientUUID,
		"S-Aid":           sess.clientID,
		"S-Date":          formatGMT(time.Now()),
		"S-Ver":           fmt.Sprintf("%s:%d", defaultDesktopAppVersion, defaultDesktopAppType),
		"Accept-Language": "zh-CN",
	}
	if len(bodyBytes) > 0 {
		sum := md5.Sum(bodyBytes)
		headers["S-Content-Md5"] = hex.EncodeToString(sum[:])
		req.Header.Set("Content-Type", "application/json")
	}

	sKeys := make([]string, 0, len(headers))
	for k, v := range headers {
		req.Header.Set(k, v)
		if strings.HasPrefix(k, "S-") {
			sKeys = append(sKeys, k)
		}
	}
	sort.Strings(sKeys)

	parts := make([]string, 0, len(sKeys)+2)
	parts = append(parts, strings.ToUpper(req.Method))
	for _, k := range sKeys {
		parts = append(parts, headers[k])
	}

	relPath := req.URL.Path
	if sess.basePath != "" && strings.HasPrefix(relPath, sess.basePath) {
		relPath = relPath[len(sess.basePath):]
	}
	if req.URL.RawQuery != "" {
		relPath = relPath + "?" + req.URL.RawQuery
	}
	parts = append(parts, relPath)

	signText := strings.Join(parts, "$")
	signKey := []byte(sess.secretKey + sess.clientSecret)
	mac := hmac.New(sha1.New, signKey)
	mac.Write([]byte(signText))
	sig := hex.EncodeToString(mac.Sum(nil))

	req.Header.Set("Authorization", sess.accessKey+":"+sig)
	req.Header.Set("User-Agent", "netdisk-file-sync/8.3.0")
}

func (c *CloudClient) doSigned(ctx context.Context, creds AccountCredentials, method, relPath string, query url.Values, body any) (*apiResponse, error) {
	var lastErr error
	for attempt := 0; attempt < 2; attempt++ {
		sess, err := c.ensureSession(ctx, creds, attempt > 0)
		if err != nil {
			return nil, err
		}

		var bodyBytes []byte
		var bodyReader io.Reader
		if body != nil {
			bodyBytes, err = json.Marshal(body)
			if err != nil {
				return nil, err
			}
			bodyReader = bytes.NewReader(bodyBytes)
		}

		fullURL := sess.endpoint + relPath
		if len(query) > 0 {
			fullURL += "?" + query.Encode()
		}

		req, err := http.NewRequestWithContext(ctx, method, fullURL, bodyReader)
		if err != nil {
			return nil, err
		}
		signRequest(req, sess, bodyBytes)

		resp, err := sess.httpClient.Do(req)
		if err != nil {
			return nil, fmt.Errorf("请求网盘接口失败 (%s): %w", relPath, err)
		}
		raw, readErr := io.ReadAll(io.LimitReader(resp.Body, 8*1024*1024))
		resp.Body.Close()
		if readErr != nil {
			return nil, readErr
		}

		var env apiResponse
		if err := json.Unmarshal(raw, &env); err != nil {
			if resp.StatusCode == http.StatusNotFound {
				return nil, fmt.Errorf("HTTP 404: 当前网盘服务端未启用该接口 (%s)", relPath)
			}
			return nil, fmt.Errorf("解析网盘响应失败 (HTTP %d): %s", resp.StatusCode, strings.TrimSpace(string(raw)))
		}

		if !env.isOK() && attempt == 0 && creds.AuthMode != "aksk" && (resp.StatusCode == http.StatusUnauthorized || (env.Code >= 401000 && env.Code < 402000)) {
			lastErr = fmt.Errorf("%s", env.errText())
			continue
		}
		if !env.isOK() {
			if (env.Code >= 401000 && env.Code < 402000) || strings.Contains(strings.ToLower(env.Message), "sign") {
				return &env, fmt.Errorf("%s（%w）", env.errText(), ErrNeedClientSecret)
			}
			return &env, fmt.Errorf("%s", env.errText())
		}
		return &env, nil
	}
	return nil, lastErr
}

// ListSpaceDir 浏览网盘个人/部门/群组/共享空间下的目录或文件列表
func (c *CloudClient) ListSpaceDir(ctx context.Context, creds AccountCredentials, space string, parentID int64, currentPath string, includeFiles bool, keyword string) (*ListDirResult, error) {
	space = normalizeSpace(space)
	if parentID < 0 {
		parentID = 0
	}
	currentPath = CleanCloudPath(currentPath)

	const pageSize = 100
	var allEntries []CloudEntry
	hasMore := false
	writeErrCode := 0

	relEndpoint := "/file/folder-list"
	defaultIsDir := true
	if parentID == 0 {
		switch space {
		case "org":
			relEndpoint = "/file/org-list"
		case "group":
			relEndpoint = "/file/group-list"
		case "shared":
			relEndpoint = "/file/shared-list"
		default:
			if includeFiles {
				relEndpoint = "/file/list-v2"
				defaultIsDir = false
			}
		}
	} else if includeFiles {
		relEndpoint = "/file/list-v2"
		defaultIsDir = false
	}

	buildListQuery := func(endpoint string, offset int) url.Values {
		q := url.Values{}
		q.Set("FileId", strconv.FormatInt(parentID, 10))
		q.Set("Offset", strconv.Itoa(offset))
		q.Set("Limit", strconv.Itoa(pageSize))
		switch endpoint {
		case "/file/list-v2":
			q.Set("Sort", "0")
			q.Set("Order", "0")
			q.Set("OrderFileId", "0")
			q.Set("NeedHash", "1")
		case "/file/list":
			q.Set("Sort", "0")
			q.Set("Order", "-1")
		default:
			q.Set("Sort", "0")
			q.Set("Order", "0")
		}
		return q
	}

	for offset := 0; offset < 1000; offset += pageSize {
		q := buildListQuery(relEndpoint, offset)
		env, err := c.doSigned(ctx, creds, http.MethodGet, relEndpoint, q, nil)
		if err != nil {
			if offset == 0 && relEndpoint == "/file/list-v2" && (strings.Contains(err.Error(), "400001") || strings.Contains(err.Error(), "HTTP 404")) {
				relEndpoint = "/file/list"
				q = buildListQuery(relEndpoint, offset)
				env, err = c.doSigned(ctx, creds, http.MethodGet, relEndpoint, q, nil)
			}
			if err != nil {
				if offset == 0 && parentID == 0 && space != "all" && strings.Contains(err.Error(), "HTTP 404") {
					break
				}
				return nil, err
			}
		}

		batch, totalHint, wCode, err := parseListContent(env.Content, parentID, currentPath, defaultIsDir)
		if err != nil {
			return nil, err
		}
		if offset == 0 {
			writeErrCode = wCode
		}
		allEntries = append(allEntries, batch...)
		if len(batch) < pageSize || (totalHint > 0 && len(allEntries) >= totalHint) {
			hasMore = false
			break
		}
		hasMore = true
	}

	kw := strings.ToLower(strings.TrimSpace(keyword))
	filtered := make([]CloudEntry, 0, len(allEntries))
	for _, e := range allEntries {
		if !e.IsDir && !includeFiles {
			continue
		}
		if kw != "" && !strings.Contains(strings.ToLower(e.Name), kw) {
			continue
		}
		filtered = append(filtered, e)
	}

	sort.Slice(filtered, func(i, j int) bool {
		if filtered[i].IsDir != filtered[j].IsDir {
			return filtered[i].IsDir
		}
		return strings.ToLower(filtered[i].Name) < strings.ToLower(filtered[j].Name)
	})

	return &ListDirResult{
		Space:          space,
		CurrentID:      parentID,
		CurrentPath:    currentPath,
		WriteErrorCode: writeErrCode,
		HasMore:        hasMore,
		Total:          len(filtered),
		Entries:        filtered,
	}, nil
}

type mkdirPayload struct {
	ParentFileID int64  `json:"ParentFileId"`
	FileName     string `json:"FileName"`
	AutoRename   bool   `json:"AutoRename"`
}

// Mkdir 在指定云端父目录下新建文件夹（POST /v8/file/create-folder）
func (c *CloudClient) Mkdir(ctx context.Context, creds AccountCredentials, parentID int64, currentPath, folderName string) (*CloudEntry, error) {
	folderName = strings.TrimSpace(folderName)
	if folderName == "" || folderName == "." || folderName == ".." || strings.ContainsAny(folderName, `/\:*?"<>|`) {
		return nil, fmt.Errorf("无效的云端文件夹名称")
	}
	if parentID < 0 {
		parentID = 0
	}

	env, err := c.doSigned(ctx, creds, http.MethodPost, "/file/create-folder", nil, mkdirPayload{
		ParentFileID: parentID,
		FileName:     folderName,
		AutoRename:   false,
	})
	if err != nil {
		return nil, err
	}

	var rawMap map[string]any
	_ = json.Unmarshal(env.Content, &rawMap)
	newID := extractInt64(rawMap, "FileId", "FileID", "FileIdStr", "Id", "id")
	name := extractString(rawMap, "FileName", "Name", "name")
	if metaAny, ok := rawMap["Metadata"]; ok {
		if metaMap, ok := metaAny.(map[string]any); ok {
			if newID <= 0 {
				newID = extractInt64(metaMap, "FileId", "FileID", "FileIdStr", "Id", "id")
			}
			if name == "" {
				name = extractString(metaMap, "FileName", "Name", "name")
			}
		}
	}
	if name == "" {
		name = folderName
	}
	fullPath := joinCloudPath(CleanCloudPath(currentPath), name)
	return &CloudEntry{
		ID:       newID,
		ParentID: parentID,
		Name:     name,
		Path:     fullPath,
		IsDir:    true,
		ModTime:  time.Now().Unix(),
	}, nil
}

// EnsureSubdir 逐级确保云端父目录下的子目录存在，并返回最终子目录精确 FileId（防止部门空间回落至个人空间）
func (c *CloudClient) EnsureSubdir(ctx context.Context, creds AccountCredentials, space string, parentID int64, parentPath, relSubdir string) (*CloudEntry, error) {
	if parentID <= 0 {
		return nil, fmt.Errorf("缺少有效的云端父目录 ID")
	}
	space = normalizeSpace(space)
	curID := parentID
	curPath := CleanCloudPath(parentPath)

	rawParts := strings.Split(strings.ReplaceAll(strings.TrimSpace(relSubdir), "\\", "/"), "/")
	parts := make([]string, 0, len(rawParts))
	for _, seg := range rawParts {
		seg = strings.TrimSpace(seg)
		if seg == "" || seg == "." {
			continue
		}
		if seg == ".." || strings.ContainsAny(seg, `/\:*?"<>|`) {
			return nil, fmt.Errorf("无效的云端目标子目录名: %s", seg)
		}
		parts = append(parts, seg)
	}
	if len(parts) == 0 {
		return &CloudEntry{
			ID:    curID,
			Name:  pathBase(curPath),
			Path:  curPath,
			IsDir: true,
		}, nil
	}

	var lastEntry *CloudEntry
	for _, seg := range parts {
		listRes, err := c.ListSpaceDir(ctx, creds, space, curID, curPath, false, "")
		if err != nil {
			return nil, fmt.Errorf("查询云端目录 #%d 失败: %w", curID, err)
		}
		var found *CloudEntry
		for i := range listRes.Entries {
			e := listRes.Entries[i]
			if e.IsDir && e.Name == seg {
				found = &e
				break
			}
		}
		if found == nil {
			for i := range listRes.Entries {
				e := listRes.Entries[i]
				if e.IsDir && strings.EqualFold(e.Name, seg) {
					found = &e
					break
				}
			}
		}
		if found != nil {
			curID = found.ID
			curPath = joinCloudPath(curPath, found.Name)
			lastEntry = &CloudEntry{
				ID:       found.ID,
				ParentID: found.ParentID,
				Name:     found.Name,
				Path:     curPath,
				IsDir:    true,
				ModTime:  found.ModTime,
			}
			continue
		}

		created, mkErr := c.Mkdir(ctx, creds, curID, curPath, seg)
		if mkErr != nil || created == nil || created.ID <= 0 {
			if retryList, rErr := c.ListSpaceDir(ctx, creds, space, curID, curPath, false, ""); rErr == nil {
				for i := range retryList.Entries {
					e := retryList.Entries[i]
					if e.IsDir && (e.Name == seg || strings.EqualFold(e.Name, seg)) {
						created = &CloudEntry{
							ID:       e.ID,
							ParentID: curID,
							Name:     e.Name,
							Path:     joinCloudPath(curPath, e.Name),
							IsDir:    true,
							ModTime:  e.ModTime,
						}
						mkErr = nil
						break
					}
				}
			}
		}
		if mkErr != nil {
			return nil, fmt.Errorf("在云端目录 #%d 下创建子目录「%s」失败: %w", curID, seg, mkErr)
		}
		if created == nil || created.ID <= 0 {
			return nil, fmt.Errorf("创建子目录「%s」后未返回有效的云端目录 ID", seg)
		}
		curID = created.ID
		curPath = created.Path
		lastEntry = created
	}
	return lastEntry, nil
}

// ResolvePath 按路径逐级定位云端目录或文件，自动尝试各空间
func (c *CloudClient) ResolvePath(ctx context.Context, creds AccountCredentials, preferredSpace, rawPath string) (*ResolvePathResult, error) {
	cleaned := CleanCloudPath(rawPath)
	sp := normalizeSpace(preferredSpace)
	if cleaned == "/" {
		return &ResolvePathResult{
			Space:       sp,
			DirID:       0,
			DirPath:     "/",
			Breadcrumbs: []CloudBreadcrumb{{ID: 0, Name: spaceRootLabel(sp), Path: "/"}},
		}, nil
	}

	parts := make([]string, 0)
	for _, seg := range strings.Split(strings.Trim(cleaned, "/"), "/") {
		seg = strings.TrimSpace(seg)
		if seg != "" {
			parts = append(parts, seg)
		}
	}
	if len(parts) == 0 {
		return &ResolvePathResult{
			Space:       sp,
			DirID:       0,
			DirPath:     "/",
			Breadcrumbs: []CloudBreadcrumb{{ID: 0, Name: spaceRootLabel(sp), Path: "/"}},
		}, nil
	}

	spaces := []string{sp}
	for _, candidate := range []string{"all", "org", "group", "shared"} {
		exists := false
		for _, s := range spaces {
			if s == candidate {
				exists = true
				break
			}
		}
		if !exists {
			spaces = append(spaces, candidate)
		}
	}

	var lastErr error
	for _, trySpace := range spaces {
		curID := int64(0)
		curPath := "/"
		crumbs := []CloudBreadcrumb{{ID: 0, Name: spaceRootLabel(trySpace), Path: "/"}}
		var matchedTarget *CloudEntry
		okAll := true

		for idx, seg := range parts {
			isLast := idx == len(parts)-1
			listRes, err := c.ListSpaceDir(ctx, creds, trySpace, curID, curPath, isLast, "")
			if err != nil {
				lastErr = err
				okAll = false
				break
			}
			var match *CloudEntry
			for i := range listRes.Entries {
				if listRes.Entries[i].Name == seg {
					e := listRes.Entries[i]
					match = &e
					break
				}
			}
			if match == nil {
				for i := range listRes.Entries {
					if strings.EqualFold(listRes.Entries[i].Name, seg) {
						e := listRes.Entries[i]
						match = &e
						break
					}
				}
			}
			if match == nil {
				okAll = false
				break
			}
			if match.IsDir {
				curID = match.ID
				curPath = joinCloudPath(curPath, match.Name)
				crumbs = append(crumbs, CloudBreadcrumb{ID: match.ID, Name: match.Name, Path: curPath})
				if isLast {
					matchedTarget = match
				}
			} else if isLast {
				matchedTarget = match
			} else {
				okAll = false
				break
			}
		}
		if okAll {
			return &ResolvePathResult{
				Space:       trySpace,
				DirID:       curID,
				DirPath:     curPath,
				Breadcrumbs: crumbs,
				Target:      matchedTarget,
			}, nil
		}
	}
	if lastErr != nil {
		return nil, lastErr
	}
	return nil, fmt.Errorf("未在云端找到路径: %s", cleaned)
}

func spaceRootLabel(space string) string {
	switch normalizeSpace(space) {
	case "org":
		return "部门空间"
	case "group":
		return "群组空间"
	case "shared":
		return "共享空间"
	default:
		return "个人空间"
	}
}

func normalizeSpace(s string) string {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "org", "department":
		return "org"
	case "group":
		return "group"
	case "shared", "share":
		return "shared"
	default:
		return "all"
	}
}

func pathBase(p string) string {
	p = strings.TrimRight(CleanCloudPath(p), "/")
	if idx := strings.LastIndex(p, "/"); idx >= 0 && idx+1 < len(p) {
		return p[idx+1:]
	}
	return p
}

func parseListContent(raw json.RawMessage, parentID int64, parentPath string, defaultIsDir bool) ([]CloudEntry, int, int, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return []CloudEntry{}, 0, 0, nil
	}

	var rawItems []map[string]any
	totalHint := 0
	writeErrCode := 0

	if trimmed[0] == '[' {
		if err := json.Unmarshal(trimmed, &rawItems); err != nil {
			return nil, 0, 0, fmt.Errorf("解析目录数组失败: %w", err)
		}
	} else {
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(trimmed, &obj); err != nil {
			return nil, 0, 0, fmt.Errorf("解析目录响应对象失败: %w", err)
		}
		if v, ok := obj["CurrentFolderWriteErrorCode"]; ok {
			_ = json.Unmarshal(v, &writeErrCode)
		}
		for _, k := range []string{"Total", "TotalCount", "Count", "total"} {
			if v, ok := obj[k]; ok {
				var n int
				if json.Unmarshal(v, &n) == nil && n > 0 {
					totalHint = n
					break
				}
			}
		}
		for _, k := range []string{"List", "FileList", "Items", "Files", "Data", "list", "items", "files"} {
			if v, ok := obj[k]; ok && len(bytes.TrimSpace(v)) > 0 && !bytes.Equal(bytes.TrimSpace(v), []byte("null")) {
				if err := json.Unmarshal(v, &rawItems); err == nil {
					break
				}
			}
		}
	}

	entries := make([]CloudEntry, 0, len(rawItems))
	for _, m := range rawItems {
		id := extractInt64(m, "FileId", "FileID", "Id", "id")
		name := extractString(m, "FileName", "OrgName", "GroupName", "Name", "name")
		if name == "" {
			continue
		}
		isDir := detectIsDir(m, defaultIsDir)
		size := extractInt64(m, "FileSize", "Size", "size")
		modTime := extractInt64(m, "LastModifyTime", "ModifyTime", "UpdatedAt", "UpdateTime", "Mtime", "CreateTime")
		pID := extractInt64(m, "ParentId", "ParentFileId", "ParentID")
		if pID == 0 {
			pID = parentID
		}
		entryPath := extractString(m, "FullPath", "FilePath", "Path", "path")
		if entryPath == "" {
			entryPath = joinCloudPath(parentPath, name)
		} else {
			entryPath = CleanCloudPath(entryPath)
		}
		fileHash := strings.ToLower(extractString(m, "Hash", "FileHash", "Md5", "MD5", "hash"))
		entries = append(entries, CloudEntry{
			ID:       id,
			ParentID: pID,
			Name:     name,
			Path:     entryPath,
			IsDir:    isDir,
			Size:     size,
			ModTime:  modTime,
			Hash:     fileHash,
		})
	}
	return entries, totalHint, writeErrCode, nil
}

func detectIsDir(m map[string]any, defaultIsDir bool) bool {
	for _, k := range []string{"IsDir", "IsFolder", "isDir", "isFolder"} {
		if v, ok := m[k]; ok {
			switch tv := v.(type) {
			case bool:
				return tv
			case float64:
				return tv != 0
			case string:
				return tv == "true" || tv == "1"
			}
		}
	}
	for _, k := range []string{"FileType", "Type", "fileType", "type"} {
		if v, ok := m[k]; ok {
			switch tv := v.(type) {
			case float64:
				return int(tv) != 0
			case string:
				low := strings.ToLower(strings.TrimSpace(tv))
				if low == "0" || low == "file" {
					return false
				}
				return low == "1" || low == "dir" || low == "folder" || low == "directory" || defaultIsDir
			}
		}
	}
	return defaultIsDir
}

func extractInt64(m map[string]any, keys ...string) int64 {
	for _, k := range keys {
		if v, ok := m[k]; ok && v != nil {
			switch tv := v.(type) {
			case float64:
				return int64(tv)
			case int64:
				return tv
			case string:
				if n, err := strconv.ParseInt(strings.TrimSpace(tv), 10, 64); err == nil {
					return n
				}
			}
		}
	}
	return 0
}

func extractString(m map[string]any, keys ...string) string {
	for _, k := range keys {
		if v, ok := m[k]; ok && v != nil {
			if s, ok := v.(string); ok && strings.TrimSpace(s) != "" {
				return strings.TrimSpace(s)
			}
		}
	}
	return ""
}

// CleanCloudPath 规范化云端路径（剥离「/全部文件」显示前缀，统一正斜杠）
func CleanCloudPath(p string) string {
	p = strings.TrimSpace(strings.ReplaceAll(p, "\\", "/"))
	if p == "" || p == "/" {
		return "/"
	}
	if p == "/全部文件" {
		return "/"
	}
	if strings.HasPrefix(p, "/全部文件/") {
		p = strings.TrimPrefix(p, "/全部文件")
	}
	if !strings.HasPrefix(p, "/") {
		p = "/" + p
	}
	p = strings.TrimRight(p, "/")
	if p == "" {
		return "/"
	}
	return p
}

func joinCloudPath(base, name string) string {
	base = CleanCloudPath(base)
	name = strings.Trim(name, "/")
	if base == "/" {
		return "/" + name
	}
	return base + "/" + name
}
