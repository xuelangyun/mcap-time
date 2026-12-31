package netdisk

import (
	"bufio"
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"mcap-time/internal/statsdb"
)

type dnsCacheEntry struct {
	ip        string
	expiresAt time.Time
}

const (
	defaultLoginHostsDialTimeout = 2500 * time.Millisecond
	loginHostsFailureCacheTTL    = 30 * time.Second
)

// UploadRouteProxy 是内嵌在 mcap-time 中的本机回环 HTTP/CONNECT 路由代理
// 让 file-sync 守护进程通过本代理出网，从而实现公网 DNS（绕过系统 hosts）与内网 Hosts 秒级热切换
type UploadRouteProxy struct {
	ln     net.Listener
	srv    *http.Server
	addr   string
	dialer *net.Dialer

	mu               sync.RWMutex
	mode             string // "public" | "hosts"
	hostMap          map[string]string
	loginHosts       map[string]int       // 登录期间优先走内网 Hosts（不可达自动回退公网）的域名引用计数
	failedHosts      map[string]time.Time // 内网 Hosts 短暂不可达负缓存（key: ip:port），避免外网登录多连接重复等超时
	hostsDialTimeout time.Duration        // 登录优先走 Hosts 时的短建连超时（默认 2.5s）
	upstreamHTTP     string
	upstreamHTTPS    string
	noProxy          string
	upstreamUser     string
	upstreamPass     string

	dnsMu    sync.Mutex
	dnsCache map[string]dnsCacheEntry
	dnsAddrs []string
}

// NewUploadRouteProxy 在 127.0.0.1 随机空闲端口启动本地路由代理
func NewUploadRouteProxy(ctx context.Context, mode string, mappings []statsdb.NetdiskHostMapping) (*UploadRouteProxy, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	p := &UploadRouteProxy{
		ln:   ln,
		addr: ln.Addr().String(),
		dialer: &net.Dialer{
			Timeout:   15 * time.Second,
			KeepAlive: 30 * time.Second,
		},
		hostMap:          make(map[string]string),
		loginHosts:       make(map[string]int),
		failedHosts:      make(map[string]time.Time),
		hostsDialTimeout: defaultLoginHostsDialTimeout,
		dnsCache:         make(map[string]dnsCacheEntry),
		dnsAddrs:         []string{"223.5.5.5:53", "119.29.29.29:53", "114.114.114.114:53", "8.8.8.8:53"},
	}
	p.UpdateRouting(mode, mappings)

	p.srv = &http.Server{
		Handler:           p,
		ReadHeaderTimeout: 15 * time.Second,
	}

	go func() {
		if err := p.srv.Serve(ln); err != nil && err != http.ErrServerClosed {
			log.Printf("[netdisk-route-proxy] 已停止: %v", err)
		}
	}()

	if ctx != nil {
		go func() {
			<-ctx.Done()
			_ = p.Close()
		}()
	}
	return p, nil
}

// ProxyURL 返回供守护进程 NetworkProxy 使用的本地代理地址
func (p *UploadRouteProxy) ProxyURL() string {
	if p == nil || p.addr == "" {
		return ""
	}
	return "http://" + p.addr
}

// Close 优雅关闭本机路由代理
func (p *UploadRouteProxy) Close() error {
	if p == nil || p.srv == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return p.srv.Shutdown(ctx)
}

// UpdateRouting 原子切换路由模式（public/hosts）与内网 Hosts 映射表
func (p *UploadRouteProxy) UpdateRouting(mode string, mappings []statsdb.NetdiskHostMapping) {
	if p == nil {
		return
	}
	normMode := "public"
	if strings.EqualFold(strings.TrimSpace(mode), "hosts") {
		normMode = "hosts"
	}
	hm := make(map[string]string, len(mappings))
	for _, m := range mappings {
		ip := strings.TrimSpace(m.IP)
		host := strings.ToLower(strings.TrimSpace(m.Host))
		if ip != "" && host != "" {
			hm[host] = ip
		}
	}
	p.mu.Lock()
	p.mode = normMode
	p.hostMap = hm
	clear(p.failedHosts)
	p.mu.Unlock()
}

// SetUpstreamProxy 设置公网模式下可选的级联上游 HTTP/HTTPS 代理
func (p *UploadRouteProxy) SetUpstreamProxy(httpProxy, httpsProxy, noProxy, user, pass string) {
	if p == nil {
		return
	}
	selfURL := p.ProxyURL()
	if strings.TrimSpace(httpProxy) == selfURL {
		httpProxy = ""
	}
	if strings.TrimSpace(httpsProxy) == selfURL {
		httpsProxy = ""
	}
	p.mu.Lock()
	p.upstreamHTTP = strings.TrimSpace(httpProxy)
	p.upstreamHTTPS = strings.TrimSpace(httpsProxy)
	p.noProxy = strings.TrimSpace(noProxy)
	p.upstreamUser = strings.TrimSpace(user)
	p.upstreamPass = pass
	p.mu.Unlock()
}

// Mode 返回当前生效的路由模式（public | hosts）
func (p *UploadRouteProxy) Mode() string {
	if p == nil {
		return "public"
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.mode
}

// BeginPreferHostsForEndpoint 在网盘登录初始化期间为 Endpoint 域名开启「优先走内网 Hosts，不可达自动回退公网」策略。
// 不修改整体上传路由模式（不影响 oss.simiyun.cn 等数据面 1G/2G 分流），并发登录通过引用计数安全隔离。
func (p *UploadRouteProxy) BeginPreferHostsForEndpoint(endpoint string, mappings []statsdb.NetdiskHostMapping) func() {
	if p == nil {
		return func() {}
	}
	host := extractEndpointHostname(endpoint)
	if host == "" {
		return func() {}
	}
	if len(mappings) == 0 {
		mappings = statsdb.DefaultNetdiskHostMappings()
	}

	p.mu.Lock()
	if p.loginHosts == nil {
		p.loginHosts = make(map[string]int)
	}
	if len(mappings) > 0 {
		hm := make(map[string]string, len(mappings))
		for _, m := range mappings {
			ip := strings.TrimSpace(m.IP)
			h := strings.ToLower(strings.TrimSpace(m.Host))
			if ip != "" && h != "" {
				hm[h] = ip
			}
		}
		if len(hm) > 0 {
			p.hostMap = hm
		}
	}
	p.loginHosts[host]++
	p.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			p.mu.Lock()
			if cur := p.loginHosts[host]; cur <= 1 {
				delete(p.loginHosts, host)
			} else {
				p.loginHosts[host] = cur - 1
			}
			p.mu.Unlock()
		})
	}
}

func extractEndpointHostname(endpoint string) string {
	raw := strings.TrimSpace(endpoint)
	if raw == "" {
		return ""
	}
	if !strings.Contains(raw, "://") {
		raw = "https://" + raw
	}
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	return strings.ToLower(strings.TrimSpace(u.Hostname()))
}

func (p *UploadRouteProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodConnect {
		p.handleConnect(w, r)
		return
	}
	p.handleHTTPForward(w, r)
}

func (p *UploadRouteProxy) handleConnect(w http.ResponseWriter, r *http.Request) {
	targetAddr := strings.TrimSpace(r.Host)
	if targetAddr == "" {
		targetAddr = strings.TrimSpace(r.URL.Host)
	}
	if targetAddr == "" {
		http.Error(w, "missing CONNECT host", http.StatusBadRequest)
		return
	}
	if _, _, err := net.SplitHostPort(targetAddr); err != nil {
		targetAddr = net.JoinHostPort(targetAddr, "443")
	}

	upstreamConn, err := p.dialTarget(r.Context(), targetAddr, true)
	if err != nil {
		log.Printf("[netdisk-route-proxy] CONNECT %s 失败(mode=%s): %v", targetAddr, p.Mode(), err)
		http.Error(w, "connect upstream failed: "+err.Error(), http.StatusBadGateway)
		return
	}

	hj, ok := w.(http.Hijacker)
	if !ok {
		upstreamConn.Close()
		http.Error(w, "hijacking not supported", http.StatusInternalServerError)
		return
	}
	clientConn, clientBuf, err := hj.Hijack()
	if err != nil {
		upstreamConn.Close()
		return
	}

	if _, err := io.WriteString(clientConn, "HTTP/1.1 200 Connection Established\r\n\r\n"); err != nil {
		clientConn.Close()
		upstreamConn.Close()
		return
	}

	if clientBuf != nil && clientBuf.Reader.Buffered() > 0 {
		if _, err := io.CopyN(upstreamConn, clientBuf, int64(clientBuf.Reader.Buffered())); err != nil {
			clientConn.Close()
			upstreamConn.Close()
			return
		}
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		buf := make([]byte, 64*1024)
		_, _ = io.CopyBuffer(upstreamConn, clientConn, buf)
		if cw, ok := upstreamConn.(interface{ CloseWrite() error }); ok {
			_ = cw.CloseWrite()
		}
	}()
	go func() {
		defer wg.Done()
		buf := make([]byte, 64*1024)
		_, _ = io.CopyBuffer(clientConn, upstreamConn, buf)
		if cw, ok := clientConn.(interface{ CloseWrite() error }); ok {
			_ = cw.CloseWrite()
		}
	}()
	wg.Wait()
	_ = clientConn.Close()
	_ = upstreamConn.Close()
}

func (p *UploadRouteProxy) handleHTTPForward(w http.ResponseWriter, r *http.Request) {
	if r.URL == nil || r.URL.Host == "" {
		http.Error(w, "invalid proxy request", http.StatusBadRequest)
		return
	}
	outReq := r.Clone(r.Context())
	outReq.RequestURI = ""
	if outReq.URL.Scheme == "" {
		outReq.URL.Scheme = "http"
	}
	removeHopByHopHeaders(outReq.Header)

	tr := &http.Transport{
		Proxy: nil, // 显式禁用系统代理
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return p.dialTarget(ctx, addr, outReq.URL.Scheme == "https")
		},
		DisableCompression: true,
	}
	defer tr.CloseIdleConnections()

	resp, err := tr.RoundTrip(outReq)
	if err != nil {
		log.Printf("[netdisk-route-proxy] HTTP 转发 %s 失败(mode=%s): %v", outReq.URL.Host, p.Mode(), err)
		http.Error(w, "proxy forward failed: "+err.Error(), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	removeHopByHopHeaders(resp.Header)
	for k, vals := range resp.Header {
		for _, v := range vals {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	buf := make([]byte, 64*1024)
	_, _ = io.CopyBuffer(w, resp.Body, buf)
}

func (p *UploadRouteProxy) dialTarget(ctx context.Context, targetAddr string, isHTTPS bool) (net.Conn, error) {
	host, port, err := net.SplitHostPort(targetAddr)
	if err != nil {
		return nil, err
	}
	lowHost := strings.ToLower(strings.TrimSpace(host))

	p.mu.RLock()
	mode := p.mode
	mappedIP, hasMapping := p.hostMap[lowHost]
	preferHosts := p.loginHosts[lowHost] > 0
	hostsTimeout := p.hostsDialTimeout
	upHTTP := p.upstreamHTTP
	upHTTPS := p.upstreamHTTPS
	noProxy := p.noProxy
	upUser := p.upstreamUser
	upPass := p.upstreamPass
	p.mu.RUnlock()

	if hostsTimeout <= 0 {
		hostsTimeout = defaultLoginHostsDialTimeout
	}

	// 网盘登录期间对 Endpoint 域名优先尝试内网 Hosts（短超时防脱离内网卡死，不可达自动回退公网；
	// 若同一内网 ip:port 刚探测失败，30s 负缓存内直接走公网避免多连接重复等待）
	if preferHosts && hasMapping && mappedIP != "" {
		hostAddr := net.JoinHostPort(mappedIP, port)
		skipHosts := false
		p.mu.RLock()
		if until, failed := p.failedHosts[hostAddr]; failed && time.Now().Before(until) {
			skipHosts = true
		}
		p.mu.RUnlock()

		if !skipHosts {
			hCtx, cancel := context.WithTimeout(ctx, hostsTimeout)
			conn, hErr := p.dialer.DialContext(hCtx, "tcp", hostAddr)
			cancel()
			if hErr == nil {
				return conn, nil
			}
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			p.mu.Lock()
			if p.failedHosts == nil {
				p.failedHosts = make(map[string]time.Time)
			}
			p.failedHosts[hostAddr] = time.Now().Add(loginHostsFailureCacheTTL)
			p.mu.Unlock()
			log.Printf("[netdisk-route-proxy] 登录优先走内网 Hosts(%s -> %s) 不可达，30s 内自动回退公网: %v", lowHost, hostAddr, hErr)
		}
		return p.dialPublicTarget(ctx, host, lowHost, port, targetAddr, isHTTPS, hasMapping, upHTTP, upHTTPS, noProxy, upUser, upPass)
	}

	if mode == "hosts" && hasMapping && mappedIP != "" {
		return p.dialer.DialContext(ctx, "tcp", net.JoinHostPort(mappedIP, port))
	}

	if mode == "public" {
		return p.dialPublicTarget(ctx, host, lowHost, port, targetAddr, isHTTPS, hasMapping, upHTTP, upHTTPS, noProxy, upUser, upPass)
	}

	return p.dialer.DialContext(ctx, "tcp", targetAddr)
}

func (p *UploadRouteProxy) dialPublicTarget(
	ctx context.Context,
	host, lowHost, port, targetAddr string,
	isHTTPS, hasMapping bool,
	upHTTP, upHTTPS, noProxy, upUser, upPass string,
) (net.Conn, error) {
	upRaw := upHTTPS
	if !isHTTPS && upHTTP != "" {
		upRaw = upHTTP
	}
	if upRaw == "" {
		upRaw = upHTTP
	}
	if upRaw != "" && !matchesNoProxy(lowHost, noProxy) {
		return p.dialViaUpstreamProxy(ctx, upRaw, upUser, upPass, targetAddr)
	}

	if hasMapping && net.ParseIP(host) == nil {
		if pubIP, ok := p.resolvePublicDNS(ctx, lowHost); ok && pubIP != "" {
			pubAddr := net.JoinHostPort(pubIP, port)
			conn, dErr := p.dialer.DialContext(ctx, "tcp", pubAddr)
			if dErr == nil {
				return conn, nil
			}
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			log.Printf("[netdisk-route-proxy] 公网 DNS 地址(%s -> %s) 建连失败，回退系统直连解析: %v", lowHost, pubAddr, dErr)
		}
	}

	return p.dialer.DialContext(ctx, "tcp", targetAddr)
}

func (p *UploadRouteProxy) dialViaUpstreamProxy(ctx context.Context, proxyRaw, user, pass, targetAddr string) (net.Conn, error) {
	u, err := url.Parse(proxyRaw)
	if err != nil || u.Host == "" {
		return p.dialer.DialContext(ctx, "tcp", targetAddr)
	}
	proxyAddr := u.Host
	if _, _, err := net.SplitHostPort(proxyAddr); err != nil {
		if u.Scheme == "https" {
			proxyAddr = net.JoinHostPort(proxyAddr, "443")
		} else {
			proxyAddr = net.JoinHostPort(proxyAddr, "80")
		}
	}
	conn, err := p.dialer.DialContext(ctx, "tcp", proxyAddr)
	if err != nil {
		return nil, err
	}
	var sb strings.Builder
	sb.WriteString("CONNECT ")
	sb.WriteString(targetAddr)
	sb.WriteString(" HTTP/1.1\r\nHost: ")
	sb.WriteString(targetAddr)
	sb.WriteString("\r\n")
	if user == "" && u.User != nil {
		user = u.User.Username()
		pass, _ = u.User.Password()
	}
	if user != "" {
		cred := base64.StdEncoding.EncodeToString([]byte(user + ":" + pass))
		sb.WriteString("Proxy-Authorization: Basic ")
		sb.WriteString(cred)
		sb.WriteString("\r\n")
	}
	sb.WriteString("\r\n")

	if _, err := io.WriteString(conn, sb.String()); err != nil {
		conn.Close()
		return nil, err
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodConnect})
	if err != nil {
		conn.Close()
		return nil, err
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		conn.Close()
		return nil, fmt.Errorf("upstream proxy CONNECT failed: %s", resp.Status)
	}
	return conn, nil
}

func (p *UploadRouteProxy) resolvePublicDNS(ctx context.Context, host string) (string, bool) {
	now := time.Now()
	p.dnsMu.Lock()
	if e, ok := p.dnsCache[host]; ok && now.Before(e.expiresAt) {
		p.dnsMu.Unlock()
		return e.ip, true
	}
	dnsServers := append([]string(nil), p.dnsAddrs...)
	p.dnsMu.Unlock()

	for _, serverAddr := range dnsServers {
		r := &net.Resolver{
			PreferGo: true,
			Dial: func(dCtx context.Context, network, address string) (net.Conn, error) {
				d := net.Dialer{Timeout: 2500 * time.Millisecond}
				return d.DialContext(dCtx, "udp", serverAddr)
			},
		}
		lookupCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		addrs, err := r.LookupIPAddr(lookupCtx, host)
		cancel()
		if err != nil || len(addrs) == 0 {
			continue
		}
		chosen := ""
		for _, a := range addrs {
			if v4 := a.IP.To4(); v4 != nil {
				chosen = v4.String()
				break
			}
		}
		if chosen == "" {
			chosen = addrs[0].IP.String()
		}
		p.dnsMu.Lock()
		p.dnsCache[host] = dnsCacheEntry{ip: chosen, expiresAt: time.Now().Add(60 * time.Second)}
		p.dnsMu.Unlock()
		return chosen, true
	}
	return "", false
}

func matchesNoProxy(host, noProxy string) bool {
	if strings.TrimSpace(noProxy) == "" {
		return false
	}
	for _, entry := range strings.Split(noProxy, ",") {
		e := strings.ToLower(strings.TrimSpace(entry))
		if e != "" && (host == e || strings.HasSuffix(host, "."+e)) {
			return true
		}
	}
	return false
}

func removeHopByHopHeaders(h http.Header) {
	for _, k := range []string{
		"Connection", "Proxy-Connection", "Keep-Alive", "Proxy-Authenticate",
		"Proxy-Authorization", "Te", "Trailer", "Transfer-Encoding", "Upgrade",
	} {
		h.Del(k)
	}
}
