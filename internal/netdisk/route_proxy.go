package netdisk

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"maps"
	"net"
	"net/http"
	"net/netip"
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

// activeTunnel 记录经由本地代理建立的 HTTPS CONNECT 隧道，便于热切换路由时主动断流重连
type activeTunnel struct {
	clientConn   net.Conn
	upstreamConn net.Conn
	routeMode    string // 建连时生效的数据面路由模式（public | hosts）
	loginPrefer  bool   // 是否由登录优先内网策略建立（路由切换时不误伤登录控制连接）
	targetHost   string
}

// dialResult 封装代理建连结果及所采用的路由元数据
type dialResult struct {
	conn        net.Conn
	routeMode   string
	routeGen    uint64
	loginPrefer bool
}

// UploadRouteProxy 是内嵌在 mcap-time 中的本机回环 HTTP/CONNECT 路由代理
// 让 file-sync 守护进程通过本代理出网，从而实现公网 DNS（绕过系统 hosts）与内网 Hosts 秒级热切换
type UploadRouteProxy struct {
	ln     net.Listener
	srv    *http.Server
	addr   string
	dialer *net.Dialer

	mu               sync.RWMutex
	mode             string // "public" | "hosts"
	routeGen         uint64 // 路由模式或 Hosts 映射每次实质变更时自增，用于判定在途隧道是否过期
	hostMap          map[string]string
	tunnels          map[*activeTunnel]struct{} // 活跃的 CONNECT 长连接隧道集合
	loginHosts       map[string]int             // 登录期间优先走内网 Hosts（不可达自动回退公网）的域名引用计数
	failedHosts      map[string]time.Time       // 内网 Hosts 短暂不可达负缓存（key: ip:port），避免外网登录多连接重复等超时
	hostsDialTimeout time.Duration              // 登录优先走 Hosts 时的短建连超时（默认 2.5s）
	upstreamHTTP     string
	upstreamHTTPS    string
	noProxy          string
	upstreamUser     string
	upstreamPass     string

	dnsMu    sync.Mutex
	dnsCache map[string]dnsCacheEntry
	dnsAddrs []string
	dohURLs  []string // UDP 53 受限或被劫持时的公网 DoH 回退地址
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
		tunnels:          make(map[*activeTunnel]struct{}),
		loginHosts:       make(map[string]int),
		failedHosts:      make(map[string]time.Time),
		hostsDialTimeout: defaultLoginHostsDialTimeout,
		dnsCache:         make(map[string]dnsCacheEntry),
		dnsAddrs:         []string{"223.5.5.5:53", "119.29.29.29:53", "114.114.114.114:53", "8.8.8.8:53"},
		dohURLs:          []string{"https://223.5.5.5/resolve", "https://1.12.12.12/resolve"},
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

// Close 优雅关闭本机路由代理并释放全部活跃隧道
func (p *UploadRouteProxy) Close() error {
	if p == nil || p.srv == nil {
		return nil
	}
	p.closeAllTunnels()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return p.srv.Shutdown(ctx)
}

// UpdateRouting 原子切换路由模式（public/hosts）与内网 Hosts 映射表；
// 当路由模式或映射表发生实质变更时，主动断开旧模式下已建立的活跃 CONNECT 长连接，迫使上传端立即重连到新线路，并返回断开的隧道数。
func (p *UploadRouteProxy) UpdateRouting(mode string, mappings []statsdb.NetdiskHostMapping) int {
	if p == nil {
		return 0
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

	var toClose []*activeTunnel
	p.mu.Lock()
	changed := p.mode != normMode || !maps.Equal(p.hostMap, hm)
	p.mode = normMode
	p.hostMap = hm
	clear(p.failedHosts)
	if changed {
		p.routeGen++
		for tun := range p.tunnels {
			if tun.loginPrefer {
				continue
			}
			delete(p.tunnels, tun)
			toClose = append(toClose, tun)
		}
	}
	p.mu.Unlock()

	if changed {
		p.dnsMu.Lock()
		clear(p.dnsCache)
		p.dnsMu.Unlock()
	}

	for _, tun := range toClose {
		if tun.clientConn != nil {
			_ = tun.clientConn.Close()
		}
		if tun.upstreamConn != nil {
			_ = tun.upstreamConn.Close()
		}
	}
	if len(toClose) > 0 {
		log.Printf("[netdisk-route-proxy] 路由已切换为 %s，主动断开 %d 条旧 CONNECT 长连接以立即切换出口", normMode, len(toClose))
	}
	return len(toClose)
}

func (p *UploadRouteProxy) closeAllTunnels() {
	p.mu.Lock()
	toClose := make([]*activeTunnel, 0, len(p.tunnels))
	for tun := range p.tunnels {
		delete(p.tunnels, tun)
		toClose = append(toClose, tun)
	}
	p.mu.Unlock()
	for _, tun := range toClose {
		if tun.clientConn != nil {
			_ = tun.clientConn.Close()
		}
		if tun.upstreamConn != nil {
			_ = tun.upstreamConn.Close()
		}
	}
}

func (p *UploadRouteProxy) registerTunnel(tun *activeTunnel, dialGen uint64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !tun.loginPrefer && p.routeGen != dialGen {
		return false
	}
	if p.tunnels == nil {
		p.tunnels = make(map[*activeTunnel]struct{})
	}
	p.tunnels[tun] = struct{}{}
	return true
}

func (p *UploadRouteProxy) unregisterTunnel(tun *activeTunnel) {
	p.mu.Lock()
	delete(p.tunnels, tun)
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

	dialRes, err := p.dialTarget(r.Context(), targetAddr, true)
	if err != nil {
		log.Printf("[netdisk-route-proxy] CONNECT %s 失败(mode=%s): %v", targetAddr, p.Mode(), err)
		http.Error(w, "connect upstream failed: "+err.Error(), http.StatusBadGateway)
		return
	}
	upstreamConn := dialRes.conn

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

	targetHost, _, _ := net.SplitHostPort(targetAddr)
	tun := &activeTunnel{
		clientConn:   clientConn,
		upstreamConn: upstreamConn,
		routeMode:    dialRes.routeMode,
		loginPrefer:  dialRes.loginPrefer,
		targetHost:   strings.ToLower(strings.TrimSpace(targetHost)),
	}
	if !p.registerTunnel(tun, dialRes.routeGen) {
		_ = clientConn.Close()
		_ = upstreamConn.Close()
		return
	}
	defer p.unregisterTunnel(tun)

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
			res, err := p.dialTarget(ctx, addr, outReq.URL.Scheme == "https")
			if err != nil {
				return nil, err
			}
			return res.conn, nil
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

// lookupHostMappingLocked 在持有 p.mu 读锁时查找域名对应的内网 Hosts IP（精确匹配优先，其次匹配最长子域名后缀）
func (p *UploadRouteProxy) lookupHostMappingLocked(lowHost string) (string, bool) {
	if ip, ok := p.hostMap[lowHost]; ok && ip != "" {
		return ip, true
	}
	bestLen := 0
	bestIP := ""
	for host, ip := range p.hostMap {
		if ip == "" || host == "" {
			continue
		}
		if len(host) > bestLen && strings.HasSuffix(lowHost, "."+host) {
			bestLen = len(host)
			bestIP = ip
		}
	}
	return bestIP, bestIP != ""
}

// shouldBypassLocalHostsLocked 在持有 p.mu 读锁时判断公网模式下该域名是否应强制走公网 DNS 绕过本机 hosts / 内网 DNS
func (p *UploadRouteProxy) shouldBypassLocalHostsLocked(lowHost string) bool {
	if _, matched := p.lookupHostMappingLocked(lowHost); matched {
		return true
	}
	for host := range p.hostMap {
		root := extractRootDomain(host)
		if root != "" && (lowHost == root || strings.HasSuffix(lowHost, "."+root)) {
			return true
		}
	}
	return false
}

// extractRootDomain 从多级域名提取归属主域（如 oss.simiyun.cn -> simiyun.cn），避免单级或保留测试域名误匹配
func extractRootDomain(host string) string {
	h := strings.Trim(strings.ToLower(strings.TrimSpace(host)), ".")
	parts := strings.Split(h, ".")
	if len(parts) < 3 {
		return ""
	}
	last := parts[len(parts)-1]
	if last == "invalid" || last == "local" || last == "localhost" || last == "test" {
		return ""
	}
	second := parts[len(parts)-2]
	if len(last) == 2 && (second == "com" || second == "net" || second == "org" || second == "gov" || second == "edu" || second == "co") {
		if len(parts) < 4 {
			return ""
		}
		return strings.Join(parts[len(parts)-3:], ".")
	}
	return strings.Join(parts[len(parts)-2:], ".")
}

func (p *UploadRouteProxy) dialTarget(ctx context.Context, targetAddr string, isHTTPS bool) (dialResult, error) {
	host, port, err := net.SplitHostPort(targetAddr)
	if err != nil {
		return dialResult{}, err
	}
	lowHost := strings.ToLower(strings.TrimSpace(host))

	p.mu.RLock()
	mode := p.mode
	gen := p.routeGen
	mappedIP, hasMapping := p.lookupHostMappingLocked(lowHost)
	bypassLocalHosts := p.shouldBypassLocalHostsLocked(lowHost)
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
				return dialResult{conn: conn, routeMode: "hosts", routeGen: gen, loginPrefer: true}, nil
			}
			if ctx.Err() != nil {
				return dialResult{}, ctx.Err()
			}
			p.mu.Lock()
			if p.failedHosts == nil {
				p.failedHosts = make(map[string]time.Time)
			}
			p.failedHosts[hostAddr] = time.Now().Add(loginHostsFailureCacheTTL)
			p.mu.Unlock()
			log.Printf("[netdisk-route-proxy] 登录优先走内网 Hosts(%s -> %s) 不可达，30s 内自动回退公网: %v", lowHost, hostAddr, hErr)
		}
		conn, dErr := p.dialPublicTarget(ctx, host, lowHost, port, targetAddr, mappedIP, isHTTPS, bypassLocalHosts, upHTTP, upHTTPS, noProxy, upUser, upPass)
		if dErr != nil {
			return dialResult{}, dErr
		}
		return dialResult{conn: conn, routeMode: "public", routeGen: gen, loginPrefer: true}, nil
	}

	if mode == "hosts" && hasMapping && mappedIP != "" {
		conn, dErr := p.dialer.DialContext(ctx, "tcp", net.JoinHostPort(mappedIP, port))
		if dErr != nil {
			return dialResult{}, dErr
		}
		return dialResult{conn: conn, routeMode: "hosts", routeGen: gen}, nil
	}

	if mode == "public" {
		conn, dErr := p.dialPublicTarget(ctx, host, lowHost, port, targetAddr, mappedIP, isHTTPS, bypassLocalHosts, upHTTP, upHTTPS, noProxy, upUser, upPass)
		if dErr != nil {
			return dialResult{}, dErr
		}
		return dialResult{conn: conn, routeMode: "public", routeGen: gen}, nil
	}

	conn, dErr := p.dialer.DialContext(ctx, "tcp", targetAddr)
	if dErr != nil {
		return dialResult{}, dErr
	}
	return dialResult{conn: conn, routeMode: mode, routeGen: gen}, nil
}

func (p *UploadRouteProxy) dialPublicTarget(
	ctx context.Context,
	host, lowHost, port, targetAddr, avoidIntranetIP string,
	isHTTPS, bypassLocalHosts bool,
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

	if bypassLocalHosts && net.ParseIP(host) == nil {
		if pubIP, ok := p.resolvePublicDNS(ctx, lowHost, avoidIntranetIP); ok && pubIP != "" {
			pubAddr := net.JoinHostPort(pubIP, port)
			conn, dErr := p.dialer.DialContext(ctx, "tcp", pubAddr)
			if dErr == nil {
				return conn, nil
			}
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			log.Printf("[netdisk-route-proxy] 公网 DNS 地址(%s -> %s) 建连失败，回退系统直连解析: %v", lowHost, pubAddr, dErr)
		} else {
			p.dnsMu.Lock()
			hasPublicResolvers := len(p.dnsAddrs) > 0 || len(p.dohURLs) > 0
			p.dnsMu.Unlock()
			if hasPublicResolvers {
				log.Printf("[netdisk-route-proxy] 公网 DNS 解析 %s 全部失败（可能 UDP 53/DoH 受限），回退系统解析", lowHost)
			}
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

func isSuspectIntranetAnswer(ipStr, avoidIP string) bool {
	if avoidIP != "" && ipStr == avoidIP {
		return true
	}
	addr, err := netip.ParseAddr(ipStr)
	if err != nil {
		return false
	}
	return addr.IsPrivate() || addr.IsLoopback() || addr.IsLinkLocalUnicast()
}

func isNonPublicTestHost(host string) bool {
	h := strings.Trim(strings.ToLower(strings.TrimSpace(host)), ".")
	return h == "localhost" || strings.HasSuffix(h, ".invalid") || strings.HasSuffix(h, ".local") || strings.HasSuffix(h, ".test")
}

func (p *UploadRouteProxy) resolvePublicDNS(ctx context.Context, host, avoidIntranetIP string) (string, bool) {
	now := time.Now()
	p.dnsMu.Lock()
	if e, ok := p.dnsCache[host]; ok && now.Before(e.expiresAt) {
		p.dnsMu.Unlock()
		return e.ip, true
	}
	dnsServers := append([]string(nil), p.dnsAddrs...)
	dohServers := append([]string(nil), p.dohURLs...)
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
				cand := v4.String()
				if !isSuspectIntranetAnswer(cand, avoidIntranetIP) {
					chosen = cand
					break
				}
			}
		}
		if chosen == "" {
			continue
		}
		p.dnsMu.Lock()
		p.dnsCache[host] = dnsCacheEntry{ip: chosen, expiresAt: time.Now().Add(60 * time.Second)}
		p.dnsMu.Unlock()
		return chosen, true
	}

	// UDP 53 全部失败或疑似被局域网路由器劫持为内网地址时，自动回退 HTTPS DoH 获取真实公网 A 记录
	if len(dnsServers) > 0 && len(dohServers) > 0 && !isNonPublicTestHost(host) {
		if chosen, ok := p.resolvePublicDoH(ctx, host, avoidIntranetIP, dohServers); ok {
			p.dnsMu.Lock()
			p.dnsCache[host] = dnsCacheEntry{ip: chosen, expiresAt: time.Now().Add(60 * time.Second)}
			p.dnsMu.Unlock()
			return chosen, true
		}
	}
	return "", false
}

type dohJSONResponse struct {
	Status int `json:"Status"`
	Answer []struct {
		Type int    `json:"type"`
		Data string `json:"data"`
	} `json:"Answer"`
}

func (p *UploadRouteProxy) resolvePublicDoH(ctx context.Context, host, avoidIntranetIP string, dohServers []string) (string, bool) {
	cli := &http.Client{
		Transport: &http.Transport{
			Proxy:               nil,
			TLSHandshakeTimeout: 2 * time.Second,
		},
		Timeout: 2500 * time.Millisecond,
	}
	defer cli.CloseIdleConnections()

	for _, endpoint := range dohServers {
		reqURL := endpoint + "?name=" + url.QueryEscape(host) + "&type=A"
		reqCtx, cancel := context.WithTimeout(ctx, 2500*time.Millisecond)
		req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, reqURL, nil)
		if err != nil {
			cancel()
			continue
		}
		req.Header.Set("Accept", "application/dns-json")
		resp, err := cli.Do(req)
		if err != nil {
			cancel()
			continue
		}
		var body dohJSONResponse
		decErr := json.NewDecoder(io.LimitReader(resp.Body, 32*1024)).Decode(&body)
		_ = resp.Body.Close()
		cancel()
		if decErr != nil || resp.StatusCode != http.StatusOK || body.Status != 0 {
			continue
		}
		for _, ans := range body.Answer {
			if ans.Type != 1 {
				continue
			}
			ip := net.ParseIP(strings.TrimSpace(ans.Data))
			if ip == nil {
				continue
			}
			if v4 := ip.To4(); v4 != nil {
				cand := v4.String()
				if !isSuspectIntranetAnswer(cand, avoidIntranetIP) {
					return cand, true
				}
			}
		}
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
