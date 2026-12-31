package netdisk

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

type daemonPortProbeState int

const (
	daemonPortFree daemonPortProbeState = iota
	daemonPortFileSyncOnline
	daemonPortOccupiedByOther
)

// DaemonManager 负责自动查找、启动、监控、日志采集与优雅停止 file-sync 守护进程
type DaemonManager struct {
	mu           sync.RWMutex
	binaryPath   string
	logDir       string
	lowDiskWrite bool
	ioOpts       IOOptions
	port         int
	cmd          *exec.Cmd
	pid          int
	running      bool
	stopping     bool
	lastError    string
	stdoutBuf    []string

	startMu   sync.Mutex
	startDone chan struct{}
	startErr  error

	probePortFunc func(port int, authToken string) daemonPortProbeState // 测试可注入端口探测逻辑
}

// NewDaemonManager 初始化守护进程托管器；binPath 留空时自动在程序目录与 mcap-time-upload 目录探测
func NewDaemonManager(binPath, logDir string, port int, ioOpts IOOptions) *DaemonManager {
	if strings.TrimSpace(binPath) == "" {
		binPath = DetectBinary()
	}
	if strings.TrimSpace(logDir) == "" {
		logDir = filepath.Join("mcap-time-upload", "daemon-logs")
	}
	if ioOpts.TotalWorkers <= 0 {
		ioOpts.TotalWorkers = 4
	}
	if ioOpts.SQLiteCacheKB <= 0 {
		ioOpts.SQLiteCacheKB = 32768
	}
	return &DaemonManager{
		binaryPath:   binPath,
		logDir:       logDir,
		lowDiskWrite: ioOpts.LowDiskWrite,
		ioOpts:       ioOpts,
		port:         port,
		stdoutBuf:    make([]string, 0, 300),
	}
}

// SetIOOptions 更新下次启动守护进程时的低 I/O 与纯上传参数
func (m *DaemonManager) SetIOOptions(opts IOOptions) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if opts.TotalWorkers <= 0 {
		opts.TotalWorkers = 4
	}
	if opts.SQLiteCacheKB <= 0 {
		opts.SQLiteCacheKB = 32768
	}
	m.ioOpts = opts
	m.lowDiskWrite = opts.LowDiskWrite
}

// DetectBinary 按优先级查找同平台 file-sync 守护进程二进制路径
func DetectBinary() string {
	var names []string
	switch runtime.GOOS {
	case "windows":
		names = []string{
			filepath.Join("windows", "file-sync-windows-amd64.exe"),
			"file-sync-windows-amd64.exe",
			filepath.Join("file-sync-bundle", "windows", "file-sync-windows-amd64.exe"),
			filepath.Join("mcap-time-upload", "file-sync-bundle", "windows", "file-sync-windows-amd64.exe"),
			filepath.Join("mcap-time-upload", "file-sync-web", "dist", "file-sync-web-win-amd64", "windows", "file-sync-windows-amd64.exe"),
			filepath.Join("..", "file-sync-bundle", "windows", "file-sync-windows-amd64.exe"),
		}
	case "linux":
		bin := "file-sync-linux-amd64"
		if runtime.GOARCH == "arm64" {
			bin = "file-sync-linux-arm64"
		}
		names = []string{
			filepath.Join("linux", bin),
			bin,
			filepath.Join("file-sync-bundle", "linux", bin),
			filepath.Join("mcap-time-upload", "file-sync-bundle", "linux", bin),
			filepath.Join("..", "file-sync-bundle", "linux", bin),
		}
	}

	var bases []string
	if exe, err := os.Executable(); err == nil && exe != "" {
		bases = append(bases, filepath.Dir(exe))
	}
	if cwd, err := os.Getwd(); err == nil && cwd != "" {
		bases = append(bases, cwd)
	}

	for _, base := range bases {
		for _, rel := range names {
			candidate := filepath.Clean(filepath.Join(base, rel))
			if fi, err := os.Stat(candidate); err == nil && !fi.IsDir() {
				return candidate
			}
		}
	}
	return ""
}

// stripSystemProxyEnv 剥离系统代理环境变量，确保托管的 file-sync 进程绝不走操作系统或环境变量代理
func stripSystemProxyEnv(environ []string) []string {
	out := make([]string, 0, len(environ))
	for _, kv := range environ {
		key, _, ok := strings.Cut(kv, "=")
		if !ok {
			out = append(out, kv)
			continue
		}
		switch strings.ToUpper(strings.TrimSpace(key)) {
		case "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY":
			continue
		}
		out = append(out, kv)
	}
	return out
}

func defaultProbeDaemonPort(port int, authToken string) daemonPortProbeState {
	if port <= 0 {
		return daemonPortFree
	}
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	conn, err := net.DialTimeout("tcp", addr, 350*time.Millisecond)
	if err != nil {
		return daemonPortFree
	}
	_ = conn.Close()

	cli := NewDaemonClient("127.0.0.1", port, authToken)
	pingCtx, cancel := context.WithTimeout(context.Background(), 800*time.Millisecond)
	reachable, _, _, _ := cli.Ping(pingCtx)
	cancel()
	if reachable {
		return daemonPortFileSyncOnline
	}
	return daemonPortOccupiedByOther
}

func (m *DaemonManager) probePort(port int, authToken string) daemonPortProbeState {
	if m.probePortFunc != nil {
		return m.probePortFunc(port, authToken)
	}
	return defaultProbeDaemonPort(port, authToken)
}

// Start 在指定端口拉起受托管的 file-sync 守护进程。
// 内置单飞防重入保护（并发调用合流等待同一次启动）与本机端口在线复用检测（已在线直接复用，端口被非 file-sync 占用则明确报错）。
func (m *DaemonManager) Start(port int, authToken string) error {
	m.startMu.Lock()
	if m.startDone != nil {
		done := m.startDone
		m.startMu.Unlock()
		<-done
		m.startMu.Lock()
		err := m.startErr
		m.startMu.Unlock()
		return err
	}
	done := make(chan struct{})
	m.startDone = done
	m.startErr = nil
	m.startMu.Unlock()

	err := m.startSingleflight(port, authToken)

	m.startMu.Lock()
	m.startErr = err
	m.startDone = nil
	close(done)
	m.startMu.Unlock()
	return err
}

func (m *DaemonManager) startSingleflight(port int, authToken string) error {
	m.mu.Lock()
	if m.stopping {
		m.mu.Unlock()
		return fmt.Errorf("守护进程正在停止中，暂不启动")
	}
	if m.running && m.cmd != nil && m.cmd.Process != nil {
		m.mu.Unlock()
		return nil
	}
	if port > 0 {
		m.port = port
	}
	targetPort := m.port
	m.mu.Unlock()

	// 在线复用检测（不持锁执行网络探测，避免阻塞状态读取）：
	// 若本机端口已有 file-sync 在线，直接复用不再二次拉起；若被其他程序占用则立即返回明确报错。
	switch m.probePort(targetPort, authToken) {
	case daemonPortFileSyncOnline:
		m.mu.Lock()
		m.lastError = ""
		m.appendLogLocked(fmt.Sprintf("[manager] 检测到本机端口 %d 已有 file-sync 守护进程在线，直接复用（跳过重复拉起）", targetPort))
		m.mu.Unlock()
		return nil
	case daemonPortOccupiedByOther:
		m.mu.Lock()
		m.lastError = fmt.Sprintf("端口 %d 已被其他程序占用，无法启动 file-sync 守护进程，请在「网盘设置」中更换监听端口", targetPort)
		m.appendLogLocked("[manager] " + m.lastError)
		errMsg := m.lastError
		m.mu.Unlock()
		return fmt.Errorf("%s", errMsg)
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if m.stopping {
		return fmt.Errorf("守护进程正在停止中，暂不启动")
	}
	if m.running && m.cmd != nil && m.cmd.Process != nil {
		return nil
	}
	if m.binaryPath == "" {
		m.binaryPath = DetectBinary()
	}
	if m.binaryPath == "" {
		m.lastError = "未找到 file-sync 守护进程可执行文件，请放置到 mcap-time-upload/file-sync-bundle 目录、通过 -netdisk-daemon-bin 指定，或连接外部已运行的守护进程"
		return fmt.Errorf("%s", m.lastError)
	}

	args := []string{
		"-port", strconv.Itoa(m.port),
		"-enable-websocket",
		"-allow-origin", "*",
		"-parent-process-id", strconv.Itoa(os.Getpid()),
	}
	if m.lowDiskWrite {
		args = append(args, "-logtostderr")
	} else {
		if err := os.MkdirAll(m.logDir, 0o755); err != nil {
			m.lastError = err.Error()
			return err
		}
		args = append(args, "-log_dir", m.logDir)
	}
	if authToken != "" {
		args = append(args, "-auth-token-stdin")
	}

	cmd := exec.Command(m.binaryPath, args...)
	env := stripSystemProxyEnv(os.Environ())
	if m.ioOpts.LowDiskWrite {
		workers := m.ioOpts.TotalWorkers
		if workers <= 0 {
			workers = 4
		}
		cacheKB := m.ioOpts.SQLiteCacheKB
		if cacheKB <= 0 {
			cacheKB = 32768
		}
		env = append(env,
			"FILE_SYNC_TOTAL_WORKERS="+strconv.Itoa(workers),
			"FILE_SYNC_MAX_CONCURRENT_WALKS=1",
			"FILE_SYNC_MAX_CONCURRENT_MERGES=2",
			"FILE_SYNC_SQLITE_CACHE_KB="+strconv.Itoa(cacheKB),
		)
	}
	if m.ioOpts.UploadOnlyMode {
		env = append(env,
			"FILE_SYNC_DISABLE_SYNC_POLL=1",
			"FILE_SYNC_DISABLE_DRIFT_RECONCILER=1",
		)
	}
	cmd.Env = env
	stdout, _ := cmd.StdoutPipe()
	stderr, _ := cmd.StderrPipe()

	var stdin io.WriteCloser
	if authToken != "" {
		var err error
		stdin, err = cmd.StdinPipe()
		if err != nil {
			m.lastError = err.Error()
			return err
		}
	}

	if err := cmd.Start(); err != nil {
		m.lastError = err.Error()
		return err
	}

	if stdin != nil {
		_, _ = io.WriteString(stdin, authToken+"\n")
		_ = stdin.Close()
	}

	m.cmd = cmd
	m.pid = cmd.Process.Pid
	m.running = true
	m.lastError = ""
	m.appendLogLocked(fmt.Sprintf("[manager] 已启动 %s (pid=%d, port=%d, lowIO=%v, uploadOnly=%v, workers=%d, cacheKB=%d)",
		filepath.Base(m.binaryPath), m.pid, m.port, m.ioOpts.LowDiskWrite, m.ioOpts.UploadOnlyMode, m.ioOpts.TotalWorkers, m.ioOpts.SQLiteCacheKB))

	go m.captureOutput("stdout", stdout)
	go m.captureOutput("stderr", stderr)
	go func(c *exec.Cmd) {
		err := c.Wait()
		m.mu.Lock()
		defer m.mu.Unlock()
		if m.cmd == c {
			m.running = false
			m.pid = 0
			m.cmd = nil
			if err != nil {
				m.lastError = fmt.Sprintf("守护进程已退出: %v", err)
				m.appendLogLocked("[manager] " + m.lastError)
			} else {
				m.appendLogLocked("[manager] 守护进程已正常退出")
			}
		}
	}(cmd)

	return nil
}

// StopGraceful 优雅停止托管或外部运行的 file-sync 守护进程，超时后才对托管进程执行强杀
func (m *DaemonManager) StopGraceful(ctx context.Context, client *DaemonClient) StopResult {
	start := time.Now()

	m.mu.Lock()
	m.stopping = true
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		m.stopping = false
		m.mu.Unlock()
	}()

	// 若有并发 Start 正在进行，等待其收敛后再读取 cmd/running，避免遗漏刚拉起的子进程
	m.startMu.Lock()
	inFlightStart := m.startDone
	m.startMu.Unlock()
	if inFlightStart != nil {
		select {
		case <-inFlightStart:
		case <-ctx.Done():
		}
	}

	m.mu.RLock()
	running := m.running
	cmd := m.cmd
	m.mu.RUnlock()

	res := StopResult{
		WasManaged: running && cmd != nil && cmd.Process != nil,
	}

	if client != nil {
		stopCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		_, stopErr := client.Stop(stopCtx)
		cancel()
		res.StopAPISent = stopErr == nil
	}

	if res.WasManaged {
		deadline := time.Now().Add(8 * time.Second)
		if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
			deadline = d
		}
		for time.Now().Before(deadline) {
			m.mu.RLock()
			stillRunning := m.running
			m.mu.RUnlock()
			if !stillRunning {
				res.Stopped = true
				res.Graceful = true
				res.ElapsedMs = time.Since(start).Milliseconds()
				return res
			}
			select {
			case <-ctx.Done():
				deadline = time.Now()
			case <-time.After(150 * time.Millisecond):
			}
		}

		m.mu.Lock()
		if m.cmd != nil && m.cmd.Process != nil {
			m.appendLogLocked("[manager] 守护进程优雅退出超时，执行强制结束")
			_ = m.cmd.Process.Kill()
			res.ForcedKill = true
		}
		m.mu.Unlock()
		time.Sleep(250 * time.Millisecond)

		m.mu.RLock()
		res.Stopped = !m.running
		m.mu.RUnlock()
		res.ElapsedMs = time.Since(start).Milliseconds()
		return res
	}

	if client != nil {
		deadline := time.Now().Add(12 * time.Second)
		for time.Now().Before(deadline) {
			pingCtx, cancel := context.WithTimeout(ctx, 800*time.Millisecond)
			reachable, _, _, _ := client.Ping(pingCtx)
			cancel()
			if !reachable {
				res.Stopped = true
				res.Graceful = true
				res.ElapsedMs = time.Since(start).Milliseconds()
				return res
			}
			select {
			case <-ctx.Done():
				res.ElapsedMs = time.Since(start).Milliseconds()
				return res
			case <-time.After(250 * time.Millisecond):
			}
		}
	} else {
		res.Stopped = true
		res.Graceful = true
	}

	res.ElapsedMs = time.Since(start).Milliseconds()
	return res
}

// Stop 以 30 秒默认超时调用 StopGraceful
func (m *DaemonManager) Stop(client *DaemonClient) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_ = m.StopGraceful(ctx, client)
	return nil
}

// Status 返回当前守护进程托管状态快照
func (m *DaemonManager) Status() ProcessStatus {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return ProcessStatus{
		Managed:        m.binaryPath != "",
		BinaryPath:     m.binaryPath,
		LogDir:         m.logDir,
		LowDiskWrite:   m.lowDiskWrite,
		UploadOnlyMode: m.ioOpts.UploadOnlyMode,
		TotalWorkers:   m.ioOpts.TotalWorkers,
		SQLiteCacheKB:  m.ioOpts.SQLiteCacheKB,
		PID:            m.pid,
		Running:        m.running,
		Port:           m.port,
		LastError:      m.lastError,
	}
}

// ReadRecentLogs 读取内存环形缓冲区或最新磁盘日志文件的尾部若干行
func (m *DaemonManager) ReadRecentLogs(maxLines int) []string {
	if maxLines <= 0 {
		maxLines = 150
	}
	m.mu.RLock()
	logDir := m.logDir
	lowDisk := m.lowDiskWrite
	memLogs := append([]string(nil), m.stdoutBuf...)
	m.mu.RUnlock()

	if !lowDisk {
		if fileLines := readLatestLogFileTail(logDir, maxLines); len(fileLines) > 0 {
			return fileLines
		}
	}
	if len(memLogs) > maxLines {
		return memLogs[len(memLogs)-maxLines:]
	}
	return memLogs
}

// CleanOldLogs 清理历史遗留在磁盘日志目录中的 .log 文件
func (m *DaemonManager) CleanOldLogs() (int, int64) {
	m.mu.RLock()
	logDir := m.logDir
	m.mu.RUnlock()
	entries, err := os.ReadDir(logDir)
	if err != nil {
		return 0, 0
	}
	removed := 0
	var freed int64
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(strings.ToLower(e.Name()), ".log") {
			continue
		}
		full := filepath.Join(logDir, e.Name())
		var sz int64
		if fi, iErr := e.Info(); iErr == nil {
			sz = fi.Size()
		}
		if os.Remove(full) == nil {
			removed++
			freed += sz
		}
	}
	return removed, freed
}

func (m *DaemonManager) captureOutput(stream string, r io.ReadCloser) {
	if r == nil {
		return
	}
	defer r.Close()
	scanner := bufio.NewScanner(r)
	buf := make([]byte, 0, 64*1024)
	scanner.Buffer(buf, 512*1024)
	for scanner.Scan() {
		line := fmt.Sprintf("[%s] %s", stream, scanner.Text())
		m.mu.Lock()
		m.appendLogLocked(line)
		m.mu.Unlock()
	}
}

func (m *DaemonManager) appendLogLocked(line string) {
	if len(m.stdoutBuf) >= 300 {
		m.stdoutBuf = m.stdoutBuf[len(m.stdoutBuf)-250:]
	}
	m.stdoutBuf = append(m.stdoutBuf, line)
}

func readLatestLogFileTail(dir string, maxLines int) []string {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil
	}
	type candidate struct {
		path    string
		modTime time.Time
	}
	var files []candidate
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(strings.ToLower(e.Name()), ".log") {
			continue
		}
		if fi, err := e.Info(); err == nil {
			files = append(files, candidate{
				path:    filepath.Join(dir, e.Name()),
				modTime: fi.ModTime(),
			})
		}
	}
	if len(files) == 0 {
		return nil
	}
	sort.Slice(files, func(i, j int) bool {
		return files[i].modTime.After(files[j].modTime)
	})

	f, err := os.Open(files[0].path)
	if err != nil {
		return nil
	}
	defer f.Close()

	if fi, err := f.Stat(); err == nil && fi.Size() > 128*1024 {
		_, _ = f.Seek(fi.Size()-128*1024, io.SeekStart)
	}
	data, err := io.ReadAll(f)
	if err != nil {
		return nil
	}
	rawLines := strings.Split(strings.ReplaceAll(string(data), "\r\n", "\n"), "\n")
	lines := make([]string, 0, len(rawLines))
	for _, l := range rawLines {
		if strings.TrimSpace(l) != "" {
			lines = append(lines, l)
		}
	}
	if len(lines) > maxLines {
		lines = lines[len(lines)-maxLines:]
	}
	return lines
}
