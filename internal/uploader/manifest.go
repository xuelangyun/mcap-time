package uploader

import (
	"bytes"
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	passMarkerFile    = ".qc_pass"
	failMarkerFile    = ".qc_fail"
	uploadReceiptFile = ".qc_upload.json"
	qcRecordFile      = "qc_record.json"
	metaJSONFile      = "meta.json"
	hashCacheMaxItems = 2048
	hashBufferBytes   = 4 * 1024 * 1024
)

var (
	fileWriteQueues sync.Map // 按规范文件路径串行化写操作，避免并发覆盖冲突
	hashBufPool     = sync.Pool{
		New: func() any {
			buf := make([]byte, hashBufferBytes)
			return &buf
		},
	}
)

func isTransientFileError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, os.ErrPermission) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "ebusy") ||
		strings.Contains(msg, "eacces") ||
		strings.Contains(msg, "eperm") ||
		strings.Contains(msg, "access is denied") ||
		strings.Contains(msg, "being used by another process")
}

func retryFileOp(op func() error) error {
	waits := []time.Duration{50 * time.Millisecond, 150 * time.Millisecond, 350 * time.Millisecond}
	for attempt := 0; ; attempt++ {
		err := op()
		if err == nil || !isTransientFileError(err) || attempt >= len(waits) {
			return err
		}
		time.Sleep(waits[attempt])
	}
}

// RegularFileInfo 检查目标路径是否为普通文件（非目录且非符号链接）；不存在时返回 (nil, nil)
func RegularFileInfo(filePath string) (os.FileInfo, error) {
	info, err := os.Lstat(filePath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s 不是普通文件，不能覆盖", filepath.Base(filePath))
	}
	return info, nil
}

// DurableCreateFile 以独占新建方式落盘并执行 Sync 持久化
func DurableCreateFile(filePath string, data []byte, perm os.FileMode) error {
	var f *os.File
	err := retryFileOp(func() error {
		var openErr error
		f, openErr = os.OpenFile(filePath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, perm)
		return openErr
	})
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(filePath)
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(filePath)
		return err
	}
	return f.Close()
}

// AtomicWriteFile 使用同目录临时文件 + Sync + 重命名安全写入文件，并校验写入结果
func AtomicWriteFile(filePath string, data []byte, perm os.FileMode) error {
	return replaceFileContent(filePath, data, perm, false)
}

func replaceFileContent(filePath string, data []byte, perm os.FileMode, allowInPlace bool) error {
	dir := filepath.Dir(filePath)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	if _, err := RegularFileInfo(filePath); err != nil {
		return err
	}
	tmpPath := filepath.Join(dir, fmt.Sprintf(".mcap-time-%d-%d.tmp", os.Getpid(), time.Now().UnixNano()))
	if err := DurableCreateFile(tmpPath, data, perm); err != nil {
		return err
	}
	defer func() {
		_ = retryFileOp(func() error {
			err := os.Remove(tmpPath)
			if os.IsNotExist(err) {
				return nil
			}
			return err
		})
	}()

	renameErr := retryFileOp(func() error {
		return os.Rename(tmpPath, filePath)
	})
	if renameErr != nil {
		if runtime.GOOS == "windows" && isTransientFileError(renameErr) {
			if info, statErr := RegularFileInfo(filePath); statErr == nil && info != nil {
				origMode := info.Mode().Perm()
				if origMode&0o200 == 0 {
					_ = os.Chmod(filePath, origMode|0o200)
					defer func() { _ = os.Chmod(filePath, origMode) }()
					renameErr = retryFileOp(func() error { return os.Rename(tmpPath, filePath) })
				}
			}
		}
		if renameErr != nil && allowInPlace && isTransientFileError(renameErr) {
			if err := writeInPlace(filePath, data); err != nil {
				return err
			}
		} else if renameErr != nil {
			return renameErr
		}
	}

	readBack, err := os.ReadFile(filePath)
	if err != nil {
		return err
	}
	if !bytes.Equal(readBack, data) {
		return fmt.Errorf("保存 %s 后内容校验失败", filepath.Base(filePath))
	}
	return nil
}

func writeInPlace(filePath string, data []byte) error {
	var f *os.File
	if err := retryFileOp(func() error {
		var openErr error
		f, openErr = os.OpenFile(filePath, os.O_RDWR, 0o600)
		return openErr
	}); err != nil {
		return err
	}
	defer f.Close()
	if err := f.Truncate(0); err != nil {
		return err
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		return err
	}
	return f.Sync()
}

// AtomicWriteJSON 按同路径串行队列将结构体编码为格式化 JSON 并原子写入磁盘
func AtomicWriteJSON(filePath string, value any) error {
	buf, err := jsonMarshalNoEscapeIndent(value)
	if err != nil {
		return err
	}
	buf = append(buf, '\n')
	abs, err := filepath.Abs(filePath)
	if err != nil {
		abs = filepath.Clean(filePath)
	}
	muAny, _ := fileWriteQueues.LoadOrStore(abs, &sync.Mutex{})
	mu := muAny.(*sync.Mutex)
	mu.Lock()
	defer mu.Unlock()
	return AtomicWriteFile(abs, buf, 0o600)
}

func jsonMarshalNoEscapeIndent(value any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(value); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
}

// ValidateEpisodeForUpload 严格校验数据条目必须保持「任务名称/采集数据目录」两级结构
func ValidateEpisodeForUpload(row EpisodeRow) error {
	normID := strings.ReplaceAll(strings.TrimSpace(row.ID), "\\", "/")
	parts := strings.Split(normID, "/")
	if len(parts) != 2 {
		return fmt.Errorf("上传目录必须保持“任务名称/采集数据目录”的两级结构，不能上传根目录或无关目录")
	}
	for _, part := range parts {
		if part == "" || part == "." || part == ".." {
			return fmt.Errorf("上传目录必须保持“任务名称/采集数据目录”的两级结构，不能上传根目录或无关目录")
		}
	}
	dir := filepath.Clean(row.Directory)
	if parts[1] != row.UUID || filepath.Base(dir) != row.UUID || filepath.Base(filepath.Dir(dir)) != parts[0] {
		return fmt.Errorf("上传目录必须保持“任务名称/采集数据目录”的两级结构，不能上传根目录或无关目录")
	}
	return nil
}

// ValidUploadPrefix 校验云端下发的 OSS 前缀格式合法性
func ValidUploadPrefix(prefix string) bool {
	if !strings.HasSuffix(prefix, "/") || strings.HasPrefix(prefix, "/") {
		return false
	}
	for _, r := range prefix {
		if r == '\\' || r == ':' || r < 0x20 || r == 0x7f {
			return false
		}
	}
	trimmed := strings.TrimSuffix(prefix, "/")
	if trimmed == "" {
		return false
	}
	for seg := range strings.SplitSeq(trimmed, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return false
		}
	}
	return true
}

// ValidateUploadPath 验证待上传相对路径无符号链接且未逃逸出采集数据目录
func ValidateUploadPath(directory, relative string) (string, error) {
	rootReal, err := filepath.EvalSymlinks(directory)
	if err != nil {
		return "", err
	}
	parts := strings.Split(relative, "/")
	if len(parts) == 0 {
		return "", fmt.Errorf("上传文件路径无效")
	}
	for _, part := range parts {
		if part == "" || part == "." || part == ".." || strings.Contains(part, "\\") {
			return "", fmt.Errorf("上传文件路径无效")
		}
	}
	current := directory
	for i, part := range parts {
		current = filepath.Join(current, part)
		info, err := os.Lstat(current)
		if err != nil {
			return "", err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return "", fmt.Errorf("上传文件已被替换为链接或不支持的文件类型")
		}
		if i == len(parts)-1 {
			if !info.Mode().IsRegular() {
				return "", fmt.Errorf("上传文件已被替换为链接或不支持的文件类型")
			}
		} else if !info.IsDir() {
			return "", fmt.Errorf("上传文件已被替换为链接或不支持的文件类型")
		}
		realPath, err := filepath.EvalSymlinks(current)
		if err != nil {
			return "", err
		}
		rel, err := filepath.Rel(rootReal, realPath)
		if err != nil || rel == "" || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) || filepath.IsAbs(rel) {
			return "", fmt.Errorf("上传文件已离开采集目录")
		}
	}
	return current, nil
}

type hashCacheItem struct {
	key      string
	identity string
	hash     string
}

// HashCache 提供基于文件大小与纳秒修改时间的线程安全 SHA-256 LRU 缓存
type HashCache struct {
	mu    sync.Mutex
	max   int
	order *list.List
	items map[string]*list.Element
}

// NewHashCache 创建指定容量的文件哈希缓存（<=0 时使用默认 2048）
func NewHashCache(maxItems int) *HashCache {
	if maxItems <= 0 {
		maxItems = hashCacheMaxItems
	}
	return &HashCache{
		max:   maxItems,
		order: list.New(),
		items: make(map[string]*list.Element, maxItems),
	}
}

func (c *HashCache) get(path, identity string) (string, bool) {
	if c == nil {
		return "", false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	elem, ok := c.items[path]
	if !ok {
		return "", false
	}
	entry := elem.Value.(hashCacheItem)
	if entry.identity != identity {
		return "", false
	}
	c.order.MoveToFront(elem)
	return entry.hash, true
}

func (c *HashCache) put(path, identity, hash string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if elem, ok := c.items[path]; ok {
		elem.Value = hashCacheItem{key: path, identity: identity, hash: hash}
		c.order.MoveToFront(elem)
		return
	}
	elem := c.order.PushFront(hashCacheItem{key: path, identity: identity, hash: hash})
	c.items[path] = elem
	for c.order.Len() > c.max {
		back := c.order.Back()
		if back == nil {
			break
		}
		old := back.Value.(hashCacheItem)
		delete(c.items, old.key)
		c.order.Remove(back)
	}
}

func fileIdentityString(info os.FileInfo) string {
	return fmt.Sprintf("%d:%d", info.Size(), info.ModTime().UnixNano())
}

type hashGateAcquireFunc func(context.Context) (func(), error)

// errHashYielded 表示后台预哈希在读块期间检测到活跃任务需要读盘并主动释放门控锁
var errHashYielded = errors.New("后台预哈希主动让路")

// fileHashOptions 描述单文件 SHA-256 计算时的磁盘门控、让路信号与限速参数
type fileHashOptions struct {
	acquire     hashGateAcquireFunc // 可选：按物理盘串行化的门控函数
	shouldYield func() bool         // 可选：每读取一块前检测是否需要立刻中止并释放门控锁
	chunkPause  time.Duration       // 可选：后台预哈希每块读取后的 I/O 礼让间隔（<=0 不休眠）
}

// ComputeFileSHA256 计算文件 SHA-256 并在读写前后校验证明文件未被修改
func ComputeFileSHA256(ctx context.Context, filePath string, cache *HashCache) (string, error) {
	sum, _, err := computeFileSHA256WithOptions(ctx, filePath, cache, fileHashOptions{})
	return sum, err
}

func computeFileSHA256WithGate(ctx context.Context, filePath string, cache *HashCache, acquire hashGateAcquireFunc) (string, error) {
	sum, _, err := computeFileSHA256WithOptions(ctx, filePath, cache, fileHashOptions{acquire: acquire})
	return sum, err
}

func computeFileSHA256WithOptions(ctx context.Context, filePath string, cache *HashCache, opts fileHashOptions) (string, bool, error) {
	before, err := os.Lstat(filePath)
	if err != nil {
		return "", false, err
	}
	if before.Mode()&os.ModeSymlink != 0 || !before.Mode().IsRegular() {
		return "", false, fmt.Errorf("不支持的文件类型: %s", filePath)
	}
	identity := fileIdentityString(before)
	if cached, ok := cache.get(filePath, identity); ok {
		return cached, true, nil
	}
	if opts.shouldYield != nil && opts.shouldYield() {
		return "", false, errHashYielded
	}

	if opts.acquire != nil {
		release, err := opts.acquire(ctx)
		if err != nil {
			return "", false, err
		}
		defer release()
		if cached, ok := cache.get(filePath, identity); ok {
			return cached, true, nil
		}
		if opts.shouldYield != nil && opts.shouldYield() {
			return "", false, errHashYielded
		}
	}

	f, err := os.Open(filePath)
	if err != nil {
		return "", false, err
	}
	defer f.Close()

	h := sha256.New()
	bufPtr := hashBufPool.Get().(*[]byte)
	buf := *bufPtr
	defer hashBufPool.Put(bufPtr)
	for {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return "", false, err
			}
		}
		if opts.shouldYield != nil && opts.shouldYield() {
			return "", false, errHashYielded
		}
		n, rerr := f.Read(buf)
		if n > 0 {
			_, _ = h.Write(buf[:n])
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return "", false, rerr
		}
		if opts.chunkPause > 0 {
			if opts.shouldYield != nil && opts.shouldYield() {
				return "", false, errHashYielded
			}
			timer := time.NewTimer(opts.chunkPause)
			if ctx != nil {
				select {
				case <-ctx.Done():
					timer.Stop()
					return "", false, ctx.Err()
				case <-timer.C:
				}
			} else {
				<-timer.C
			}
		}
	}

	after, err := os.Lstat(filePath)
	if err != nil {
		return "", false, err
	}
	if fileIdentityString(after) != identity {
		return "", false, fmt.Errorf("读取期间文件发生变化，请重试")
	}

	sum := hex.EncodeToString(h.Sum(nil))
	cache.put(filePath, identity, sum)
	return sum, false, nil
}

// isFinMcapName 判断文件名或相对路径是否为目标 *FIN.mcap 文件（不区分大小写）
func isFinMcapName(name string) bool {
	return strings.HasSuffix(strings.ToLower(name), "fin.mcap")
}

// isExcludedUploadMcap 判断普通文件是否为需排除的非 *FIN.mcap 的 MCAP 文件（如 *.SYNC.mcap 等）
func isExcludedUploadMcap(name string) bool {
	lower := strings.ToLower(name)
	return strings.HasSuffix(lower, ".mcap") && !strings.HasSuffix(lower, "fin.mcap")
}

func isIgnoredUploadEntry(name string) bool {
	if strings.HasPrefix(name, ".") {
		return true
	}
	lower := strings.ToLower(name)
	switch lower {
	case "meta.before-qc.json", "thumbs.db", "desktop.ini", "__macosx", "node_modules", "log", "logs", "cache", "tmp", "temp":
		return true
	}
	for _, ext := range []string{".tmp", ".temp", ".bak", ".log", ".part", ".crdownload"} {
		if strings.HasSuffix(lower, ext) {
			return true
		}
	}
	return false
}

// manifestBuildOptions 描述单条数据目录清单构建选项
type manifestBuildOptions struct {
	acquire        hashGateAcquireFunc
	includeAllMcap bool // 为 true 时保留非 *FIN.mcap 的普通 .mcap 文件（兼容原版全目录清单）
}

// CreateManifest 扫描数据目录并生成与 MCAP Inspector 一致的 SHA-256 文件清单（默认仅保留 *FIN.mcap，排除其他 .mcap 文件）
func CreateManifest(ctx context.Context, directory string, cache *HashCache) ([]ManifestEntry, error) {
	manifest, _, err := createManifestWithOptions(ctx, directory, cache, manifestBuildOptions{})
	return manifest, err
}

func createManifestWithGate(ctx context.Context, directory string, cache *HashCache, acquire hashGateAcquireFunc) ([]ManifestEntry, error) {
	manifest, _, err := createManifestWithOptions(ctx, directory, cache, manifestBuildOptions{acquire: acquire})
	return manifest, err
}

func createManifestWithGateDetailed(ctx context.Context, directory string, cache *HashCache, acquire hashGateAcquireFunc) ([]ManifestEntry, bool, error) {
	return createManifestWithOptions(ctx, directory, cache, manifestBuildOptions{acquire: acquire})
}

// createFullManifestWithGate 生成单条数据目录的全量文件清单（不排除 *.SYNC.mcap 等其他普通 .mcap 文件），
// 用于兼容云端已按原版 MCAP-Inspector 登记过整目录清单的数据包。
func createFullManifestWithGate(ctx context.Context, directory string, cache *HashCache, acquire hashGateAcquireFunc) ([]ManifestEntry, bool, error) {
	return createManifestWithOptions(ctx, directory, cache, manifestBuildOptions{
		acquire:        acquire,
		includeAllMcap: true,
	})
}

func createManifestWithOptions(ctx context.Context, directory string, cache *HashCache, opts manifestBuildOptions) ([]ManifestEntry, bool, error) {
	acquire := opts.acquire
	type pendingFile struct {
		rel  string
		full string
		size int64
	}
	var pending []pendingFile

	var walk func(rel string) error
	walk = func(rel string) error {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		dirPath := directory
		if rel != "" {
			dirPath = filepath.Join(directory, filepath.FromSlash(rel))
		}
		entries, err := os.ReadDir(dirPath)
		if err != nil {
			return err
		}
		for _, entry := range entries {
			name := entry.Name()
			if name == failMarkerFile {
				return fmt.Errorf("数据目录包含不合格标记，禁止上传")
			}
			if isIgnoredUploadEntry(name) {
				continue
			}
			if !opts.includeAllMcap {
				if typ := entry.Type(); typ != 0 && typ&os.ModeSymlink == 0 && !typ.IsDir() && isExcludedUploadMcap(name) {
					continue
				}
			}
			childRel := name
			if rel != "" {
				childRel = rel + "/" + name
			}
			fullPath := filepath.Join(dirPath, name)
			info, err := os.Lstat(fullPath)
			if err != nil {
				return err
			}
			if info.Mode()&os.ModeSymlink != 0 {
				return fmt.Errorf("数据目录包含符号链接，禁止上传")
			}
			if info.IsDir() {
				if err := walk(childRel); err != nil {
					return err
				}
				continue
			}
			if !info.Mode().IsRegular() {
				return fmt.Errorf("数据目录包含不支持的文件类型")
			}
			if !opts.includeAllMcap && isExcludedUploadMcap(name) {
				continue
			}
			pending = append(pending, pendingFile{
				rel:  childRel,
				full: fullPath,
				size: info.Size(),
			})
		}
		return nil
	}

	if err := walk(""); err != nil {
		return nil, false, err
	}

	result := make([]ManifestEntry, len(pending))
	allCached := len(pending) > 0
	if len(pending) > 0 {
		workers := min(len(pending), 4)
		if acquire != nil {
			workers = 1
		}
		jobs := make(chan int, len(pending))
		for i := range pending {
			jobs <- i
		}
		close(jobs)

		var errMu sync.Mutex
		var firstErr error
		var wg sync.WaitGroup
		for range workers {
			wg.Go(func() {
				for idx := range jobs {
					errMu.Lock()
					failed := firstErr != nil
					errMu.Unlock()
					if failed {
						return
					}
					item := pending[idx]
					sum, hit, err := computeFileSHA256WithOptions(ctx, item.full, cache, fileHashOptions{acquire: acquire})
					if err != nil {
						errMu.Lock()
						if firstErr == nil {
							firstErr = err
						}
						errMu.Unlock()
						return
					}
					if !hit {
						errMu.Lock()
						allCached = false
						errMu.Unlock()
					}
					result[idx] = ManifestEntry{
						Path:   item.rel,
						Size:   item.size,
						SHA256: sum,
					}
				}
			})
		}
		wg.Wait()
		if firstErr != nil {
			return nil, false, firstErr
		}
	}

	sort.Slice(result, func(i, j int) bool {
		return result[i].Path < result[j].Path
	})
	return result, allCached, nil
}

// ComputeRecordingIdentity 生成用于核对上传回执的录制身份指纹
func ComputeRecordingIdentity(directory, finalFile string) (RecordingIdentity, error) {
	return computeRecordingIdentityWithInfo(directory, finalFile, nil)
}

func computeRecordingIdentityWithInfo(directory, finalFile string, info os.FileInfo) (RecordingIdentity, error) {
	if info == nil {
		var err error
		info, err = os.Stat(finalFile)
		if err != nil {
			return RecordingIdentity{}, err
		}
	}
	rel, err := filepath.Rel(directory, finalFile)
	if err != nil {
		return RecordingIdentity{}, err
	}
	var recHashPtr *string
	recPath := filepath.Join(directory, qcRecordFile)
	if recInfo, recErr := RegularFileInfo(recPath); recErr != nil {
		return RecordingIdentity{}, recErr
	} else if recInfo != nil {
		raw, readErr := os.ReadFile(recPath)
		if readErr != nil {
			return RecordingIdentity{}, readErr
		}
		sum := sha256.Sum256(raw)
		hexSum := hex.EncodeToString(sum[:])
		recHashPtr = &hexSum
	}
	return RecordingIdentity{
		FinalFile:    filepath.ToSlash(rel),
		Size:         info.Size(),
		MtimeMs:      float64(info.ModTime().UnixNano()) / 1e6,
		RecordSHA256: recHashPtr,
	}, nil
}

// ReadUploadReceipt 读取并校验数据目录下的 .qc_upload.json 回执，无效或不匹配则返回 nil
func ReadUploadReceipt(directory, finalFile string) (*UploadReceipt, error) {
	return readUploadReceiptWithInfo(directory, finalFile, nil)
}

func readUploadReceiptWithInfo(directory, finalFile string, info os.FileInfo) (*UploadReceipt, error) {
	receiptPath := filepath.Join(directory, uploadReceiptFile)
	rInfo, err := RegularFileInfo(receiptPath)
	if err != nil || rInfo == nil {
		return nil, err
	}
	raw, err := os.ReadFile(receiptPath)
	if err != nil {
		return nil, err
	}
	var receipt UploadReceipt
	if err := json.Unmarshal(raw, &receipt); err != nil {
		return nil, err
	}
	if receipt.Status != "complete" || receipt.UploadID == "" || receipt.Prefix == "" {
		return nil, nil
	}
	id, err := computeRecordingIdentityWithInfo(directory, finalFile, info)
	if err != nil {
		return nil, err
	}
	if !identitiesEqual(id, receipt.Identity) {
		return nil, nil
	}
	return &receipt, nil
}

func identitiesEqual(a, b RecordingIdentity) bool {
	if a.FinalFile != b.FinalFile || a.Size != b.Size {
		return false
	}
	// Node stat.mtimeMs 为 IEEE-754 浮点数，允许 1ms 内精度容差
	if math.Abs(a.MtimeMs-b.MtimeMs) >= 1.0 {
		return false
	}
	if (a.RecordSHA256 == nil) != (b.RecordSHA256 == nil) {
		return false
	}
	if a.RecordSHA256 != nil && *a.RecordSHA256 != *b.RecordSHA256 {
		return false
	}
	return true
}

// WriteUploadReceipt 原子写出 .qc_upload.json 上传完成回执
func WriteUploadReceipt(directory, finalFile string, conf UploadConfirmation) (UploadReceipt, error) {
	identity, err := ComputeRecordingIdentity(directory, finalFile)
	if err != nil {
		return UploadReceipt{}, err
	}
	completedAt := strings.TrimSpace(conf.CompletedAt)
	if completedAt == "" {
		completedAt = time.Now().UTC().Format(time.RFC3339Nano)
	}
	receipt := UploadReceipt{
		Status:      "complete",
		UploadID:    conf.UploadID,
		Prefix:      conf.Prefix,
		CompletedAt: completedAt,
		Identity:    identity,
	}
	if err := AtomicWriteJSON(filepath.Join(directory, uploadReceiptFile), receipt); err != nil {
		return UploadReceipt{}, err
	}
	return receipt, nil
}

// ManifestEqual 判断两份本地清单文件集合及内容哈希是否完全一致
func ManifestEqual(a, b []ManifestEntry) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
