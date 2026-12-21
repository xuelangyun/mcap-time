package server

import (
	"bytes"
	"container/list"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"image"
	"image/color"
	"image/jpeg"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/foxglove/mcap/go/mcap"
)

const (
	maxVideoFrameBytes    = 32 << 20  // 单帧图像最大允许字节数（32 MiB）
	maxProtobufRecurseDep = 4         // Protobuf 嵌套消息最大递归深度
	mp4CacheMaxEntries    = 8         // 内存中最多缓存的 MP4 条目数（支持 4 路并行质检缓存）
	mp4CacheMaxTotalBytes = 256 << 20 // 内存 MP4 缓存总字节上限（256 MiB）
)

var (
	jpegMagic = []byte{0xFF, 0xD8, 0xFF}
	pngMagic  = []byte{0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A}
)

// mediaFrame 表示从单条 MCAP 消息中提取出的图像或视频帧
type mediaFrame struct {
	kind     string // 媒体类型（image / video）
	codec    string // 编码格式（jpeg / png / webp / h264 / h265）
	mimeType string // MIME 类型（image/jpeg 等）
	data     []byte // 帧负载字节
}

// videoProbeResponse 描述 /api/video/probe 的探测结果
type videoProbeResponse struct {
	Mode            string `json:"mode"`            // 前端播放模式（mp4 / mjpeg）
	Topic           string `json:"topic,omitempty"` // 实际选中的视频 Topic（auto 模式下返回）
	Schema          string `json:"schema"`          // 通道 Schema 名称
	Encoding        string `json:"encoding"`        // 通道消息编码（protobuf / cdr / ros1msg 等）
	Codec           string `json:"codec"`           // 识别出的视频或图像编码（h264 / h265 / jpeg / png / webp）
	FFmpegAvailable bool   `json:"ffmpegAvailable"` // 本机是否存在可用的 ffmpeg 转码工具
}

// mp4CacheKey 唯一标识单个 MCAP Topic 的封装 MP4 缓存项
type mp4CacheKey struct {
	filePath  string // MCAP 文件绝对路径
	modNano   int64  // 文件修改时间（纳秒）
	fileSize  int64  // 文件大小（字节）
	topic     string // 视频 Topic 名称
	transcode string // 可选转码目标（空或 h264）
}

// mp4CacheEntry 保存缓存中的 MP4 字节与最近访问链表节点
type mp4CacheEntry struct {
	key     mp4CacheKey // 缓存键
	data    []byte      // 完整 MP4 字节
	modTime time.Time   // 源文件修改时间
}

// mp4LRUCache 维护固定条目数与总字节上限的 MP4 内存缓存
type mp4LRUCache struct {
	mu       sync.Mutex
	ll       *list.List
	items    map[mp4CacheKey]*list.Element
	curBytes int64
}

// newMP4LRUCache 创建 MP4 LRU 缓存实例
func newMP4LRUCache() *mp4LRUCache {
	return &mp4LRUCache{
		ll:    list.New(),
		items: make(map[mp4CacheKey]*list.Element, mp4CacheMaxEntries),
	}
}

// get 从缓存查询命中项并提升至队首
func (c *mp4LRUCache) get(key mp4CacheKey) ([]byte, time.Time, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if elem, ok := c.items[key]; ok {
		c.ll.MoveToFront(elem)
		entry := elem.Value.(*mp4CacheEntry)
		return entry.data, entry.modTime, true
	}
	return nil, time.Time{}, false
}

// put 写入 MP4 缓存并按条目数与内存上限淘汰最久未用项
func (c *mp4LRUCache) put(key mp4CacheKey, data []byte, modTime time.Time) {
	if int64(len(data)) > mp4CacheMaxTotalBytes {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	if elem, ok := c.items[key]; ok {
		c.ll.MoveToFront(elem)
		entry := elem.Value.(*mp4CacheEntry)
		c.curBytes -= int64(len(entry.data))
		entry.data = data
		entry.modTime = modTime
		c.curBytes += int64(len(data))
	} else {
		entry := &mp4CacheEntry{key: key, data: data, modTime: modTime}
		elem := c.ll.PushFront(entry)
		c.items[key] = elem
		c.curBytes += int64(len(data))
	}

	for c.ll.Len() > mp4CacheMaxEntries || c.curBytes > mp4CacheMaxTotalBytes {
		tail := c.ll.Back()
		if tail == nil {
			break
		}
		c.ll.Remove(tail)
		entry := tail.Value.(*mp4CacheEntry)
		delete(c.items, entry.key)
		c.curBytes -= int64(len(entry.data))
	}
}

var globalMP4Cache = newMP4LRUCache()

// registerVideoPlayback 注册 MCAP 视频探测与播放路由
func registerVideoPlayback(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/video/probe", probeMCAPVideo)
	mux.HandleFunc("GET /api/video/play", playMCAPVideo)
}

// openValidatedMCAPReader 校验并打开本地 .mcap 文件及对应 Reader（topic 为空或 auto/left_eye 时自动选左眼）
func openValidatedMCAPReader(filePath string, topic string) (*os.File, os.FileInfo, *mcap.Reader, string, error) {
	if filePath == "" {
		return nil, nil, nil, "", errors.New("缺少 MCAP 文件路径")
	}
	if !strings.EqualFold(filepath.Ext(filePath), ".mcap") {
		return nil, nil, nil, "", errors.New("仅支持播放 .mcap 文件")
	}
	info, err := os.Stat(filePath)
	if err != nil || !info.Mode().IsRegular() {
		return nil, nil, nil, "", os.ErrNotExist
	}
	f, err := os.Open(filePath)
	if err != nil {
		return nil, nil, nil, "", fmt.Errorf("打开 MCAP 文件失败: %w", err)
	}
	reader, err := mcap.NewReader(f)
	if err != nil {
		_ = f.Close()
		return nil, nil, nil, "", fmt.Errorf("读取 MCAP 失败: %w", err)
	}
	resolvedTopic := strings.TrimSpace(topic)
	lowerTopic := strings.ToLower(resolvedTopic)
	if resolvedTopic == "" || lowerTopic == "auto" || lowerTopic == "left_eye" {
		resolvedTopic, err = resolveLeftEyeTopic(reader)
		if err != nil {
			reader.Close()
			_ = f.Close()
			return nil, nil, nil, "", err
		}
	}
	return f, info, reader, resolvedTopic, nil
}

// resolveLeftEyeTopic 仅通过 MCAP Summary Channels 快速定位左眼视频 Topic（零数据块遍历）
func resolveLeftEyeTopic(reader *mcap.Reader) (string, error) {
	info, err := reader.Info()
	if err != nil || info == nil || len(info.Channels) == 0 {
		return "", errors.New("无法读取 MCAP 通道索引，未找到可播放视频 Topic")
	}
	seen := make(map[string]struct{}, len(info.Channels))
	topics := make([]string, 0, len(info.Channels))
	for _, ch := range info.Channels {
		if ch == nil || ch.Topic == "" {
			continue
		}
		lower := strings.ToLower(ch.Topic)
		if strings.Contains(lower, "image_rect_raw") {
			continue
		}
		isVideoTopic := strings.Contains(lower, "/video") ||
			strings.Contains(lower, "compressed") ||
			strings.Contains(lower, "color") ||
			strings.Contains(lower, "image") ||
			strings.Contains(lower, "cam_")
		if !isVideoTopic {
			continue
		}
		if _, ok := seen[ch.Topic]; ok {
			continue
		}
		seen[ch.Topic] = struct{}{}
		topics = append(topics, ch.Topic)
	}
	if len(topics) == 0 {
		return "", errors.New("MCAP 中未找到可播放的视频 Topic")
	}
	sort.Strings(topics)

	// 1. 精确匹配标准头部左眼视频 Topic
	for _, t := range topics {
		if strings.EqualFold(t, "/cam_head_f/stereo_color_l/video") {
			return t, nil
		}
	}
	// 2. 匹配左眼关键词
	for _, t := range topics {
		lower := strings.ToLower(t)
		if strings.Contains(lower, "stereo_color_l") || strings.Contains(lower, "left_color") || strings.Contains(lower, "left_eye") {
			return t, nil
		}
	}
	// 3. 匹配头部主视频 Topic
	for _, t := range topics {
		lower := strings.ToLower(t)
		if strings.Contains(lower, "/cam_head_f/") && strings.Contains(lower, "/video") {
			return t, nil
		}
	}
	// 4. 回退任意包含 /video 的 Topic，最后取字典序第一个
	for _, t := range topics {
		if strings.Contains(strings.ToLower(t), "/video") {
			return t, nil
		}
	}
	return topics[0], nil
}

// probeFirstTopicFrame 读取指定 Topic 的首条可解码视频/图像消息以确定播放方式
func probeFirstTopicFrame(reader *mcap.Reader, topic string) (videoProbeResponse, mediaFrame, error) {
	messages, err := reader.Messages(mcap.WithTopics([]string{topic}), mcap.UsingIndex(true))
	if err != nil {
		return videoProbeResponse{}, mediaFrame{}, fmt.Errorf("初始化视频消息读取失败: %w", err)
	}

	var msg mcap.Message
	matchedMsgs := 0
	var lastSchema, lastEncoding string
	var lastErr error

	for {
		schema, channel, next, nextErr := messages.NextInto(&msg)
		if errors.Is(nextErr, io.EOF) {
			break
		}
		if nextErr != nil {
			return videoProbeResponse{}, mediaFrame{}, fmt.Errorf("读取 MCAP 视频消息失败: %w", nextErr)
		}
		if channel == nil || next == nil || channel.Topic != topic {
			continue
		}
		matchedMsgs++
		lastEncoding = channel.MessageEncoding
		if schema != nil {
			lastSchema = schema.Name
		}

		frame, decodeErr := extractMediaFrame(next.Data, lastSchema, lastEncoding)
		if decodeErr != nil {
			lastErr = decodeErr
			continue
		}
		mode := "mjpeg"
		if frame.kind == "video" {
			mode = "mp4"
		}
		return videoProbeResponse{
			Mode:            mode,
			Schema:          lastSchema,
			Encoding:        lastEncoding,
			Codec:           frame.codec,
			FFmpegAvailable: detectFFmpeg() != "",
		}, frame, nil
	}

	if matchedMsgs == 0 {
		return videoProbeResponse{}, mediaFrame{}, fmt.Errorf("Topic %s 中未找到任何视频消息", topic)
	}
	reason := "未识别到支持的视频/图像编码"
	if lastErr != nil {
		reason = lastErr.Error()
	}
	return videoProbeResponse{}, mediaFrame{}, fmt.Errorf("无法解析 Topic %s（schema: %s, encoding: %s）: %s", topic, lastSchema, lastEncoding, reason)
}

// probeAndCollectVideoSamples 在同一次索引遍历中确定播放模式并收集 MP4 样本。
// 首条可解码消息为图像时立即返回，MJPEG 仍由后续流式读取器处理。
func probeAndCollectVideoSamples(ctx context.Context, reader *mcap.Reader, topic string) (videoProbeResponse, []videoSample, error) {
	messages, err := reader.Messages(mcap.WithTopics([]string{topic}), mcap.UsingIndex(true))
	if err != nil {
		return videoProbeResponse{}, nil, fmt.Errorf("初始化视频消息读取失败: %w", err)
	}

	var msg mcap.Message
	matchedMsgs := 0
	var lastSchema, lastEncoding string
	var lastErr error
	var samples []videoSample
	var probe videoProbeResponse
	collecting := false

	for {
		select {
		case <-ctx.Done():
			return videoProbeResponse{}, nil, ctx.Err()
		default:
		}
		schema, channel, next, nextErr := messages.NextInto(&msg)
		if errors.Is(nextErr, io.EOF) {
			break
		}
		if nextErr != nil {
			return videoProbeResponse{}, nil, fmt.Errorf("读取 MCAP 视频消息失败: %w", nextErr)
		}
		if channel == nil || next == nil || channel.Topic != topic {
			continue
		}
		matchedMsgs++
		lastEncoding = channel.MessageEncoding
		lastSchema = ""
		if schema != nil {
			lastSchema = schema.Name
		}

		frame, decodeErr := extractMediaFrame(next.Data, lastSchema, lastEncoding)
		if decodeErr != nil {
			lastErr = decodeErr
			continue
		}

		if !collecting {
			if frame.kind != "video" {
				return videoProbeResponse{
					Mode: "mjpeg", Schema: lastSchema, Encoding: lastEncoding,
					Codec: frame.codec, FFmpegAvailable: detectFFmpeg() != "",
				}, nil, nil
			}
			probe = videoProbeResponse{
				Mode: "mp4", Schema: lastSchema, Encoding: lastEncoding,
				Codec: frame.codec, FFmpegAvailable: detectFFmpeg() != "",
			}
			collecting = true
			samples = make([]videoSample, 0, 512)
		}
		if frame.kind == "video" && len(frame.data) > 0 {
			samples = append(samples, videoSample{
				logTimeNS: next.LogTime,
				data:      append([]byte(nil), frame.data...),
			})
		}
	}

	if !collecting {
		if matchedMsgs == 0 {
			return videoProbeResponse{}, nil, fmt.Errorf("Topic %s 中未找到任何视频消息", topic)
		}
		reason := "未识别到支持的视频/图像编码"
		if lastErr != nil {
			reason = lastErr.Error()
		}
		return videoProbeResponse{}, nil, fmt.Errorf("无法解析 Topic %s（schema: %s, encoding: %s）: %s", topic, lastSchema, lastEncoding, reason)
	}
	return probe, samples, nil
}

// probeMCAPVideo 探测指定 MCAP 文件内 Topic 的视频编码和推荐播放模式
func probeMCAPVideo(w http.ResponseWriter, r *http.Request) {
	filePath := strings.TrimSpace(r.URL.Query().Get("file"))
	topic := strings.TrimSpace(r.URL.Query().Get("topic"))

	f, _, reader, resolvedTopic, err := openValidatedMCAPReader(filePath, topic)
	if err != nil {
		status := http.StatusBadRequest
		msg := err.Error()
		if errors.Is(err, os.ErrNotExist) {
			status = http.StatusNotFound
			msg = "MCAP 文件不存在或不可访问"
		}
		writeJSON(w, status, errorResponse{Error: msg})
		return
	}
	defer f.Close()
	defer reader.Close()

	probe, _, err := probeFirstTopicFrame(reader, resolvedTopic)
	if err != nil {
		writeJSON(w, http.StatusUnprocessableEntity, errorResponse{Error: err.Error()})
		return
	}
	probe.Topic = resolvedTopic
	writeJSON(w, http.StatusOK, probe)
}

// playMCAPVideo 根据 Topic 编码输出 MP4（H.264/H.265）或 MJPEG 视频流
func playMCAPVideo(w http.ResponseWriter, r *http.Request) {
	filePath := strings.TrimSpace(r.URL.Query().Get("file"))
	topic := strings.TrimSpace(r.URL.Query().Get("topic"))
	transcode := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("transcode")))

	f, info, reader, resolvedTopic, err := openValidatedMCAPReader(filePath, topic)
	if err != nil {
		status := http.StatusBadRequest
		msg := err.Error()
		if errors.Is(err, os.ErrNotExist) {
			status = http.StatusNotFound
			msg = "MCAP 文件不存在或不可访问"
		}
		http.Error(w, msg, status)
		return
	}
	defer f.Close()
	defer reader.Close()

	cacheKey := mp4CacheKey{
		filePath: filePath, modNano: info.ModTime().UnixNano(),
		fileSize: info.Size(), topic: resolvedTopic, transcode: transcode,
	}
	if cached, modTime, ok := globalMP4Cache.get(cacheKey); ok {
		w.Header().Set("Content-Type", "video/mp4")
		w.Header().Set("Cache-Control", "no-store")
		http.ServeContent(w, r, filepath.Base(filePath)+".mp4", modTime, bytes.NewReader(cached))
		return
	}

	probe, samples, err := probeAndCollectVideoSamples(r.Context(), reader, resolvedTopic)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return
		}
		http.Error(w, err.Error(), http.StatusUnprocessableEntity)
		return
	}

	if probe.Mode == "mp4" {
		serveMCAPAsMP4(w, r, f, info, filePath, resolvedTopic, probe.Codec, transcode, samples)
		return
	}

	// 重新从起点打开带索引读取器以流式输出 MJPEG 帧
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		http.Error(w, "重置 MCAP 文件偏移失败: "+err.Error(), http.StatusInternalServerError)
		return
	}
	streamReader, err := mcap.NewReader(f)
	if err != nil {
		http.Error(w, "重新初始化 MCAP 读取器失败: "+err.Error(), http.StatusInternalServerError)
		return
	}
	defer streamReader.Close()

	streamMJPEG(w, r, streamReader, topic)
}

// serveMCAPAsMP4 将 MCAP 中的 H.264/H.265 样本封装为 MP4（支持缓存、可选转码与 Range 拖动）
func serveMCAPAsMP4(w http.ResponseWriter, r *http.Request, f *os.File, info os.FileInfo, filePath string, topic string, codec string, transcode string, samples []videoSample) {
	cacheKey := mp4CacheKey{
		filePath:  filePath,
		modNano:   info.ModTime().UnixNano(),
		fileSize:  info.Size(),
		topic:     topic,
		transcode: transcode,
	}
	if cached, modTime, ok := globalMP4Cache.get(cacheKey); ok {
		w.Header().Set("Content-Type", "video/mp4")
		w.Header().Set("Cache-Control", "no-store")
		http.ServeContent(w, r, filepath.Base(filePath)+".mp4", modTime, bytes.NewReader(cached))
		return
	}

	// 若未开启转码但原始 H.265 已缓存，则可直接复用原始 MP4 作为转码输入
	var mp4Bytes []byte
	if transcode == "h264" && codec == "h265" {
		rawKey := cacheKey
		rawKey.transcode = ""
		if rawMP4, _, ok := globalMP4Cache.get(rawKey); ok {
			mp4Bytes = rawMP4
		}
	}

	if mp4Bytes == nil && samples == nil {
		if _, err := f.Seek(0, io.SeekStart); err != nil {
			http.Error(w, "重置 MCAP 文件偏移失败: "+err.Error(), http.StatusInternalServerError)
			return
		}
		reader, err := mcap.NewReader(f)
		if err != nil {
			http.Error(w, "读取 MCAP 失败: "+err.Error(), http.StatusBadRequest)
			return
		}
		defer reader.Close()

		messages, err := reader.Messages(mcap.WithTopics([]string{topic}), mcap.UsingIndex(true))
		if err != nil {
			http.Error(w, "初始化视频消息读取失败: "+err.Error(), http.StatusBadRequest)
			return
		}

		samples := make([]videoSample, 0, 512)
		var msg mcap.Message
		for {
			select {
			case <-r.Context().Done():
				return
			default:
			}
			schema, channel, next, nextErr := messages.NextInto(&msg)
			if errors.Is(nextErr, io.EOF) {
				break
			}
			if nextErr != nil {
				http.Error(w, "读取 MCAP 视频消息失败: "+nextErr.Error(), http.StatusBadRequest)
				return
			}
			if channel == nil || next == nil || channel.Topic != topic {
				continue
			}
			schemaName := ""
			if schema != nil {
				schemaName = schema.Name
			}
			frame, err := extractMediaFrame(next.Data, schemaName, channel.MessageEncoding)
			if err != nil || frame.kind != "video" || len(frame.data) == 0 {
				continue
			}
			// NextInto 会复用底层缓冲区，必须拷贝样本字节
			payloadCopy := append([]byte(nil), frame.data...)
			samples = append(samples, videoSample{
				logTimeNS: next.LogTime,
				data:      payloadCopy,
			})
		}

		built, err := buildMP4FromSamples(codec, samples)
		if err != nil {
			http.Error(w, "封装 MP4 视频失败: "+err.Error(), http.StatusUnprocessableEntity)
			return
		}
		mp4Bytes = built

		rawKey := cacheKey
		rawKey.transcode = ""
		globalMP4Cache.put(rawKey, mp4Bytes, info.ModTime())
	}

	if mp4Bytes == nil {
		built, err := buildMP4FromSamples(codec, samples)
		if err != nil {
			http.Error(w, "封装 MP4 视频失败: "+err.Error(), http.StatusUnprocessableEntity)
			return
		}
		mp4Bytes = built
		rawKey := cacheKey
		rawKey.transcode = ""
		globalMP4Cache.put(rawKey, mp4Bytes, info.ModTime())
	}

	if transcode == "h264" && codec == "h265" {
		converted, err := transcodeMP4ToH264(r.Context(), mp4Bytes)
		if err != nil {
			http.Error(w, err.Error(), http.StatusUnprocessableEntity)
			return
		}
		mp4Bytes = converted
		globalMP4Cache.put(cacheKey, mp4Bytes, info.ModTime())
	}

	w.Header().Set("Content-Type", "video/mp4")
	w.Header().Set("Cache-Control", "no-store")
	http.ServeContent(w, r, filepath.Base(filePath)+".mp4", info.ModTime(), bytes.NewReader(mp4Bytes))
}

// streamMJPEG 以 multipart/x-mixed-replace 格式按采集间隔推送图像帧
func streamMJPEG(w http.ResponseWriter, r *http.Request, reader *mcap.Reader, topic string) {
	messages, err := reader.Messages(mcap.WithTopics([]string{topic}), mcap.UsingIndex(true))
	if err != nil {
		http.Error(w, "初始化视频消息读取失败: "+err.Error(), http.StatusBadRequest)
		return
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "当前 HTTP 服务不支持视频流", http.StatusInternalServerError)
		return
	}

	const boundary = "mcapframe"
	var msg mcap.Message
	var previousTime uint64
	headersSent := false
	matchedMsgs := 0
	var lastEncoding string
	var lastDecodeErr error

	for {
		schema, channel, next, nextErr := messages.NextInto(&msg)
		if errors.Is(nextErr, io.EOF) {
			break
		}
		if nextErr != nil {
			if !headersSent {
				http.Error(w, "读取 MCAP 视频消息失败: "+nextErr.Error(), http.StatusBadRequest)
			}
			return
		}
		if channel == nil || next == nil || channel.Topic != topic {
			continue
		}
		matchedMsgs++
		lastEncoding = channel.MessageEncoding
		schemaName := ""
		if schema != nil {
			schemaName = schema.Name
		}

		frame, decodeErr := extractMediaFrame(next.Data, schemaName, channel.MessageEncoding)
		if decodeErr != nil {
			lastDecodeErr = decodeErr
			continue
		}
		if frame.kind != "image" || len(frame.data) == 0 || len(frame.data) > maxVideoFrameBytes {
			lastDecodeErr = errors.New("图像帧无效或超出大小限制")
			continue
		}

		// 仅在首帧解码成功后再写入流响应头，避免失败时无法返回错误状态码
		if !headersSent {
			w.Header().Set("Content-Type", "multipart/x-mixed-replace; boundary="+boundary)
			w.Header().Set("Cache-Control", "no-store, no-cache, must-revalidate")
			w.Header().Set("X-Accel-Buffering", "no")
			headersSent = true
		}

		if previousTime > 0 && next.LogTime > previousTime {
			delay := min(time.Duration(next.LogTime-previousTime), 2*time.Second)
			timer := time.NewTimer(delay)
			select {
			case <-r.Context().Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
		previousTime = next.LogTime

		if _, err := fmt.Fprintf(w, "--%s\r\nContent-Type: %s\r\nContent-Length: %d\r\n\r\n", boundary, frame.mimeType, len(frame.data)); err != nil {
			return
		}
		if _, err := w.Write(frame.data); err != nil {
			return
		}
		if _, err := io.WriteString(w, "\r\n"); err != nil {
			return
		}
		flusher.Flush()
		select {
		case <-r.Context().Done():
			return
		default:
		}
	}

	if !headersSent {
		if matchedMsgs == 0 {
			http.Error(w, fmt.Sprintf("Topic %s 中未找到任何视频消息", topic), http.StatusUnprocessableEntity)
			return
		}
		errMsg := "未识别到可播放的图像帧"
		if lastDecodeErr != nil {
			errMsg = lastDecodeErr.Error()
		}
		http.Error(w, fmt.Sprintf("无法解码 Topic %s（编码: %s）的图像帧: %s", topic, lastEncoding, errMsg), http.StatusUnprocessableEntity)
	}
}

// extractMediaFrame 按通道 Schema 与 MessageEncoding 提取图像帧或 H.264/H.265 视频帧
func extractMediaFrame(data []byte, schemaName string, rawEncoding string) (mediaFrame, error) {
	lowerEnc := strings.ToLower(strings.TrimSpace(rawEncoding))
	lowerSchema := strings.ToLower(strings.TrimSpace(schemaName))
	var primaryErr error

	switch lowerEnc {
	case "protobuf":
		frame, err := extractProtobufMedia(data, lowerSchema, 0)
		if err == nil {
			return frame, nil
		}
		primaryErr = err
	case "cdr", "ros1msg":
		isCDR := lowerEnc == "cdr"
		if isRawImageSchema(lowerSchema) {
			frame, err := decodeROSRawImage(data, isCDR)
			if err == nil {
				return frame, nil
			}
			primaryErr = err
		} else {
			frame, err := decodeROSCompressedMedia(data, isCDR, lowerSchema)
			if err == nil {
				return frame, nil
			}
			primaryErr = err
		}
	}

	// 兜底：直接检测字节流中的图像魔数或 Annex-B 视频起始码
	if imgBytes, codec, mimeType, ok := detectEmbeddedImage(data); ok {
		return mediaFrame{kind: "image", codec: codec, mimeType: mimeType, data: imgBytes}, nil
	}
	if hasAnnexBStartCode(data) {
		if codec := inferH26xCodecFromNALUs(splitAnnexBNALUs(data)); codec != "" {
			return mediaFrame{kind: "video", codec: codec, data: data}, nil
		}
	}
	if primaryErr != nil {
		return mediaFrame{}, primaryErr
	}
	return mediaFrame{}, fmt.Errorf("暂不支持的消息格式（schema=%s, encoding=%s）", schemaName, rawEncoding)
}

// isRawImageSchema 判断 Schema 是否为未压缩的原始图像消息
func isRawImageSchema(lowerSchema string) bool {
	if strings.Contains(lowerSchema, "compressed") || strings.Contains(lowerSchema, "video") {
		return false
	}
	return strings.HasSuffix(lowerSchema, "/image") || strings.HasSuffix(lowerSchema, ".image") || strings.Contains(lowerSchema, "msg/image")
}

// extractProtobufMedia 递归解析 Protobuf wire-format，提取图像或 H.264/H.265 视频字节
func extractProtobufMedia(data []byte, lowerSchema string, depth int) (mediaFrame, error) {
	if depth > maxProtobufRecurseDep {
		return mediaFrame{}, errors.New("Protobuf 嵌套层级过深")
	}

	var payloads [][]byte
	var formatHint string

	offset := 0
	for offset < len(data) {
		tag, n := binary.Uvarint(data[offset:])
		if n <= 0 {
			return mediaFrame{}, errors.New("Protobuf tag varint 非法")
		}
		offset += n
		wireType := tag & 0x7

		switch wireType {
		case 0:
			_, vn := binary.Uvarint(data[offset:])
			if vn <= 0 {
				return mediaFrame{}, errors.New("Protobuf varint 字段截断")
			}
			offset += vn
		case 1:
			if len(data)-offset < 8 {
				return mediaFrame{}, errors.New("Protobuf 64-bit 字段截断")
			}
			offset += 8
		case 2:
			length, ln := binary.Uvarint(data[offset:])
			if ln <= 0 {
				return mediaFrame{}, errors.New("Protobuf length 字段非法")
			}
			offset += ln
			if length > uint64(len(data)-offset) {
				return mediaFrame{}, errors.New("Protobuf length 字段越界")
			}
			payload := data[offset : offset+int(length)]
			offset += int(length)

			if len(payload) > 0 && len(payload) <= 64 && utf8.Valid(payload) {
				if hint := parseCodecHint(string(payload)); hint != "" {
					formatHint = hint
				}
			}
			if codec, mimeType, ok := matchImageMagicPrefix(payload); ok && len(payload) <= maxVideoFrameBytes {
				return mediaFrame{kind: "image", codec: codec, mimeType: mimeType, data: payload}, nil
			}
			payloads = append(payloads, payload)
		case 5:
			if len(data)-offset < 4 {
				return mediaFrame{}, errors.New("Protobuf 32-bit 字段截断")
			}
			offset += 4
		default:
			return mediaFrame{}, fmt.Errorf("不支持的 Protobuf wire type: %d", wireType)
		}
	}

	// 优先识别当前层中的视频码流负载，其次递归检查嵌套子消息
	for _, payload := range payloads {
		if frame, ok := classifyVideoPayload(payload, formatHint, lowerSchema); ok {
			return frame, nil
		}
	}
	for _, payload := range payloads {
		if frame, err := extractProtobufMedia(payload, lowerSchema, depth+1); err == nil {
			return frame, nil
		}
	}
	return mediaFrame{}, errors.New("Protobuf 消息中未找到支持的图像或 H.264/H.265 视频字段")
}

// decodeROSCompressedMedia 解析 ROS 1 / ROS 2 CDR 格式的 CompressedImage 或 CompressedVideo 消息
func decodeROSCompressedMedia(data []byte, cdr bool, lowerSchema string) (mediaFrame, error) {
	offset := 0
	if cdr {
		if len(data) < 4 {
			return mediaFrame{}, errors.New("CDR encapsulation header 缺失")
		}
		offset = 4
	} else {
		if len(data) < 4 {
			return mediaFrame{}, errors.New("ROS1 Header.seq 缺失")
		}
		offset = 4
	}

	readStringAt := func(pos int) (string, int, error) {
		if len(data)-pos < 4 {
			return "", pos, errors.New("字符串长度字段缺失")
		}
		n := uint64(binary.LittleEndian.Uint32(data[pos : pos+4]))
		pos += 4
		if n > uint64(len(data)-pos) {
			return "", pos, errors.New("字符串长度越界")
		}
		val := strings.TrimRight(string(data[pos:pos+int(n)]), "\x00")
		pos += int(n)
		if cdr {
			pos = (pos + 3) &^ 3
		}
		return val, pos, nil
	}

	readBytesAt := func(pos int) ([]byte, int, error) {
		if len(data)-pos < 4 {
			return nil, pos, errors.New("字节数组长度字段缺失")
		}
		n := uint64(binary.LittleEndian.Uint32(data[pos : pos+4]))
		pos += 4
		if n == 0 || n > uint64(len(data)-pos) || n > maxVideoFrameBytes {
			return nil, pos, errors.New("字节数组长度非法")
		}
		blob := data[pos : pos+int(n)]
		pos += int(n)
		if cdr {
			pos = (pos + 3) &^ 3
		}
		return blob, pos, nil
	}

	// 跳过 timestamp（8 字节）与 frame_id
	if len(data)-offset < 8 {
		return mediaFrame{}, errors.New("消息 Header 时间戳缺失")
	}
	offset += 8
	_, offset, err := readStringAt(offset)
	if err != nil {
		return mediaFrame{}, fmt.Errorf("解析 frame_id 失败: %w", err)
	}

	// 兼容两种字段顺序：
	// 1) foxglove CompressedVideo: uint8[] data + string format
	// 2) sensor_msgs CompressedImage / 自定义 Video: string format + uint8[] data
	tryFormatThenData := func() (string, []byte, error) {
		fmtStr, pos, err := readStringAt(offset)
		if err != nil {
			return "", nil, err
		}
		if len(fmtStr) > 64 || !utf8.ValidString(fmtStr) {
			return "", nil, errors.New("非有效 format 字符串")
		}
		blob, _, err := readBytesAt(pos)
		if err != nil {
			return "", nil, err
		}
		return fmtStr, blob, nil
	}

	tryDataThenFormat := func() (string, []byte, error) {
		blob, pos, err := readBytesAt(offset)
		if err != nil {
			return "", nil, err
		}
		fmtStr := ""
		if len(data)-pos >= 4 {
			if s, _, err := readStringAt(pos); err == nil && utf8.ValidString(s) {
				fmtStr = s
			}
		}
		return fmtStr, blob, nil
	}

	var formatStr string
	var payload []byte
	if strings.Contains(lowerSchema, "compressedvideo") {
		formatStr, payload, err = tryDataThenFormat()
		if err != nil {
			formatStr, payload, err = tryFormatThenData()
		}
	} else {
		formatStr, payload, err = tryFormatThenData()
		if err != nil {
			formatStr, payload, err = tryDataThenFormat()
		}
	}
	if err != nil {
		return mediaFrame{}, err
	}

	return buildMediaFrameFromFormatAndPayload(formatStr, payload, lowerSchema)
}

// decodeROSRawImage 解析 ROS 1 / ROS 2 CDR 原始 Image 消息并编码为 JPEG
func decodeROSRawImage(data []byte, cdr bool) (mediaFrame, error) {
	offset := 4
	if len(data) < 4 {
		return mediaFrame{}, errors.New("Image 消息头部缺失")
	}

	readString := func() (string, error) {
		if len(data)-offset < 4 {
			return "", errors.New("Image 字符串长度缺失")
		}
		n := uint64(binary.LittleEndian.Uint32(data[offset : offset+4]))
		offset += 4
		if n > uint64(len(data)-offset) {
			return "", errors.New("Image 字符串越界")
		}
		s := strings.TrimRight(string(data[offset:offset+int(n)]), "\x00")
		offset += int(n)
		if cdr {
			offset = (offset + 3) &^ 3
		}
		return s, nil
	}

	if len(data)-offset < 8 {
		return mediaFrame{}, errors.New("Image 时间戳缺失")
	}
	offset += 8
	if _, err := readString(); err != nil {
		return mediaFrame{}, err
	}
	if len(data)-offset < 8 {
		return mediaFrame{}, errors.New("Image 宽高字段缺失")
	}
	height := int(binary.LittleEndian.Uint32(data[offset : offset+4]))
	width := int(binary.LittleEndian.Uint32(data[offset+4 : offset+8]))
	offset += 8

	encoding, err := readString()
	if err != nil {
		return mediaFrame{}, err
	}
	if len(data)-offset < 1 {
		return mediaFrame{}, errors.New("Image is_bigendian 缺失")
	}
	offset++
	if cdr {
		offset = (offset + 3) &^ 3
	}
	if len(data)-offset < 8 {
		return mediaFrame{}, errors.New("Image step 与数据长度缺失")
	}
	step := int(binary.LittleEndian.Uint32(data[offset : offset+4]))
	rawLen := int(binary.LittleEndian.Uint32(data[offset+4 : offset+8]))
	offset += 8
	if width <= 0 || height <= 0 || rawLen <= 0 || rawLen > len(data)-offset {
		return mediaFrame{}, errors.New("Image 像素缓冲区尺寸非法")
	}
	pixels := data[offset : offset+rawLen]
	jpegBytes, err := encodeRawPixelsToJPEG(width, height, step, encoding, pixels)
	if err != nil {
		return mediaFrame{}, err
	}
	return mediaFrame{kind: "image", codec: "jpeg", mimeType: "image/jpeg", data: jpegBytes}, nil
}

// encodeRawPixelsToJPEG 将常见原始像素格式（rgb8/bgr8/rgba8/bgra8/mono8）编码为 JPEG
func encodeRawPixelsToJPEG(width int, height int, step int, encoding string, pixels []byte) ([]byte, error) {
	enc := strings.ToLower(strings.TrimSpace(encoding))
	var img image.Image

	switch enc {
	case "rgb8", "bgr8":
		if step < width*3 {
			step = width * 3
		}
		if len(pixels) < step*height {
			return nil, errors.New("RGB/BGR 像素数据不足")
		}
		rgba := image.NewNRGBA(image.Rect(0, 0, width, height))
		bgr := enc == "bgr8"
		for y := range height {
			row := pixels[y*step:]
			for x := range width {
				p := row[x*3 : x*3+3]
				r, g, b := p[0], p[1], p[2]
				if bgr {
					r, b = b, r
				}
				rgba.SetNRGBA(x, y, color.NRGBA{R: r, G: g, B: b, A: 255})
			}
		}
		img = rgba
	case "rgba8", "bgra8":
		if step < width*4 {
			step = width * 4
		}
		if len(pixels) < step*height {
			return nil, errors.New("RGBA/BGRA 像素数据不足")
		}
		rgba := image.NewNRGBA(image.Rect(0, 0, width, height))
		bgra := enc == "bgra8"
		for y := range height {
			row := pixels[y*step:]
			for x := range width {
				p := row[x*4 : x*4+4]
				r, g, b, a := p[0], p[1], p[2], p[3]
				if bgra {
					r, b = b, r
				}
				rgba.SetNRGBA(x, y, color.NRGBA{R: r, G: g, B: b, A: a})
			}
		}
		img = rgba
	case "mono8", "8uc1":
		if step < width {
			step = width
		}
		if len(pixels) < step*height {
			return nil, errors.New("灰度像素数据不足")
		}
		gray := image.NewGray(image.Rect(0, 0, width, height))
		for y := range height {
			copy(gray.Pix[y*gray.Stride:y*gray.Stride+width], pixels[y*step:y*step+width])
		}
		img = gray
	default:
		return nil, fmt.Errorf("暂不支持原始图像像素格式: %s", encoding)
	}

	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, img, &jpeg.Options{Quality: 85}); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// buildMediaFrameFromFormatAndPayload 结合格式提示与字节魔数构建标准 mediaFrame
func buildMediaFrameFromFormatAndPayload(formatStr string, payload []byte, lowerSchema string) (mediaFrame, error) {
	hint := parseCodecHint(formatStr)
	if codec, mimeType, ok := matchImageMagicPrefix(payload); ok {
		return mediaFrame{kind: "image", codec: codec, mimeType: mimeType, data: payload}, nil
	}
	if frame, ok := classifyVideoPayload(payload, hint, lowerSchema); ok {
		return frame, nil
	}
	switch hint {
	case "jpeg":
		return mediaFrame{kind: "image", codec: "jpeg", mimeType: "image/jpeg", data: payload}, nil
	case "png":
		return mediaFrame{kind: "image", codec: "png", mimeType: "image/png", data: payload}, nil
	case "webp":
		return mediaFrame{kind: "image", codec: "webp", mimeType: "image/webp", data: payload}, nil
	}
	return mediaFrame{}, fmt.Errorf("暂不支持编码格式: %s", formatStr)
}

// parseCodecHint 从 format 描述字符串中提取标准编码名称
func parseCodecHint(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	switch {
	case strings.Contains(s, "h265"), strings.Contains(s, "h.265"), strings.Contains(s, "hevc"):
		return "h265"
	case strings.Contains(s, "h264"), strings.Contains(s, "h.264"), strings.Contains(s, "avc"):
		return "h264"
	case strings.Contains(s, "jpeg"), strings.Contains(s, "jpg"):
		return "jpeg"
	case strings.Contains(s, "png"):
		return "png"
	case strings.Contains(s, "webp"):
		return "webp"
	default:
		return ""
	}
}

// classifyVideoPayload 判断字节流是否为合法 H.264/H.265 视频帧并确定编码类型
func classifyVideoPayload(payload []byte, formatHint string, lowerSchema string) (mediaFrame, bool) {
	if len(payload) < 4 || len(payload) > maxVideoFrameBytes {
		return mediaFrame{}, false
	}

	var nalus [][]byte
	if hasAnnexBStartCode(payload) {
		nalus = splitAnnexBNALUs(payload)
	} else if len(payload) >= 8 && (formatHint == "h264" || formatHint == "h265" || strings.Contains(lowerSchema, "video")) {
		if parsed, ok := splitLengthPrefixedNALUs(payload); ok {
			nalus = parsed
		}
	}
	if len(nalus) == 0 {
		return mediaFrame{}, false
	}

	codec := formatHint
	if codec != "h264" && codec != "h265" {
		codec = inferH26xCodecFromNALUs(nalus)
	}
	if codec != "h264" && codec != "h265" {
		return mediaFrame{}, false
	}
	return mediaFrame{kind: "video", codec: codec, data: payload}, true
}

// matchImageMagicPrefix 检查字节切片头部是否匹配 JPEG、PNG 或 WebP 魔数
func matchImageMagicPrefix(data []byte) (string, string, bool) {
	if bytes.HasPrefix(data, jpegMagic) {
		return "jpeg", "image/jpeg", true
	}
	if bytes.HasPrefix(data, pngMagic) {
		return "png", "image/png", true
	}
	if len(data) >= 12 && string(data[0:4]) == "RIFF" && string(data[8:12]) == "WEBP" {
		return "webp", "image/webp", true
	}
	return "", "", false
}

// detectEmbeddedImage 在任意负载中扫描 JPEG 或 PNG 魔数并返回从魔数起始的图像切片
func detectEmbeddedImage(data []byte) ([]byte, string, string, bool) {
	jpegIdx := bytes.Index(data, jpegMagic)
	pngIdx := bytes.Index(data, pngMagic)

	switch {
	case jpegIdx >= 0 && (pngIdx < 0 || jpegIdx <= pngIdx):
		frame := data[jpegIdx:]
		if len(frame) <= maxVideoFrameBytes {
			return frame, "jpeg", "image/jpeg", true
		}
	case pngIdx >= 0:
		frame := data[pngIdx:]
		if len(frame) <= maxVideoFrameBytes {
			return frame, "png", "image/png", true
		}
	}
	return nil, "", "", false
}
