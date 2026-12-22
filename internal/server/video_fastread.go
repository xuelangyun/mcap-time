package server

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime"
	"sort"
	"sync"

	"github.com/foxglove/mcap/go/mcap"
)

const (
	mcapOpMessage      byte = 0x05
	mcapOpChunk        byte = 0x06
	mcapOpMessageIndex byte = 0x07

	mcapChunkHeaderFixedBytes   = 49 // op(1)+len(8)+start(8)+end(8)+uncomp(8)+crc(4)+compLen(4)+recordsLen(8)
	mcapMsgIndexHeaderBytes     = 15 // op(1)+len(8)+chID(2)+entriesLen(4)
	mcapMessageHeaderBytes      = 31 // op(1)+len(8)+chID(2)+seq(4)+logTime(8)+pubTime(8)
	mcapMessageFixedBodyBytes   = 22 // chID(2)+seq(4)+logTime(8)+pubTime(8)
	maxFastReadMessageIndexSize = 16 << 20
	fastMsgIndexProbeBytes      = 1 << 10   // 单次试读 1 KiB 覆盖单 Chunk ≤ 63 帧的 MessageIndex，合并头+体为 1 次 ReadAt
	fastMessageProbeMinBytes    = 16 << 10  // 自适应单帧试读下限（16 KiB）
	fastMessageProbeInitBytes   = 64 << 10  // 首帧试读窗口（64 KiB），单次命中绝大多数 P/I 帧
	fastMessageProbeMaxBytes    = 128 << 10 // 自适应单帧试读上限（128 KiB），覆盖大分辨率关键帧避免二次补读
	fastParallelMinChunks       = 64        // 超过 64 个 Chunk 时启用有界并发分批读盘（释放 NVMe 队列深度）
	fastParallelMinBatchChunks  = 4         // 密集 Chunk（如无红外图、单 Chunk 多帧）最小批大小，保证 4 路均衡且缓冲不超 2 MiB
	fastParallelMaxBatchChunks  = 32        // 稀疏 Chunk（如含红外图、单 Chunk ~1 帧）最大批大小
	fastParallelTargetFrames    = 32        // 每批目标帧数（约 1 秒视频 / ~1–1.5 MiB），兼顾并发粒度与 bufPool 100% 复用
	fastParallelMaxWorkers      = 4         // 单条流最多 4 路独立句柄并发 ReadAt，避免 Windows 句柄锁串行化
)

func nextMessageProbeBytes(dataLen int) int {
	need := mcapMessageHeaderBytes + dataLen + (16 << 10)
	aligned := (need + (4<<10 - 1)) &^ (4<<10 - 1)
	return min(max(aligned, fastMessageProbeMinBytes), fastMessageProbeMaxBytes)
}

type uncompressedTopicPlan struct {
	channelID    uint16
	schemaName   string
	encoding     string
	messageCount uint64
	chunks       []*mcap.ChunkIndex
}

type videoSampleRange struct {
	logTimeNS uint64
	offset    int
	length    int
}

// buildUncompressedTopicPlan 检查目标 Topic 所在的所有 Chunk 是否均为无压缩存储。
// 若满足条件，返回可直接按 MessageIndex + ReadAt 精准读取的计划；否则返回 nil 交由通用 mcap.Reader 回退处理。
func buildUncompressedTopicPlan(reader *mcap.Reader, topic string) *uncompressedTopicPlan {
	if reader == nil || topic == "" {
		return nil
	}
	info, err := reader.Info()
	if err != nil || info == nil || len(info.ChunkIndexes) == 0 {
		return nil
	}

	var targetID uint16
	var targetCh *mcap.Channel
	matched := 0
	for id, ch := range info.Channels {
		if ch != nil && ch.Topic == topic {
			targetID = id
			targetCh = ch
			matched++
		}
	}
	// 存在同名多通道时回退通用读取器合并
	if matched != 1 || targetCh == nil {
		return nil
	}

	selected := make([]*mcap.ChunkIndex, 0, len(info.ChunkIndexes))
	for _, ci := range info.ChunkIndexes {
		if ci == nil {
			continue
		}
		if _, ok := ci.MessageIndexOffsets[targetID]; !ok {
			continue
		}
		if ci.Compression != "" {
			return nil
		}
		selected = append(selected, ci)
	}
	if len(selected) == 0 {
		return nil
	}

	sort.Slice(selected, func(i, j int) bool {
		if selected[i].MessageStartTime != selected[j].MessageStartTime {
			return selected[i].MessageStartTime < selected[j].MessageStartTime
		}
		return selected[i].ChunkStartOffset < selected[j].ChunkStartOffset
	})

	schemaName := ""
	if targetCh.SchemaID != 0 {
		if sc, ok := info.Schemas[targetCh.SchemaID]; ok && sc != nil {
			schemaName = sc.Name
		}
	}
	var msgCount uint64
	if info.Statistics != nil {
		msgCount = info.Statistics.ChannelMessageCounts[targetID]
	}
	return &uncompressedTopicPlan{
		channelID:    targetID,
		schemaName:   schemaName,
		encoding:     targetCh.MessageEncoding,
		messageCount: msgCount,
		chunks:       selected,
	}
}

// readUncompressedChunkRecordsStart 读取无压缩 Chunk 记录头并返回 Chunk 内部 records 区的绝对文件偏移。
func readUncompressedChunkRecordsStart(f *os.File, ci *mcap.ChunkIndex, hdrBuf []byte) (int64, bool) {
	if _, err := f.ReadAt(hdrBuf[:mcapChunkHeaderFixedBytes], int64(ci.ChunkStartOffset)); err != nil {
		return 0, false
	}
	if hdrBuf[0] != mcapOpChunk {
		return 0, false
	}
	compLen := binary.LittleEndian.Uint32(hdrBuf[37:41])
	if compLen != 0 {
		return 0, false
	}
	return int64(ci.ChunkStartOffset) + mcapChunkHeaderFixedBytes, true
}

// readChannelMessageIndex 读取指定通道在单个 Chunk 内的 MessageIndex 原始字节表（每项 16 字节：ts + offset）。
// 采用单次 4 KiB 试读将头+表体合并为 1 次 ReadAt，超出时仅补读尾段。
func readChannelMessageIndex(f *os.File, idxOffset uint64, targetCh uint16, idxBuf *[]byte) ([]byte, bool) {
	if cap(*idxBuf) < fastMsgIndexProbeBytes {
		*idxBuf = make([]byte, fastMsgIndexProbeBytes)
	}
	probe := (*idxBuf)[:fastMsgIndexProbeBytes]
	n, err := f.ReadAt(probe, int64(idxOffset))
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, false
	}
	if n < mcapMsgIndexHeaderBytes {
		return nil, false
	}
	if probe[0] != mcapOpMessageIndex {
		return nil, false
	}
	chID := binary.LittleEndian.Uint16(probe[9:11])
	if chID != targetCh {
		return nil, false
	}
	entriesLen := int(binary.LittleEndian.Uint32(probe[11:15]))
	if entriesLen < 0 || entriesLen%16 != 0 || entriesLen > maxFastReadMessageIndexSize {
		return nil, false
	}
	if entriesLen == 0 {
		return nil, true
	}
	totalNeeded := mcapMsgIndexHeaderBytes + entriesLen
	if n >= totalNeeded {
		return probe[mcapMsgIndexHeaderBytes:totalNeeded], true
	}
	if cap(*idxBuf) < totalNeeded {
		grown := make([]byte, totalNeeded)
		copy(grown, probe[:n])
		*idxBuf = grown
	}
	full := (*idxBuf)[:totalNeeded]
	if _, err := f.ReadAt(full[n:totalNeeded], int64(idxOffset)+int64(n)); err != nil {
		return nil, false
	}
	return full[mcapMsgIndexHeaderBytes:totalNeeded], true
}

// readMessageRecordAt 从绝对文件偏移精准读取单条 Message 记录的 logTime 与 payload（复用调用方缓冲区）。
// 采用自适应窗口试读将 31B 头 + 帧体合并为 1 次 ReadAt，超长关键帧仅补读尾段，同时抑制冷盘读放大。
func readMessageRecordAt(f *os.File, absOffset int64, targetCh uint16, probeBytes int, dataBuf *[]byte) (uint64, []byte, bool) {
	probeLen := min(max(probeBytes, fastMessageProbeMinBytes), fastMessageProbeMaxBytes)
	if cap(*dataBuf) < probeLen {
		*dataBuf = make([]byte, probeLen)
	}
	probe := (*dataBuf)[:probeLen]
	n, err := f.ReadAt(probe, absOffset)
	if err != nil && !errors.Is(err, io.EOF) {
		return 0, nil, false
	}
	if n < mcapMessageHeaderBytes {
		return 0, nil, false
	}
	if probe[0] != mcapOpMessage {
		return 0, nil, false
	}
	recLen := binary.LittleEndian.Uint64(probe[1:9])
	if recLen < mcapMessageFixedBodyBytes {
		return 0, nil, false
	}
	chID := binary.LittleEndian.Uint16(probe[9:11])
	if chID != targetCh {
		return 0, nil, false
	}
	dataLenU64 := recLen - mcapMessageFixedBodyBytes
	if dataLenU64 > maxVideoFrameBytes {
		return 0, nil, false
	}
	dataLen := int(dataLenU64)
	logTime := binary.LittleEndian.Uint64(probe[15:23])
	if dataLen == 0 {
		return logTime, nil, true
	}
	totalNeeded := mcapMessageHeaderBytes + dataLen
	if n >= totalNeeded {
		return logTime, probe[mcapMessageHeaderBytes:totalNeeded], true
	}
	if cap(*dataBuf) < totalNeeded {
		grown := make([]byte, totalNeeded)
		copy(grown, probe[:n])
		*dataBuf = grown
	}
	full := (*dataBuf)[:totalNeeded]
	if _, err := f.ReadAt(full[n:totalNeeded], absOffset+int64(n)); err != nil {
		return 0, nil, false
	}
	return logTime, full[mcapMessageHeaderBytes:totalNeeded], true
}

// probeFirstTopicFrameFast 对无压缩 MCAP 使用 MessageIndex + ReadAt 仅读取首条左眼消息完成探测。
// 若文件使用压缩 Chunk 或索引不完整，返回 handled=false 交由通用逻辑回退。
func probeFirstTopicFrameFast(f *os.File, reader *mcap.Reader, topic string) (videoProbeResponse, mediaFrame, bool, error) {
	if f == nil {
		return videoProbeResponse{}, mediaFrame{}, false, nil
	}
	plan := buildUncompressedTopicPlan(reader, topic)
	if plan == nil {
		return videoProbeResponse{}, mediaFrame{}, false, nil
	}

	var hdrBuf [64]byte
	var idxBuf []byte
	var dataBuf []byte
	matchedMsgs := 0
	var lastErr error

	for idx, ci := range plan.chunks {
		var recordsStart int64
		if idx == 0 {
			var ok bool
			recordsStart, ok = readUncompressedChunkRecordsStart(f, ci, hdrBuf[:])
			if !ok {
				return videoProbeResponse{}, mediaFrame{}, false, nil
			}
		} else {
			recordsStart = int64(ci.ChunkStartOffset) + mcapChunkHeaderFixedBytes
		}
		idxEntries, ok := readChannelMessageIndex(f, ci.MessageIndexOffsets[plan.channelID], plan.channelID, &idxBuf)
		if !ok {
			return videoProbeResponse{}, mediaFrame{}, false, nil
		}
		for pos := 0; pos+16 <= len(idxEntries); pos += 16 {
			msgOff := binary.LittleEndian.Uint64(idxEntries[pos+8 : pos+16])
			_, payload, ok := readMessageRecordAt(f, recordsStart+int64(msgOff), plan.channelID, fastMessageProbeInitBytes, &dataBuf)
			if !ok {
				return videoProbeResponse{}, mediaFrame{}, false, nil
			}
			matchedMsgs++
			frame, decodeErr := extractMediaFrame(payload, plan.schemaName, plan.encoding)
			if decodeErr != nil {
				lastErr = decodeErr
				continue
			}
			mode := "mjpeg"
			if frame.kind == "video" {
				mode = "mp4"
			}
			// 拷贝首帧数据脱离临时 dataBuf
			frame.data = append([]byte(nil), frame.data...)
			return videoProbeResponse{
				Mode:            mode,
				Schema:          plan.schemaName,
				Encoding:        plan.encoding,
				Codec:           frame.codec,
				FFmpegAvailable: detectFFmpeg() != "",
			}, frame, true, nil
		}
	}

	if matchedMsgs == 0 {
		return videoProbeResponse{}, mediaFrame{}, true, fmt.Errorf("Topic %s 中未找到任何视频消息", topic)
	}
	reason := "未识别到支持的视频/图像编码"
	if lastErr != nil {
		reason = lastErr.Error()
	}
	return videoProbeResponse{}, mediaFrame{}, true, fmt.Errorf("无法解析 Topic %s（schema: %s, encoding: %s）: %s", topic, plan.schemaName, plan.encoding, reason)
}

// probeAndCollectVideoSamplesFast 对无压缩 MCAP 使用 MessageIndex + ReadAt 仅读取目标 Topic 帧，
// 跳过同 Chunk 内其余摄像头与传感器字节，并用连续 arena 缓冲区承接样本以显著降低 SSD I/O 与 GC 压力。
func probeAndCollectVideoSamplesFast(ctx context.Context, f *os.File, reader *mcap.Reader, topic string) (videoProbeResponse, []videoSample, bool, error) {
	if f == nil {
		return videoProbeResponse{}, nil, false, nil
	}
	plan := buildUncompressedTopicPlan(reader, topic)
	if plan == nil {
		return videoProbeResponse{}, nil, false, nil
	}

	var hdrBuf [64]byte
	var idxBuf []byte
	var dataBuf []byte
	var arena []byte
	var ranges []videoSampleRange
	var probe videoProbeResponse
	collecting := false
	matchedMsgs := 0
	probeBytes := fastMessageProbeInitBytes
	var lastErr error

	for idx, ci := range plan.chunks {
		select {
		case <-ctx.Done():
			return videoProbeResponse{}, nil, true, ctx.Err()
		default:
		}
		var recordsStart int64
		if idx == 0 {
			var ok bool
			recordsStart, ok = readUncompressedChunkRecordsStart(f, ci, hdrBuf[:])
			if !ok {
				return videoProbeResponse{}, nil, false, nil
			}
		} else {
			recordsStart = int64(ci.ChunkStartOffset) + mcapChunkHeaderFixedBytes
		}
		idxEntries, ok := readChannelMessageIndex(f, ci.MessageIndexOffsets[plan.channelID], plan.channelID, &idxBuf)
		if !ok {
			return videoProbeResponse{}, nil, false, nil
		}
		for pos := 0; pos+16 <= len(idxEntries); pos += 16 {
			if pos&255 == 0 {
				select {
				case <-ctx.Done():
					return videoProbeResponse{}, nil, true, ctx.Err()
				default:
				}
			}
			msgOff := binary.LittleEndian.Uint64(idxEntries[pos+8 : pos+16])
			logTime, payload, ok := readMessageRecordAt(f, recordsStart+int64(msgOff), plan.channelID, probeBytes, &dataBuf)
			if !ok {
				return videoProbeResponse{}, nil, false, nil
			}
			probeBytes = nextMessageProbeBytes(len(payload))
			matchedMsgs++
			frame, decodeErr := extractMediaFrame(payload, plan.schemaName, plan.encoding)
			if decodeErr != nil {
				lastErr = decodeErr
				continue
			}

			if !collecting {
				if frame.kind != "video" {
					return videoProbeResponse{
						Mode:            "mjpeg",
						Schema:          plan.schemaName,
						Encoding:        plan.encoding,
						Codec:           frame.codec,
						FFmpegAvailable: detectFFmpeg() != "",
					}, nil, true, nil
				}
				probe = videoProbeResponse{
					Mode:            "mp4",
					Schema:          plan.schemaName,
					Encoding:        plan.encoding,
					Codec:           frame.codec,
					FFmpegAvailable: detectFFmpeg() != "",
				}
				collecting = true
				estFrames := int(plan.messageCount)
				if estFrames <= 0 {
					estFrames = max(len(plan.chunks)*max(len(idxEntries)/16, 1), 512)
				}
				ranges = make([]videoSampleRange, 0, estFrames)
				estAvgFrame := min(max(len(frame.data)/2, 16<<10), 32<<10)
				estBytes := min(max(estFrames*estAvgFrame, 4<<20), 48<<20)
				arena = make([]byte, 0, estBytes)
			}

			if frame.kind == "video" && len(frame.data) > 0 {
				start := len(arena)
				arena = append(arena, frame.data...)
				ranges = append(ranges, videoSampleRange{
					logTimeNS: logTime,
					offset:    start,
					length:    len(frame.data),
				})
			}
		}
	}

	if !collecting {
		if matchedMsgs == 0 {
			return videoProbeResponse{}, nil, true, fmt.Errorf("Topic %s 中未找到任何视频消息", topic)
		}
		reason := "未识别到支持的视频/图像编码"
		if lastErr != nil {
			reason = lastErr.Error()
		}
		return videoProbeResponse{}, nil, true, fmt.Errorf("无法解析 Topic %s（schema: %s, encoding: %s）: %s", topic, plan.schemaName, plan.encoding, reason)
	}

	samples := materializeVideoSamples(arena, ranges)
	return probe, samples, true, nil
}

type fastBatchFrame struct {
	logTimeNS uint64
	offset    int
	length    int
}

type fastBatchResult struct {
	batchIdx int
	buf      []byte
	frames   []fastBatchFrame
	fallback bool
	err      error
}

// probeAndBuildMP4Fast 对无压缩 MCAP 边读盘边流式封装 MP4（省去 arena 二次拷贝），
// 并在多 Chunk 大文件下用有界并发（最多 4 路独立只读句柄）分批 ReadAt，释放 NVMe 队列深度并严控峰值内存。
func probeAndBuildMP4Fast(
	ctx context.Context,
	filePath string,
	f *os.File,
	reader *mcap.Reader,
	topic string,
) (videoProbeResponse, []byte, bool, error) {
	if f == nil {
		return videoProbeResponse{}, nil, false, nil
	}
	plan := buildUncompressedTopicPlan(reader, topic)
	if plan == nil {
		return videoProbeResponse{}, nil, false, nil
	}

	var hdrBuf [64]byte
	var idxBuf []byte
	var dataBuf []byte
	var probe videoProbeResponse
	var firstChunkFrames []videoSample
	matchedMsgs := 0
	probeBytes := fastMessageProbeInitBytes
	var lastErr error
	nextChunkIdx := 0

	// 1. 先顺序读到首个可解码视频帧（同时校验 Chunk 0 为无压缩格式并确定编码）
	for idx, ci := range plan.chunks {
		select {
		case <-ctx.Done():
			return videoProbeResponse{}, nil, true, ctx.Err()
		default:
		}
		var recordsStart int64
		if idx == 0 {
			var ok bool
			recordsStart, ok = readUncompressedChunkRecordsStart(f, ci, hdrBuf[:])
			if !ok {
				return videoProbeResponse{}, nil, false, nil
			}
		} else {
			recordsStart = int64(ci.ChunkStartOffset) + mcapChunkHeaderFixedBytes
		}
		idxEntries, ok := readChannelMessageIndex(f, ci.MessageIndexOffsets[plan.channelID], plan.channelID, &idxBuf)
		if !ok {
			return videoProbeResponse{}, nil, false, nil
		}
		for pos := 0; pos+16 <= len(idxEntries); pos += 16 {
			msgOff := binary.LittleEndian.Uint64(idxEntries[pos+8 : pos+16])
			logTime, payload, ok := readMessageRecordAt(f, recordsStart+int64(msgOff), plan.channelID, probeBytes, &dataBuf)
			if !ok {
				return videoProbeResponse{}, nil, false, nil
			}
			probeBytes = nextMessageProbeBytes(len(payload))
			matchedMsgs++
			frame, decodeErr := extractMediaFrame(payload, plan.schemaName, plan.encoding)
			if decodeErr != nil {
				lastErr = decodeErr
				continue
			}
			if probe.Mode == "" {
				if frame.kind != "video" {
					return videoProbeResponse{
						Mode:            "mjpeg",
						Schema:          plan.schemaName,
						Encoding:        plan.encoding,
						Codec:           frame.codec,
						FFmpegAvailable: detectFFmpeg() != "",
					}, nil, true, nil
				}
				probe = videoProbeResponse{
					Mode:            "mp4",
					Schema:          plan.schemaName,
					Encoding:        plan.encoding,
					Codec:           frame.codec,
					FFmpegAvailable: detectFFmpeg() != "",
				}
			}
			if frame.kind == "video" && len(frame.data) > 0 {
				firstChunkFrames = append(firstChunkFrames, videoSample{
					logTimeNS: logTime,
					data:      append([]byte(nil), frame.data...),
				})
			}
		}
		nextChunkIdx = idx + 1
		if probe.Mode != "" {
			break
		}
	}

	if probe.Mode == "" || len(firstChunkFrames) == 0 {
		if matchedMsgs == 0 {
			return videoProbeResponse{}, nil, true, fmt.Errorf("Topic %s 中未找到任何视频消息", topic)
		}
		reason := "未识别到支持的视频/图像编码"
		if lastErr != nil {
			reason = lastErr.Error()
		}
		return videoProbeResponse{}, nil, true, fmt.Errorf("无法解析 Topic %s（schema: %s, encoding: %s）: %s", topic, plan.schemaName, plan.encoding, reason)
	}

	estFrames := int(plan.messageCount)
	if estFrames <= 0 {
		estFrames = max(len(plan.chunks)*max(len(firstChunkFrames), 1), 512)
	}

	remaining := plan.chunks[nextChunkIdx:]
	var muxer *mp4StreamMuxer
	var mErr error

	// 2. 小文件直接单句柄顺序流式写入；大文件用有界并发分批读盘，并借首批实测帧均值一步精准预分配 mdatBuf 消除扩容拷贝
	if filePath == "" || len(remaining) < fastParallelMinChunks {
		estAvgFrame := min(max(len(firstChunkFrames[0].data), 24<<10), 64<<10)
		estBytes := min(max(estFrames*estAvgFrame, 4<<20), 64<<20)
		muxer, mErr = newMP4StreamMuxer(probe.Codec, estFrames, estBytes)
		if mErr != nil {
			return videoProbeResponse{}, nil, true, mErr
		}
		for _, s := range firstChunkFrames {
			muxer.AddFrame(s.logTimeNS, s.data)
		}
		firstChunkFrames = nil
		for _, ci := range remaining {
			select {
			case <-ctx.Done():
				return videoProbeResponse{}, nil, true, ctx.Err()
			default:
			}
			recordsStart := int64(ci.ChunkStartOffset) + mcapChunkHeaderFixedBytes
			idxEntries, ok := readChannelMessageIndex(f, ci.MessageIndexOffsets[plan.channelID], plan.channelID, &idxBuf)
			if !ok {
				return videoProbeResponse{}, nil, false, nil
			}
			for pos := 0; pos+16 <= len(idxEntries); pos += 16 {
				msgOff := binary.LittleEndian.Uint64(idxEntries[pos+8 : pos+16])
				logTime, payload, ok := readMessageRecordAt(f, recordsStart+int64(msgOff), plan.channelID, probeBytes, &dataBuf)
				if !ok {
					return videoProbeResponse{}, nil, false, nil
				}
				probeBytes = nextMessageProbeBytes(len(payload))
				frame, decodeErr := extractMediaFrame(payload, plan.schemaName, plan.encoding)
				if decodeErr != nil {
					continue
				}
				if frame.kind == "video" && len(frame.data) > 0 {
					muxer.AddFrame(logTime, frame.data)
				}
			}
		}
	} else {
		var handled bool
		muxer, handled, mErr = streamRemainingChunksParallel(ctx, filePath, f, plan, remaining, probeBytes, probe.Codec, estFrames, firstChunkFrames)
		if !handled || mErr != nil {
			return videoProbeResponse{}, nil, handled, mErr
		}
	}

	built, err := muxer.Finish()
	if err != nil {
		return videoProbeResponse{}, nil, true, fmt.Errorf("封装 MP4 视频失败: %w", err)
	}
	return probe, built, true, nil
}

// streamRemainingChunksParallel 以有界并发分批读取剩余 Chunk，并按严格顺序喂给 mp4StreamMuxer。
// 每个工作协程持独立只读 *os.File 句柄，避免 Windows 下单句柄 ReadAt 锁串行化；
// 任意时刻在途批次不超过 workers*2，单条流额外临时缓冲仅数 MiB。
func streamRemainingChunksParallel(
	ctx context.Context,
	filePath string,
	primaryFile *os.File,
	plan *uncompressedTopicPlan,
	chunks []*mcap.ChunkIndex,
	initProbeBytes int,
	codec string,
	estFrames int,
	firstChunkFrames []videoSample,
) (*mp4StreamMuxer, bool, error) {
	// 按单 Chunk 平均帧数自适应每批 Chunk 数（目标约 32 帧/批），避免无红外图的高密度 Chunk 单批膨胀导致 bufPool 失效
	avgFramesPerChunk := max(estFrames/max(len(chunks), 1), 1)
	batchChunks := min(max(fastParallelTargetFrames/avgFramesPerChunk, fastParallelMinBatchChunks), fastParallelMaxBatchChunks)

	workers := min(fastParallelMaxWorkers, max(runtime.NumCPU(), 1))
	numBatches := (len(chunks) + batchChunks - 1) / batchChunks
	if workers > numBatches {
		workers = numBatches
	}

	// 预先为额外工作协程打开只读句柄，确保返回前全部同步关闭（不阻塞 Windows 目录移动）
	handles := make([]*os.File, 1, workers)
	handles[0] = primaryFile
	for i := 1; i < workers; i++ {
		wf, err := os.Open(filePath)
		if err != nil {
			break
		}
		handles = append(handles, wf)
	}
	defer func() {
		for i := 1; i < len(handles); i++ {
			_ = handles[i].Close()
		}
	}()
	workers = len(handles)

	workCtx, cancelWork := context.WithCancel(ctx)
	defer cancelWork()

	windowSize := workers * 2
	jobs := make(chan int, windowSize)
	results := make(chan fastBatchResult, windowSize)
	bufPool := make(chan []byte, windowSize)
	for i := 0; i < windowSize; i++ {
		bufPool <- make([]byte, 0, fastParallelTargetFrames*(48<<10))
	}

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(wf *os.File) {
			defer wg.Done()
			var idxBuf []byte
			var dataBuf []byte
			pb := initProbeBytes
			for batchIdx := range jobs {
				if workCtx.Err() != nil {
					return
				}
				start := batchIdx * batchChunks
				end := min(start+batchChunks, len(chunks))
				var batchBuf []byte
				select {
				case b := <-bufPool:
					batchBuf = b[:0]
				default:
					batchBuf = make([]byte, 0, fastParallelTargetFrames*(48<<10))
				}
				res := fastBatchResult{
					batchIdx: batchIdx,
					buf:      batchBuf,
					frames:   make([]fastBatchFrame, 0, fastParallelTargetFrames+8),
				}
				for i := start; i < end; i++ {
					if workCtx.Err() != nil {
						res.err = workCtx.Err()
						break
					}
					ci := chunks[i]
					recordsStart := int64(ci.ChunkStartOffset) + mcapChunkHeaderFixedBytes
					idxEntries, ok := readChannelMessageIndex(wf, ci.MessageIndexOffsets[plan.channelID], plan.channelID, &idxBuf)
					if !ok {
						res.fallback = true
						break
					}
					for pos := 0; pos+16 <= len(idxEntries); pos += 16 {
						msgOff := binary.LittleEndian.Uint64(idxEntries[pos+8 : pos+16])
						logTime, payload, ok := readMessageRecordAt(wf, recordsStart+int64(msgOff), plan.channelID, pb, &dataBuf)
						if !ok {
							res.fallback = true
							break
						}
						pb = nextMessageProbeBytes(len(payload))
						frame, decodeErr := extractMediaFrame(payload, plan.schemaName, plan.encoding)
						if decodeErr != nil {
							continue
						}
						if frame.kind == "video" && len(frame.data) > 0 {
							off := len(res.buf)
							res.buf = append(res.buf, frame.data...)
							res.frames = append(res.frames, fastBatchFrame{
								logTimeNS: logTime,
								offset:    off,
								length:    len(frame.data),
							})
						}
					}
					if res.fallback || res.err != nil {
						break
					}
				}
				select {
				case results <- res:
				case <-workCtx.Done():
					return
				}
			}
		}(handles[w])
	}

	// 有界派发：仅保持 windowSize 个批次在途，避免读取过快堆积内存
	nextDispatch := 0
	pending := make(map[int]fastBatchResult, windowSize)
	expected := 0
	inFlight := 0
	var muxer *mp4StreamMuxer
	var retErr error
	needFallback := false

	for expected < numBatches {
		for nextDispatch < numBatches && inFlight < windowSize {
			jobs <- nextDispatch
			nextDispatch++
			inFlight++
		}
		select {
		case <-ctx.Done():
			retErr = ctx.Err()
			cancelWork()
			goto cleanup
		case res := <-results:
			if res.fallback {
				needFallback = true
				cancelWork()
				goto cleanup
			}
			if res.err != nil {
				retErr = res.err
				cancelWork()
				goto cleanup
			}
			pending[res.batchIdx] = res
			for {
				cur, ok := pending[expected]
				if !ok {
					break
				}
				delete(pending, expected)
				if muxer == nil {
					sampleBytes := len(cur.buf)
					sampleCount := len(cur.frames)
					for _, s := range firstChunkFrames {
						sampleBytes += len(s.data)
						sampleCount++
					}
					avgFrame := 32 << 10
					if sampleCount > 0 {
						avgFrame = sampleBytes / sampleCount
					}
					// 按首批实测均值 + 20% 裕量一步预分配 mdatBuf，避免大视频中途扩容拷贝
					estBytes := int(int64(estFrames) * int64(avgFrame) * 120 / 100)
					estBytes = min(max(estBytes, 4<<20), 256<<20)
					var mErr error
					muxer, mErr = newMP4StreamMuxer(codec, estFrames, estBytes)
					if mErr != nil {
						retErr = mErr
						cancelWork()
						goto cleanup
					}
					for _, s := range firstChunkFrames {
						muxer.AddFrame(s.logTimeNS, s.data)
					}
					firstChunkFrames = nil
				}
				for _, fr := range cur.frames {
					muxer.AddFrame(fr.logTimeNS, cur.buf[fr.offset:fr.offset+fr.length])
				}
				if cap(cur.buf) <= 8<<20 {
					select {
					case bufPool <- cur.buf[:0]:
					default:
					}
				}
				cur.buf = nil
				cur.frames = nil
				expected++
				inFlight--
			}
		}
	}

cleanup:
	close(jobs)
	wg.Wait()
	if needFallback {
		return nil, false, nil
	}
	if retErr != nil {
		return nil, true, retErr
	}
	return muxer, true, nil
}

// materializeVideoSamples 将连续 arena 缓冲区与偏移区间组装为零拷贝的 videoSample 切片。
func materializeVideoSamples(arena []byte, ranges []videoSampleRange) []videoSample {
	samples := make([]videoSample, len(ranges))
	for i, r := range ranges {
		end := r.offset + r.length
		samples[i] = videoSample{
			logTimeNS: r.logTimeNS,
			data:      arena[r.offset:end:end],
		}
	}
	return samples
}
