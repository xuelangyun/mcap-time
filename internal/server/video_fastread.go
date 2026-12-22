package server

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"sort"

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
)

type uncompressedTopicPlan struct {
	channelID  uint16
	schemaName string
	encoding   string
	chunks     []*mcap.ChunkIndex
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
	return &uncompressedTopicPlan{
		channelID:  targetID,
		schemaName: schemaName,
		encoding:   targetCh.MessageEncoding,
		chunks:     selected,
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
func readChannelMessageIndex(f *os.File, idxOffset uint64, targetCh uint16, hdrBuf []byte, idxBuf *[]byte) ([]byte, bool) {
	if _, err := f.ReadAt(hdrBuf[:mcapMsgIndexHeaderBytes], int64(idxOffset)); err != nil {
		return nil, false
	}
	if hdrBuf[0] != mcapOpMessageIndex {
		return nil, false
	}
	chID := binary.LittleEndian.Uint16(hdrBuf[9:11])
	if chID != targetCh {
		return nil, false
	}
	entriesLen := int(binary.LittleEndian.Uint32(hdrBuf[11:15]))
	if entriesLen < 0 || entriesLen%16 != 0 || entriesLen > maxFastReadMessageIndexSize {
		return nil, false
	}
	if entriesLen == 0 {
		return nil, true
	}
	if cap(*idxBuf) < entriesLen {
		*idxBuf = make([]byte, entriesLen)
	}
	buf := (*idxBuf)[:entriesLen]
	if _, err := f.ReadAt(buf, int64(idxOffset)+mcapMsgIndexHeaderBytes); err != nil {
		return nil, false
	}
	return buf, true
}

// readMessageRecordAt 从绝对文件偏移精准读取单条 Message 记录的 logTime 与 payload（复用调用方缓冲区）。
func readMessageRecordAt(f *os.File, absOffset int64, targetCh uint16, msgHdr []byte, dataBuf *[]byte) (uint64, []byte, bool) {
	if _, err := f.ReadAt(msgHdr[:mcapMessageHeaderBytes], absOffset); err != nil {
		return 0, nil, false
	}
	if msgHdr[0] != mcapOpMessage {
		return 0, nil, false
	}
	recLen := binary.LittleEndian.Uint64(msgHdr[1:9])
	if recLen < mcapMessageFixedBodyBytes {
		return 0, nil, false
	}
	chID := binary.LittleEndian.Uint16(msgHdr[9:11])
	if chID != targetCh {
		return 0, nil, false
	}
	dataLenU64 := recLen - mcapMessageFixedBodyBytes
	if dataLenU64 > maxVideoFrameBytes {
		return 0, nil, false
	}
	dataLen := int(dataLenU64)
	logTime := binary.LittleEndian.Uint64(msgHdr[15:23])
	if dataLen == 0 {
		return logTime, nil, true
	}
	if cap(*dataBuf) < dataLen {
		*dataBuf = make([]byte, dataLen)
	}
	payload := (*dataBuf)[:dataLen]
	if _, err := f.ReadAt(payload, absOffset+mcapMessageHeaderBytes); err != nil {
		return 0, nil, false
	}
	return logTime, payload, true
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
	var msgHdr [mcapMessageHeaderBytes]byte
	var idxBuf []byte
	var dataBuf []byte
	matchedMsgs := 0
	var lastErr error

	for _, ci := range plan.chunks {
		recordsStart, ok := readUncompressedChunkRecordsStart(f, ci, hdrBuf[:])
		if !ok {
			return videoProbeResponse{}, mediaFrame{}, false, nil
		}
		idxEntries, ok := readChannelMessageIndex(f, ci.MessageIndexOffsets[plan.channelID], plan.channelID, hdrBuf[:], &idxBuf)
		if !ok {
			return videoProbeResponse{}, mediaFrame{}, false, nil
		}
		for pos := 0; pos+16 <= len(idxEntries); pos += 16 {
			msgOff := binary.LittleEndian.Uint64(idxEntries[pos+8 : pos+16])
			_, payload, ok := readMessageRecordAt(f, recordsStart+int64(msgOff), plan.channelID, msgHdr[:], &dataBuf)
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
	var msgHdr [mcapMessageHeaderBytes]byte
	var idxBuf []byte
	var dataBuf []byte
	var arena []byte
	var ranges []videoSampleRange
	var probe videoProbeResponse
	collecting := false
	matchedMsgs := 0
	var lastErr error

	for _, ci := range plan.chunks {
		select {
		case <-ctx.Done():
			return videoProbeResponse{}, nil, true, ctx.Err()
		default:
		}
		recordsStart, ok := readUncompressedChunkRecordsStart(f, ci, hdrBuf[:])
		if !ok {
			return videoProbeResponse{}, nil, false, nil
		}
		idxEntries, ok := readChannelMessageIndex(f, ci.MessageIndexOffsets[plan.channelID], plan.channelID, hdrBuf[:], &idxBuf)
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
			logTime, payload, ok := readMessageRecordAt(f, recordsStart+int64(msgOff), plan.channelID, msgHdr[:], &dataBuf)
			if !ok {
				return videoProbeResponse{}, nil, false, nil
			}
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
				estFrames := max(len(plan.chunks)*max(len(idxEntries)/16, 1), 512)
				ranges = make([]videoSampleRange, 0, estFrames)
				estBytes := min(max(estFrames*max(len(frame.data), 16<<10), 4<<20), 64<<20)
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

// ignoreUnusedErrors 占位校验，确保 errors 包按需保留
var _ = errors.Is
