package mcap

import (
	"bytes"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// mcapTestChunk 描述测试夹具中的单个 chunk 及消息时间戳
type mcapTestChunk struct {
	cid        uint16
	timestamps []uint64
}

// mcapTestChannel 描述测试夹具中的通道信息
type mcapTestChannel struct {
	id         uint16
	schemaID   uint16
	schemaName string
	topic      string
	frameCount uint64
}

// writeTestMCAP 在指定路径生成合法的 MCAP v0 测试文件
func writeTestMCAP(t *testing.T, path string, channels []mcapTestChannel, chunks []mcapTestChunk, includeSummary bool) {
	t.Helper()
	var buf bytes.Buffer
	buf.Write(mcapMagic)

	type writtenChunk struct {
		cid          uint16
		startNS      uint64
		endNS        uint64
		msgIdxOffset uint64
	}
	written := make([]writtenChunk, 0, len(chunks))

	for _, ck := range chunks {
		msgIdxOff := uint64(buf.Len())
		writeMessageIndexRecord(&buf, ck.cid, ck.timestamps)
		minT, maxT := ck.timestamps[0], ck.timestamps[0]
		for _, ts := range ck.timestamps[1:] {
			if ts < minT {
				minT = ts
			}
			if ts > maxT {
				maxT = ts
			}
		}
		written = append(written, writtenChunk{
			cid:          ck.cid,
			startNS:      minT,
			endNS:        maxT,
			msgIdxOffset: msgIdxOff,
		})
	}

	var summaryStart, summaryOffsetStart uint64
	if includeSummary {
		summaryStart = uint64(buf.Len())
		seenSchema := make(map[uint16]bool)
		var totalMsgs, globalMin, globalMax uint64
		hasGlobal := false

		for _, ch := range channels {
			if !seenSchema[ch.schemaID] {
				seenSchema[ch.schemaID] = true
				writeSchemaRecord(&buf, ch.schemaID, ch.schemaName)
			}
			writeChannelRecord(&buf, ch.id, ch.schemaID, ch.topic)
			totalMsgs += ch.frameCount
		}
		for _, w := range written {
			if !hasGlobal {
				globalMin, globalMax = w.startNS, w.endNS
				hasGlobal = true
			} else {
				if w.startNS < globalMin {
					globalMin = w.startNS
				}
				if w.endNS > globalMax {
					globalMax = w.endNS
				}
			}
			writeChunkIndexRecord(&buf, w.startNS, w.endNS, w.cid, w.msgIdxOffset)
		}
		writeStatisticsRecord(&buf, totalMsgs, globalMin, globalMax, channels)
		summaryOffsetStart = uint64(buf.Len())
	}

	writeFooterRecord(&buf, summaryStart, summaryOffsetStart)
	buf.Write(mcapMagic)

	if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
		t.Fatalf("写入测试 MCAP 失败: %v", err)
	}
}

func appendRecord(buf *bytes.Buffer, op byte, body []byte) {
	buf.WriteByte(op)
	var lenBuf [8]byte
	binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(body)))
	buf.Write(lenBuf[:])
	buf.Write(body)
}

func writeStringField(buf *bytes.Buffer, s string) {
	var lenBuf [4]byte
	binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(s)))
	buf.Write(lenBuf[:])
	buf.WriteString(s)
}

func writeMessageIndexRecord(buf *bytes.Buffer, cid uint16, timestamps []uint64) {
	var body bytes.Buffer
	_ = binary.Write(&body, binary.LittleEndian, cid)
	_ = binary.Write(&body, binary.LittleEndian, uint32(len(timestamps)*16))
	for i, ts := range timestamps {
		_ = binary.Write(&body, binary.LittleEndian, ts)
		_ = binary.Write(&body, binary.LittleEndian, uint64(i*100))
	}
	appendRecord(buf, opMessageIndex, body.Bytes())
}

func writeSchemaRecord(buf *bytes.Buffer, id uint16, name string) {
	var body bytes.Buffer
	_ = binary.Write(&body, binary.LittleEndian, id)
	writeStringField(&body, name)
	writeStringField(&body, "protobuf")
	writeStringField(&body, "")
	appendRecord(buf, opSchema, body.Bytes())
}

func writeChannelRecord(buf *bytes.Buffer, id uint16, schemaID uint16, topic string) {
	var body bytes.Buffer
	_ = binary.Write(&body, binary.LittleEndian, id)
	_ = binary.Write(&body, binary.LittleEndian, schemaID)
	writeStringField(&body, topic)
	writeStringField(&body, "protobuf")
	_ = binary.Write(&body, binary.LittleEndian, uint32(0))
	appendRecord(buf, opChannel, body.Bytes())
}

func writeChunkIndexRecord(buf *bytes.Buffer, startNS uint64, endNS uint64, cid uint16, msgIdxOff uint64) {
	var body bytes.Buffer
	_ = binary.Write(&body, binary.LittleEndian, startNS)
	_ = binary.Write(&body, binary.LittleEndian, endNS)
	_ = binary.Write(&body, binary.LittleEndian, uint64(0))
	_ = binary.Write(&body, binary.LittleEndian, uint64(0))
	_ = binary.Write(&body, binary.LittleEndian, uint32(10))
	_ = binary.Write(&body, binary.LittleEndian, cid)
	_ = binary.Write(&body, binary.LittleEndian, msgIdxOff)
	_ = binary.Write(&body, binary.LittleEndian, uint64(100))
	_ = binary.Write(&body, binary.LittleEndian, uint64(100))
	appendRecord(buf, opChunkIndex, body.Bytes())
}

func writeStatisticsRecord(buf *bytes.Buffer, msgCount uint64, startNS uint64, endNS uint64, channels []mcapTestChannel) {
	var body bytes.Buffer
	_ = binary.Write(&body, binary.LittleEndian, msgCount)
	_ = binary.Write(&body, binary.LittleEndian, uint16(1))
	_ = binary.Write(&body, binary.LittleEndian, uint32(len(channels)))
	_ = binary.Write(&body, binary.LittleEndian, uint32(0))
	_ = binary.Write(&body, binary.LittleEndian, uint32(0))
	_ = binary.Write(&body, binary.LittleEndian, uint32(0))
	_ = binary.Write(&body, binary.LittleEndian, startNS)
	_ = binary.Write(&body, binary.LittleEndian, endNS)
	_ = binary.Write(&body, binary.LittleEndian, uint32(len(channels)*10))
	for _, ch := range channels {
		_ = binary.Write(&body, binary.LittleEndian, ch.id)
		_ = binary.Write(&body, binary.LittleEndian, ch.frameCount)
	}
	appendRecord(buf, opStatistics, body.Bytes())
}

func writeFooterRecord(buf *bytes.Buffer, summaryStart uint64, summaryOffsetStart uint64) {
	var body bytes.Buffer
	_ = binary.Write(&body, binary.LittleEndian, summaryStart)
	_ = binary.Write(&body, binary.LittleEndian, summaryOffsetStart)
	_ = binary.Write(&body, binary.LittleEndian, uint32(0))
	appendRecord(buf, opFooter, body.Bytes())
}

func TestParseVideoDurations_PreciseAndOverlappingChunks(t *testing.T) {
	dir := t.TempDir()
	filePath := filepath.Join(dir, "sample.FIN.mcap")

	channels := []mcapTestChannel{
		{id: 1, schemaID: 1, schemaName: "galbot.sensor_proto.CompressedImage", topic: "/cam_head_f/stereo_color_l/video", frameCount: 4},
		{id: 2, schemaID: 2, schemaName: "galbot.core_proto.StringValue", topic: "/cam_head_f/meta_data/params", frameCount: 2},
		{id: 3, schemaID: 1, schemaName: "galbot.sensor_proto.CompressedImage", topic: "/cam_arm_l/color/video", frameCount: 1},
	}

	// 构造时间重叠的乱序 chunk，验证能否正确找到真正的最小首帧和最大尾帧
	chunks := []mcapTestChunk{
		{cid: 1, timestamps: []uint64{2_000_000_000, 6_000_000_000}},
		{cid: 1, timestamps: []uint64{1_000_000_000, 9_500_000_000}},
		{cid: 2, timestamps: []uint64{500_000_000, 20_000_000_000}}, // 非视频 topic 不应进入 VideoTopics
		{cid: 3, timestamps: []uint64{3_000_000_000}},               // 单帧时长应为 0
	}

	writeTestMCAP(t, filePath, channels, chunks, true)

	parser := NewParser()
	res, err := parser.ParseVideoDurations(filePath)
	if err != nil {
		t.Fatalf("解析失败: %v", err)
	}

	if len(res.VideoTopics) != 2 {
		t.Fatalf("期望 2 个视频 topic，实际 %d", len(res.VideoTopics))
	}

	// 结果按 Topic 升序排列：/cam_arm_l/color/video 在前
	arm := res.VideoTopics[0]
	if arm.Topic != "/cam_arm_l/color/video" || arm.DurationNS != 0 || arm.FrameCount != 1 {
		t.Fatalf("单帧视频解析异常: %+v", arm)
	}

	head := res.VideoTopics[1]
	if head.FirstFrameNS != 1_000_000_000 || head.EndFrameNS != 9_500_000_000 || head.DurationNS != 8_500_000_000 || head.FrameCount != 4 {
		t.Fatalf("多chunk重叠视频精确时长异常: %+v", head)
	}

	// 验证复用同一个 Parser 连续解析第二个文件无状态污染
	filePath2 := filepath.Join(dir, "second.FIN.mcap")
	writeTestMCAP(t, filePath2, []mcapTestChannel{
		{id: 10, schemaID: 1, schemaName: "galbot.sensor_proto.CompressedImage", topic: "/cam_arm_r/color/video", frameCount: 2},
	}, []mcapTestChunk{
		{cid: 10, timestamps: []uint64{100, 5100}},
	}, true)

	res2, err := parser.ParseVideoDurations(filePath2)
	if err != nil {
		t.Fatalf("二次复用解析失败: %v", err)
	}
	if len(res2.VideoTopics) != 1 || res2.VideoTopics[0].DurationNS != 5000 {
		t.Fatalf("复用 Parser 解析结果异常: %+v", res2.VideoTopics)
	}
}

func TestParseVideoDurations_Errors(t *testing.T) {
	dir := t.TempDir()

	noSum := filepath.Join(dir, "nosum.FIN.mcap")
	writeTestMCAP(t, noSum, nil, nil, false)
	if _, err := ParseVideoDurations(noSum); !errors.Is(err, ErrNoSummary) {
		t.Fatalf("期望 ErrNoSummary，实际 %v", err)
	}

	badMagic := filepath.Join(dir, "bad.FIN.mcap")
	if err := os.WriteFile(badMagic, bytes.Repeat([]byte("A"), 64), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := ParseVideoDurations(badMagic); !errors.Is(err, ErrInvalidMagic) {
		t.Fatalf("期望 ErrInvalidMagic，实际 %v", err)
	}
}
