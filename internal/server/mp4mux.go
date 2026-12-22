package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
)

const (
	mp4Timescale        = 90000 // MP4 视频轨道时间刻度（90 kHz）
	defaultFrameTicks   = 3000  // 默认单帧时长（对应 30 fps）
	maxFrameGapDuration = 2.0   // 相邻帧最大合法间隔（秒），超出按中位帧距回退
)

// videoSample 表示单帧待封装的视频样本及其原始采集时间戳
type videoSample struct {
	logTimeNS uint64 // MCAP 消息时间戳（纳秒）
	data      []byte // 帧原始载荷（Annex-B 或长度前缀格式）
}

// mp4TrackInfo 保存从 SPS/VPS 解析出的视频轨道基础参数
type mp4TrackInfo struct {
	codec               string // 编码名称（h264 / h265）
	width               uint16 // 画面宽度
	height              uint16 // 画面高度
	chromaFormatIDC     uint8  // 色度采样格式 IDC
	bitDepthLumaMinus8  uint8  // 亮度位深减 8
	bitDepthChromMinus8 uint8  // 色度位深减 8
	h265ProfileSpace    uint8  // H.265 profile_space
	h265TierFlag        uint8  // H.265 tier_flag
	h265ProfileIDC      uint8  // H.265 profile_idc
	h265CompatFlags     uint32 // H.265 profile_compatibility_flags
	h265ConstraintFlags [6]byte
	h265LevelIDC        uint8 // H.265 level_idc
	h265MaxSubLayers    uint8 // H.265 sps_max_sub_layers_minus1
	h265TemporalNesting uint8 // H.265 sps_temporal_id_nesting_flag
}

// bitReader 用于从 RBSP 字节流中按位读取 Exp-Golomb 与定长字段
type bitReader struct {
	data   []byte // RBSP 数据切片
	bitPos int    // 当前位偏移
}

// readBit 读取单个比特位
func (br *bitReader) readBit() (uint8, error) {
	if br.bitPos >= len(br.data)*8 {
		return 0, errors.New("SPS 比特流越界")
	}
	b := (br.data[br.bitPos/8] >> (7 - (br.bitPos % 8))) & 1
	br.bitPos++
	return b, nil
}

// readBits 读取 n 位无符号整数（n <= 32）
func (br *bitReader) readBits(n int) (uint32, error) {
	var val uint32
	for range n {
		bit, err := br.readBit()
		if err != nil {
			return 0, err
		}
		val = (val << 1) | uint32(bit)
	}
	return val, nil
}

// skipBits 跳过指定数量的比特位
func (br *bitReader) skipBits(n int) error {
	if br.bitPos+n > len(br.data)*8 {
		return errors.New("SPS 比特流跳过越界")
	}
	br.bitPos += n
	return nil
}

// readUE 读取无符号指数哥伦布编码 ue(v)
func (br *bitReader) readUE() (uint32, error) {
	zeros := 0
	for {
		bit, err := br.readBit()
		if err != nil {
			return 0, err
		}
		if bit == 1 {
			break
		}
		zeros++
		if zeros > 31 {
			return 0, errors.New("Exp-Golomb 前导零过长")
		}
	}
	if zeros == 0 {
		return 0, nil
	}
	suffix, err := br.readBits(zeros)
	if err != nil {
		return 0, err
	}
	return (1 << zeros) - 1 + suffix, nil
}

// readSE 读取有符号指数哥伦布编码 se(v)
func (br *bitReader) readSE() (int32, error) {
	u, err := br.readUE()
	if err != nil {
		return 0, err
	}
	if u%2 == 0 {
		return -int32(u / 2), nil
	}
	return int32((u + 1) / 2), nil
}

// rbspFromNAL 去除 NALU 中的防竞争字节 0x000003，返回原始 RBSP 负载
func rbspFromNAL(nal []byte) []byte {
	out := make([]byte, 0, len(nal))
	zeroCount := 0
	for _, b := range nal {
		if zeroCount == 2 && b == 0x03 {
			zeroCount = 0
			continue
		}
		out = append(out, b)
		if b == 0x00 {
			zeroCount++
		} else {
			zeroCount = 0
		}
	}
	return out
}

// splitNALUnits 将 Annex-B（起始码分隔）或 4 字节大端长度前缀码流拆分为独立 NALU 列表
func splitNALUnits(payload []byte) [][]byte {
	return splitNALUnitsInto(payload, nil)
}

// splitNALUnitsInto 将码流拆分为独立 NALU 列表并复用调用方切片底层数组
func splitNALUnitsInto(payload []byte, dst [][]byte) [][]byte {
	if len(payload) < 4 {
		return dst[:0]
	}
	if hasAnnexBStartCode(payload) {
		return splitAnnexBNALUsInto(payload, dst)
	}
	if nalus, ok := splitLengthPrefixedNALUsInto(payload, dst); ok {
		return nalus
	}
	// 某些帧可能前面带有非起始码前缀，回退扫描内嵌 Annex-B 起始码
	return splitAnnexBNALUsInto(payload, dst)
}

var annexB3ByteStartCode = []byte{0, 0, 1}

// hasAnnexBStartCode 判断字节流头部是否包含 3 字节或 4 字节 Annex-B 起始码
func hasAnnexBStartCode(data []byte) bool {
	if len(data) >= 3 && data[0] == 0 && data[1] == 0 && data[2] == 1 {
		return true
	}
	return len(data) >= 4 && data[0] == 0 && data[1] == 0 && data[2] == 0 && data[3] == 1
}

// splitAnnexBNALUs 按 0x000001 / 0x00000001 起始码切分 Annex-B 码流
func splitAnnexBNALUs(data []byte) [][]byte {
	return splitAnnexBNALUsInto(data, nil)
}

// splitAnnexBNALUsInto 使用 SIMD 加速的 bytes.Index 查找 0x000001 / 0x00000001 起始码切分 Annex-B 码流
func splitAnnexBNALUsInto(data []byte, dst [][]byte) [][]byte {
	nalus := dst[:0]
	i := 0
	nalStart := -1
	for i < len(data) {
		idx := bytes.Index(data[i:], annexB3ByteStartCode)
		if idx < 0 {
			break
		}
		p := i + idx
		scStart := p
		if p > i && data[p-1] == 0 {
			scStart = p - 1
		}
		if nalStart >= 0 && scStart > nalStart {
			nalus = append(nalus, data[nalStart:scStart])
		}
		i = p + 3
		nalStart = i
	}
	if nalStart >= 0 && nalStart < len(data) {
		nalus = append(nalus, data[nalStart:])
	}
	return nalus
}

// splitLengthPrefixedNALUs 尝试按 4 字节大端长度前缀切分 AVCC/HVCC 码流
func splitLengthPrefixedNALUs(data []byte) ([][]byte, bool) {
	return splitLengthPrefixedNALUsInto(data, nil)
}

func splitLengthPrefixedNALUsInto(data []byte, dst [][]byte) ([][]byte, bool) {
	nalus := dst[:0]
	offset := 0
	for offset+4 <= len(data) {
		n := int(binary.BigEndian.Uint32(data[offset : offset+4]))
		offset += 4
		if n <= 0 || n > len(data)-offset {
			return nil, false
		}
		nalus = append(nalus, data[offset:offset+n])
		offset += n
	}
	if offset != len(data) || len(nalus) == 0 {
		return nil, false
	}
	return nalus, true
}

// inferH26xCodecFromNALUs 根据 NALU 类型特征自动识别码流为 h264 还是 h265
func inferH26xCodecFromNALUs(nalus [][]byte) string {
	var h264Score, h265Score int
	for _, nal := range nalus {
		if len(nal) == 0 {
			continue
		}
		h264Type := nal[0] & 0x1F
		if h264Type == 7 || h264Type == 8 || h264Type == 5 {
			h264Score += 3
		} else if h264Type == 1 || h264Type == 6 || h264Type == 9 {
			h264Score++
		}

		// H.265 NALU 头部为 2 字节，第 1 比特 forbidden_zero_bit 必须为 0
		if len(nal) >= 2 && (nal[0]&0x80) == 0 {
			h265Type := (nal[0] >> 1) & 0x3F
			if h265Type == 32 || h265Type == 33 || h265Type == 34 || (h265Type >= 16 && h265Type <= 21) {
				h265Score += 4
			} else if h265Type <= 9 || h265Type == 35 || h265Type == 39 {
				h265Score++
			}
		}
	}
	if h265Score > h264Score {
		return "h265"
	}
	if h264Score > 0 {
		return "h264"
	}
	return ""
}

type mp4ParsedFrame struct {
	logTimeNS  uint64
	mdatStart  int
	size       uint32
	isKeyframe bool
}

// mp4StreamMuxer 支持按帧增量写入 mdat，避免先聚合整份 arena 再二次拷贝封装，显著降低峰值内存与 GC 压力。
type mp4StreamMuxer struct {
	codec            string
	spsList          [][]byte
	ppsList          [][]byte
	vpsList          [][]byte
	seenParam        map[string]struct{}
	mdatBuf          []byte
	frames           []mp4ParsedFrame
	nalusBuf         [][]byte
	firstKeyframeIdx int
}

func newMP4StreamMuxer(codec string, estFrames int, estDataBytes int) (*mp4StreamMuxer, error) {
	switch codec {
	case "h264", "h265":
	default:
		return nil, fmt.Errorf("不支持封装为 MP4 的视频编码: %s", codec)
	}
	if estFrames < 64 {
		estFrames = 64
	}
	if estDataBytes < 0 {
		estDataBytes = 0
	}
	headerReserve := 4096 + estFrames*24
	initCap := headerReserve + estDataBytes
	return &mp4StreamMuxer{
		codec:            codec,
		seenParam:        make(map[string]struct{}, 8),
		mdatBuf:          make([]byte, headerReserve, initCap),
		frames:           make([]mp4ParsedFrame, 0, estFrames),
		nalusBuf:         make([][]byte, 0, 8),
		firstKeyframeIdx: -1,
	}, nil
}

func (m *mp4StreamMuxer) addParam(dst *[][]byte, nal []byte) {
	key := string(nal)
	if _, ok := m.seenParam[key]; ok {
		return
	}
	m.seenParam[key] = struct{}{}
	cp := append([]byte(nil), nal...)
	*dst = append(*dst, cp)
}

// AddFrame 将单帧原始视频载荷直接切分 NALU 并增量写入 mdat 缓冲区。
func (m *mp4StreamMuxer) AddFrame(logTimeNS uint64, data []byte) {
	nalus := splitNALUnitsInto(data, m.nalusBuf)
	if len(nalus) == 0 {
		return
	}
	m.nalusBuf = nalus
	frameStart := len(m.mdatBuf)
	isKey := false

	for _, nal := range nalus {
		if len(nal) == 0 {
			continue
		}
		if m.codec == "h264" {
			nalType := nal[0] & 0x1F
			switch nalType {
			case 7:
				m.addParam(&m.spsList, nal)
				continue
			case 8:
				m.addParam(&m.ppsList, nal)
				continue
			case 9: // AUD
				continue
			case 5:
				isKey = true
			}
		} else {
			nalType := (nal[0] >> 1) & 0x3F
			switch {
			case nalType == 32:
				m.addParam(&m.vpsList, nal)
				continue
			case nalType == 33:
				m.addParam(&m.spsList, nal)
				continue
			case nalType == 34:
				m.addParam(&m.ppsList, nal)
				continue
			case nalType == 35: // AUD
				continue
			case nalType >= 16 && nalType <= 21:
				isKey = true
			}
		}
		m.mdatBuf = binary.BigEndian.AppendUint32(m.mdatBuf, uint32(len(nal)))
		m.mdatBuf = append(m.mdatBuf, nal...)
	}

	frameLen := len(m.mdatBuf) - frameStart
	if frameLen == 0 {
		return
	}
	if isKey && m.firstKeyframeIdx < 0 {
		m.firstKeyframeIdx = len(m.frames)
	}
	m.frames = append(m.frames, mp4ParsedFrame{
		logTimeNS:  logTimeNS,
		mdatStart:  frameStart,
		size:       uint32(frameLen),
		isKeyframe: isKey,
	})
}

// Finish 完成 ftyp/moov 封装并优先原地回填到 mdatBuf 预留区，返回完整 MP4 字节切片。
func (m *mp4StreamMuxer) Finish() ([]byte, error) {
	frames := m.frames
	if len(frames) == 0 {
		return nil, errors.New("未解析出有效的视频编码帧数据")
	}
	// 丢弃首个关键帧之前的非关键帧，避免解码器开屏花屏或阻塞
	if m.firstKeyframeIdx > 0 {
		frames = frames[m.firstKeyframeIdx:]
	}
	mdatPayload := m.mdatBuf[frames[0].mdatStart:]
	mdatPayloadSize := uint64(len(mdatPayload))

	if len(m.spsList) == 0 {
		return nil, fmt.Errorf("%s 码流中缺少 SPS 参数集，无法封装 MP4", stringsUpper(m.codec))
	}

	var trackInfo mp4TrackInfo
	var err error
	if m.codec == "h264" {
		if len(m.ppsList) == 0 {
			return nil, errors.New("H.264 码流中缺少 PPS 参数集，无法封装 MP4")
		}
		trackInfo, err = parseH264SPS(m.spsList[0])
	} else {
		if len(m.ppsList) == 0 {
			return nil, errors.New("H.265 码流中缺少 PPS 参数集，无法封装 MP4")
		}
		trackInfo, err = parseH265SPS(m.spsList[0])
	}
	if err != nil {
		return nil, err
	}

	// 计算每帧在 90 kHz 时间刻度下的时长
	times := make([]uint64, len(frames))
	for i, f := range frames {
		times[i] = f.logTimeNS
	}
	durations, totalTicks := computeSampleDurations(times)

	// 计算同步帧编号（1-based）及每帧样本长度
	syncSamples := make([]uint32, 0, len(frames)/15+1)
	sampleSizes := make([]uint32, len(frames))
	for i, f := range frames {
		if f.isKeyframe {
			syncSamples = append(syncSamples, uint32(i+1))
		}
		sampleSizes[i] = f.size
	}

	ftypBox := buildFtypBox(m.codec)
	var codecConfigBox []byte
	if m.codec == "h264" {
		codecConfigBox = buildAvcCBox(trackInfo, m.spsList, m.ppsList)
	} else {
		codecConfigBox = buildHvcCBox(trackInfo, m.vpsList, m.spsList, m.ppsList)
	}

	// mdat 头部 8 字节（若总长超出 uint32 则用 64 位扩展头 16 字节）
	use64Mdat := mdatPayloadSize+8 > math.MaxUint32
	mdatHeaderLen := uint64(8)
	if use64Mdat {
		mdatHeaderLen = 16
	}

	// 先以占位偏移生成 moov 确定精确长度，再用最终 chunkOffset 重建 moov
	draftMoov := buildMoovBox(trackInfo, codecConfigBox, totalTicks, durations, syncSamples, sampleSizes, 0)
	chunkOffset := uint64(len(ftypBox)) + uint64(len(draftMoov)) + mdatHeaderLen
	moovBox := buildMoovBox(trackInfo, codecConfigBox, totalTicks, durations, syncSamples, sampleSizes, chunkOffset)

	prefixLen := len(ftypBox) + len(moovBox) + int(mdatHeaderLen)
	mdatStart := frames[0].mdatStart
	// 优先原地回填 ftyp/moov/mdat 头到预留区，省去整份 mdat 二次拷贝（若丢弃的前置非关键帧超 1 MiB 则回退紧凑拷贝）
	if prefixLen <= mdatStart && mdatStart-prefixLen <= 1<<20 {
		start := mdatStart - prefixLen
		pos := start
		pos += copy(m.mdatBuf[pos:], ftypBox)
		pos += copy(m.mdatBuf[pos:], moovBox)
		if use64Mdat {
			binary.BigEndian.PutUint32(m.mdatBuf[pos:pos+4], 1)
			copy(m.mdatBuf[pos+4:pos+8], "mdat")
			binary.BigEndian.PutUint64(m.mdatBuf[pos+8:pos+16], mdatPayloadSize+16)
		} else {
			binary.BigEndian.PutUint32(m.mdatBuf[pos:pos+4], uint32(mdatPayloadSize+8))
			copy(m.mdatBuf[pos+4:pos+8], "mdat")
		}
		return m.mdatBuf[start:], nil
	}

	totalSize := uint64(prefixLen) + mdatPayloadSize
	out := make([]byte, 0, totalSize)
	out = append(out, ftypBox...)
	out = append(out, moovBox...)

	if use64Mdat {
		var hdr [16]byte
		binary.BigEndian.PutUint32(hdr[0:4], 1)
		copy(hdr[4:8], "mdat")
		binary.BigEndian.PutUint64(hdr[8:16], mdatPayloadSize+16)
		out = append(out, hdr[:]...)
	} else {
		var hdr [8]byte
		binary.BigEndian.PutUint32(hdr[0:4], uint32(mdatPayloadSize+8))
		copy(hdr[4:8], "mdat")
		out = append(out, hdr[:]...)
	}
	out = append(out, mdatPayload...)
	return out, nil
}

// buildMP4FromSamples 将 H.264 或 H.265 视频样本封装为可直接在浏览器播放的标准 MP4 字节切片
func buildMP4FromSamples(codec string, samples []videoSample) ([]byte, error) {
	if len(samples) == 0 {
		return nil, errors.New("没有可封装的视频帧")
	}
	estDataBytes := 0
	for _, s := range samples {
		estDataBytes += len(s.data) + 4
	}
	muxer, err := newMP4StreamMuxer(codec, len(samples), estDataBytes)
	if err != nil {
		return nil, err
	}
	for _, s := range samples {
		muxer.AddFrame(s.logTimeNS, s.data)
	}
	return muxer.Finish()
}

// stringsUpper 将短 ASCII 编码标识转为大写（避免引入额外依赖）
func stringsUpper(s string) string {
	b := []byte(s)
	for i, c := range b {
		if c >= 'a' && c <= 'z' {
			b[i] = c - ('a' - 'A')
		}
	}
	return string(b)
}

// computeSampleDurations 根据纳秒时间戳序列计算每帧 MP4 tick 时长及总时长
func computeSampleDurations(timesNS []uint64) ([]uint32, uint64) {
	n := len(timesNS)
	durations := make([]uint32, n)
	if n == 0 {
		return durations, 0
	}
	if n == 1 {
		durations[0] = defaultFrameTicks
		return durations, defaultFrameTicks
	}

	deltas := make([]uint64, 0, n-1)
	for i := 1; i < n; i++ {
		if timesNS[i] > timesNS[i-1] {
			d := timesNS[i] - timesNS[i-1]
			if float64(d)/1e9 <= maxFrameGapDuration {
				deltas = append(deltas, d)
			}
		}
	}

	fallbackNS := uint64(33_333_333)
	if len(deltas) > 0 {
		slices.Sort(deltas)
		fallbackNS = deltas[len(deltas)/2]
	}
	fallbackTicks := uint32(math.Round(float64(fallbackNS) * mp4Timescale / 1e9))
	if fallbackTicks == 0 {
		fallbackTicks = defaultFrameTicks
	}

	var totalTicks uint64
	for i := 0; i < n-1; i++ {
		ticks := fallbackTicks
		if timesNS[i+1] > timesNS[i] {
			dt := timesNS[i+1] - timesNS[i]
			if float64(dt)/1e9 <= maxFrameGapDuration {
				calc := uint32(math.Round(float64(dt) * mp4Timescale / 1e9))
				if calc > 0 {
					ticks = calc
				}
			}
		}
		durations[i] = ticks
		totalTicks += uint64(ticks)
	}
	durations[n-1] = fallbackTicks
	totalTicks += uint64(fallbackTicks)
	return durations, totalTicks
}

// parseH264SPS 解析 H.264 SPS NALU，获取画面宽高及色度/位深配置
func parseH264SPS(nal []byte) (mp4TrackInfo, error) {
	if len(nal) < 4 {
		return mp4TrackInfo{}, errors.New("H.264 SPS 长度不足")
	}
	rbsp := rbspFromNAL(nal[1:])
	if len(rbsp) < 3 {
		return mp4TrackInfo{}, errors.New("H.264 SPS RBSP 数据不足")
	}
	profileIDC := rbsp[0]
	br := bitReader{data: rbsp[3:]}

	// seq_parameter_set_id
	if _, err := br.readUE(); err != nil {
		return mp4TrackInfo{}, err
	}

	chromaFormatIDC := uint32(1)
	separateColourPlane := uint32(0)
	bitDepthLumaMinus8 := uint32(0)
	bitDepthChromaMinus8 := uint32(0)

	switch profileIDC {
	case 100, 110, 122, 244, 44, 83, 86, 118, 128, 138, 139, 134, 135:
		var err error
		if chromaFormatIDC, err = br.readUE(); err != nil {
			return mp4TrackInfo{}, err
		}
		if chromaFormatIDC == 3 {
			bit, err := br.readBit()
			if err != nil {
				return mp4TrackInfo{}, err
			}
			separateColourPlane = uint32(bit)
		}
		if bitDepthLumaMinus8, err = br.readUE(); err != nil {
			return mp4TrackInfo{}, err
		}
		if bitDepthChromaMinus8, err = br.readUE(); err != nil {
			return mp4TrackInfo{}, err
		}
		if err = br.skipBits(1); err != nil { // qpprime_y_zero_transform_bypass_flag
			return mp4TrackInfo{}, err
		}
		scalingPresent, err := br.readBit()
		if err != nil {
			return mp4TrackInfo{}, err
		}
		if scalingPresent == 1 {
			limit := 8
			if chromaFormatIDC == 3 {
				limit = 12
			}
			for i := 0; i < limit; i++ {
				listPresent, err := br.readBit()
				if err != nil {
					return mp4TrackInfo{}, err
				}
				if listPresent == 1 {
					size := 16
					if i >= 6 {
						size = 64
					}
					lastScale := int32(8)
					nextScale := int32(8)
					for j := 0; j < size; j++ {
						if nextScale != 0 {
							delta, err := br.readSE()
							if err != nil {
								return mp4TrackInfo{}, err
							}
							nextScale = (lastScale + delta + 256) % 256
						}
						if nextScale != 0 {
							lastScale = nextScale
						}
					}
				}
			}
		}
	}

	// log2_max_frame_num_minus4
	if _, err := br.readUE(); err != nil {
		return mp4TrackInfo{}, err
	}
	picOrderCntType, err := br.readUE()
	if err != nil {
		return mp4TrackInfo{}, err
	}
	if picOrderCntType == 0 {
		if _, err := br.readUE(); err != nil {
			return mp4TrackInfo{}, err
		}
	} else if picOrderCntType == 1 {
		if err := br.skipBits(1); err != nil {
			return mp4TrackInfo{}, err
		}
		if _, err := br.readSE(); err != nil {
			return mp4TrackInfo{}, err
		}
		if _, err := br.readSE(); err != nil {
			return mp4TrackInfo{}, err
		}
		numRef, err := br.readUE()
		if err != nil {
			return mp4TrackInfo{}, err
		}
		for range numRef {
			if _, err := br.readSE(); err != nil {
				return mp4TrackInfo{}, err
			}
		}
	}

	if _, err := br.readUE(); err != nil { // max_num_ref_frames
		return mp4TrackInfo{}, err
	}
	if err := br.skipBits(1); err != nil { // gaps_in_frame_num_value_allowed_flag
		return mp4TrackInfo{}, err
	}
	picWidthInMbsMinus1, err := br.readUE()
	if err != nil {
		return mp4TrackInfo{}, err
	}
	picHeightInMapUnitsMinus1, err := br.readUE()
	if err != nil {
		return mp4TrackInfo{}, err
	}
	frameMbsOnly, err := br.readBit()
	if err != nil {
		return mp4TrackInfo{}, err
	}
	if frameMbsOnly == 0 {
		if err := br.skipBits(1); err != nil { // mb_adaptive_frame_field_flag
			return mp4TrackInfo{}, err
		}
	}
	if err := br.skipBits(1); err != nil { // direct_8x8_inference_flag
		return mp4TrackInfo{}, err
	}
	croppingFlag, err := br.readBit()
	if err != nil {
		return mp4TrackInfo{}, err
	}

	var cropL, cropR, cropT, cropB uint32
	if croppingFlag == 1 {
		if cropL, err = br.readUE(); err != nil {
			return mp4TrackInfo{}, err
		}
		if cropR, err = br.readUE(); err != nil {
			return mp4TrackInfo{}, err
		}
		if cropT, err = br.readUE(); err != nil {
			return mp4TrackInfo{}, err
		}
		if cropB, err = br.readUE(); err != nil {
			return mp4TrackInfo{}, err
		}
	}

	chromaArrayType := chromaFormatIDC
	if separateColourPlane == 1 {
		chromaArrayType = 0
	}
	cropUnitX := uint32(1)
	cropUnitY := uint32(2 - uint32(frameMbsOnly))
	switch chromaArrayType {
	case 1:
		cropUnitX = 2
		cropUnitY *= 2
	case 2:
		cropUnitX = 2
	}

	width := (picWidthInMbsMinus1+1)*16 - (cropL+cropR)*cropUnitX
	height := (2-uint32(frameMbsOnly))*(picHeightInMapUnitsMinus1+1)*16 - (cropT+cropB)*cropUnitY
	if width == 0 || height == 0 || width > math.MaxUint16 || height > math.MaxUint16 {
		return mp4TrackInfo{}, fmt.Errorf("H.264 分辨率异常: %dx%d", width, height)
	}

	return mp4TrackInfo{
		codec:               "h264",
		width:               uint16(width),
		height:              uint16(height),
		chromaFormatIDC:     uint8(chromaFormatIDC),
		bitDepthLumaMinus8:  uint8(bitDepthLumaMinus8),
		bitDepthChromMinus8: uint8(bitDepthChromaMinus8),
	}, nil
}

// parseH265SPS 解析 H.265 SPS NALU，提取 profile_tier_level、分辨率及位深信息
func parseH265SPS(nal []byte) (mp4TrackInfo, error) {
	if len(nal) < 16 {
		return mp4TrackInfo{}, errors.New("H.265 SPS 长度不足")
	}
	rbsp := rbspFromNAL(nal[2:])
	br := bitReader{data: rbsp}

	if err := br.skipBits(4); err != nil { // sps_video_parameter_set_id
		return mp4TrackInfo{}, err
	}
	maxSubLayersMinus1, err := br.readBits(3)
	if err != nil {
		return mp4TrackInfo{}, err
	}
	temporalNesting, err := br.readBit()
	if err != nil {
		return mp4TrackInfo{}, err
	}

	// 解析 profile_tier_level(1, maxSubLayersMinus1)
	profileSpace, err := br.readBits(2)
	if err != nil {
		return mp4TrackInfo{}, err
	}
	tierFlag, err := br.readBit()
	if err != nil {
		return mp4TrackInfo{}, err
	}
	profileIDC, err := br.readBits(5)
	if err != nil {
		return mp4TrackInfo{}, err
	}
	compatFlags, err := br.readBits(32)
	if err != nil {
		return mp4TrackInfo{}, err
	}
	var constraintFlags [6]byte
	for i := range 6 {
		v, err := br.readBits(8)
		if err != nil {
			return mp4TrackInfo{}, err
		}
		constraintFlags[i] = uint8(v)
	}
	levelIDC, err := br.readBits(8)
	if err != nil {
		return mp4TrackInfo{}, err
	}

	subLayerProfilePresent := make([]uint8, maxSubLayersMinus1)
	subLayerLevelPresent := make([]uint8, maxSubLayersMinus1)
	for i := range maxSubLayersMinus1 {
		p, err := br.readBit()
		if err != nil {
			return mp4TrackInfo{}, err
		}
		l, err := br.readBit()
		if err != nil {
			return mp4TrackInfo{}, err
		}
		subLayerProfilePresent[i] = p
		subLayerLevelPresent[i] = l
	}
	if maxSubLayersMinus1 > 0 {
		for i := maxSubLayersMinus1; i < 8; i++ {
			if err := br.skipBits(2); err != nil {
				return mp4TrackInfo{}, err
			}
		}
	}
	for i := range maxSubLayersMinus1 {
		if subLayerProfilePresent[i] == 1 {
			if err := br.skipBits(88); err != nil {
				return mp4TrackInfo{}, err
			}
		}
		if subLayerLevelPresent[i] == 1 {
			if err := br.skipBits(8); err != nil {
				return mp4TrackInfo{}, err
			}
		}
	}

	if _, err := br.readUE(); err != nil { // sps_seq_parameter_set_id
		return mp4TrackInfo{}, err
	}
	chromaFormatIDC, err := br.readUE()
	if err != nil {
		return mp4TrackInfo{}, err
	}
	if chromaFormatIDC == 3 {
		if err := br.skipBits(1); err != nil { // separate_colour_plane_flag
			return mp4TrackInfo{}, err
		}
	}
	width, err := br.readUE()
	if err != nil {
		return mp4TrackInfo{}, err
	}
	height, err := br.readUE()
	if err != nil {
		return mp4TrackInfo{}, err
	}
	confWinFlag, err := br.readBit()
	if err != nil {
		return mp4TrackInfo{}, err
	}
	var winL, winR, winT, winB uint32
	if confWinFlag == 1 {
		if winL, err = br.readUE(); err != nil {
			return mp4TrackInfo{}, err
		}
		if winR, err = br.readUE(); err != nil {
			return mp4TrackInfo{}, err
		}
		if winT, err = br.readUE(); err != nil {
			return mp4TrackInfo{}, err
		}
		if winB, err = br.readUE(); err != nil {
			return mp4TrackInfo{}, err
		}
	}
	bitDepthLumaMinus8, err := br.readUE()
	if err != nil {
		return mp4TrackInfo{}, err
	}
	bitDepthChromaMinus8, err := br.readUE()
	if err != nil {
		return mp4TrackInfo{}, err
	}

	subW, subH := uint32(1), uint32(1)
	if chromaFormatIDC == 1 {
		subW, subH = 2, 2
	} else if chromaFormatIDC == 2 {
		subW, subH = 2, 1
	}
	finalW := width - (winL+winR)*subW
	finalH := height - (winT+winB)*subH
	if finalW == 0 || finalH == 0 || finalW > math.MaxUint16 || finalH > math.MaxUint16 {
		return mp4TrackInfo{}, fmt.Errorf("H.265 分辨率异常: %dx%d", finalW, finalH)
	}

	return mp4TrackInfo{
		codec:               "h265",
		width:               uint16(finalW),
		height:              uint16(finalH),
		chromaFormatIDC:     uint8(chromaFormatIDC),
		bitDepthLumaMinus8:  uint8(bitDepthLumaMinus8),
		bitDepthChromMinus8: uint8(bitDepthChromaMinus8),
		h265ProfileSpace:    uint8(profileSpace),
		h265TierFlag:        tierFlag,
		h265ProfileIDC:      uint8(profileIDC),
		h265CompatFlags:     compatFlags,
		h265ConstraintFlags: constraintFlags,
		h265LevelIDC:        uint8(levelIDC),
		h265MaxSubLayers:    uint8(maxSubLayersMinus1),
		h265TemporalNesting: temporalNesting,
	}, nil
}

// buildBox 打包单个 ISO BMFF box（4 字节长度 + 4 字节类型 + 负载）
func buildBox(boxType string, payload []byte) []byte {
	var out bytes.Buffer
	out.Grow(8 + len(payload))
	_ = binary.Write(&out, binary.BigEndian, uint32(8+len(payload)))
	out.WriteString(boxType)
	out.Write(payload)
	return out.Bytes()
}

// buildFullBox 打包带 version 与 flags 的 ISO BMFF FullBox
func buildFullBox(boxType string, version uint8, flags uint32, payload []byte) []byte {
	var body bytes.Buffer
	body.Grow(4 + len(payload))
	body.WriteByte(version)
	body.WriteByte(byte(flags >> 16))
	body.WriteByte(byte(flags >> 8))
	body.WriteByte(byte(flags))
	body.Write(payload)
	return buildBox(boxType, body.Bytes())
}

// buildFtypBox 生成 MP4 ftyp 文件头 box
func buildFtypBox(codec string) []byte {
	var body bytes.Buffer
	body.WriteString("isom")
	_ = binary.Write(&body, binary.BigEndian, uint32(0x200))
	body.WriteString("isom")
	body.WriteString("iso2")
	if codec == "h264" {
		body.WriteString("avc1")
	} else {
		body.WriteString("hvc1")
	}
	body.WriteString("mp41")
	return buildBox("ftyp", body.Bytes())
}

// buildAvcCBox 构造 H.264 avcC 解码器配置 box
func buildAvcCBox(info mp4TrackInfo, spsList [][]byte, ppsList [][]byte) []byte {
	sps := spsList[0]
	var body bytes.Buffer
	body.WriteByte(1)      // configurationVersion
	body.WriteByte(sps[1]) // AVCProfileIndication
	body.WriteByte(sps[2]) // profile_compatibility
	body.WriteByte(sps[3]) // AVCLevelIndication
	body.WriteByte(0xFF)   // lengthSizeMinusOne = 3 (4 bytes)
	body.WriteByte(0xE0 | byte(len(spsList)&0x1F))
	for _, s := range spsList {
		_ = binary.Write(&body, binary.BigEndian, uint16(len(s)))
		body.Write(s)
	}
	body.WriteByte(byte(len(ppsList)))
	for _, p := range ppsList {
		_ = binary.Write(&body, binary.BigEndian, uint16(len(p)))
		body.Write(p)
	}
	if sps[1] == 100 || sps[1] == 110 || sps[1] == 122 || sps[1] == 144 {
		body.WriteByte(0xFC | (info.chromaFormatIDC & 0x03))
		body.WriteByte(0xF8 | (info.bitDepthLumaMinus8 & 0x07))
		body.WriteByte(0xF8 | (info.bitDepthChromMinus8 & 0x07))
		body.WriteByte(0)
	}
	return buildBox("avcC", body.Bytes())
}

// buildHvcCBox 构造 H.265 hvcC 解码器配置 box
func buildHvcCBox(info mp4TrackInfo, vpsList [][]byte, spsList [][]byte, ppsList [][]byte) []byte {
	var body bytes.Buffer
	body.WriteByte(1) // configurationVersion
	body.WriteByte(((info.h265ProfileSpace & 0x03) << 6) | ((info.h265TierFlag & 0x01) << 5) | (info.h265ProfileIDC & 0x1F))
	_ = binary.Write(&body, binary.BigEndian, info.h265CompatFlags)
	body.Write(info.h265ConstraintFlags[:])
	body.WriteByte(info.h265LevelIDC)
	_ = binary.Write(&body, binary.BigEndian, uint16(0xF000)) // min_spatial_segmentation_idc
	body.WriteByte(0xFC)                                      // parallelismType
	body.WriteByte(0xFC | (info.chromaFormatIDC & 0x03))
	body.WriteByte(0xF8 | (info.bitDepthLumaMinus8 & 0x07))
	body.WriteByte(0xF8 | (info.bitDepthChromMinus8 & 0x07))
	_ = binary.Write(&body, binary.BigEndian, uint16(0)) // avgFrameRate
	numTemporalLayers := info.h265MaxSubLayers + 1
	body.WriteByte(((numTemporalLayers & 0x07) << 3) | ((info.h265TemporalNesting & 0x01) << 2) | 0x03)

	type nalArray struct {
		nalType uint8
		items   [][]byte
	}
	arrays := []nalArray{
		{nalType: 32, items: vpsList},
		{nalType: 33, items: spsList},
		{nalType: 34, items: ppsList},
	}
	nonEmpty := 0
	for _, a := range arrays {
		if len(a.items) > 0 {
			nonEmpty++
		}
	}
	body.WriteByte(byte(nonEmpty))
	for _, a := range arrays {
		if len(a.items) == 0 {
			continue
		}
		body.WriteByte(0x80 | (a.nalType & 0x3F))
		_ = binary.Write(&body, binary.BigEndian, uint16(len(a.items)))
		for _, item := range a.items {
			_ = binary.Write(&body, binary.BigEndian, uint16(len(item)))
			body.Write(item)
		}
	}
	return buildBox("hvcC", body.Bytes())
}

// buildMoovBox 组装包含完整视频轨道与索引表的 moov box
func buildMoovBox(info mp4TrackInfo, configBox []byte, totalTicks uint64, durations []uint32, syncSamples []uint32, sampleSizes []uint32, chunkOffset uint64) []byte {
	identityMatrix := []uint32{0x00010000, 0, 0, 0, 0x00010000, 0, 0, 0, 0x40000000}

	// mvhd (version 1 以支持 64 位 duration)
	var mvhdBody bytes.Buffer
	_ = binary.Write(&mvhdBody, binary.BigEndian, uint64(0)) // creation_time
	_ = binary.Write(&mvhdBody, binary.BigEndian, uint64(0)) // modification_time
	_ = binary.Write(&mvhdBody, binary.BigEndian, uint32(mp4Timescale))
	_ = binary.Write(&mvhdBody, binary.BigEndian, totalTicks)
	_ = binary.Write(&mvhdBody, binary.BigEndian, uint32(0x00010000)) // rate 1.0
	_ = binary.Write(&mvhdBody, binary.BigEndian, uint16(0x0100))     // volume 1.0
	_ = binary.Write(&mvhdBody, binary.BigEndian, uint16(0))          // reserved
	_ = binary.Write(&mvhdBody, binary.BigEndian, uint64(0))          // reserved[2]
	for _, m := range identityMatrix {
		_ = binary.Write(&mvhdBody, binary.BigEndian, m)
	}
	mvhdBody.Write(make([]byte, 24))                         // pre_defined[6]
	_ = binary.Write(&mvhdBody, binary.BigEndian, uint32(2)) // next_track_ID
	mvhdBox := buildFullBox("mvhd", 1, 0, mvhdBody.Bytes())

	// tkhd (version 1)
	var tkhdBody bytes.Buffer
	_ = binary.Write(&tkhdBody, binary.BigEndian, uint64(0))
	_ = binary.Write(&tkhdBody, binary.BigEndian, uint64(0))
	_ = binary.Write(&tkhdBody, binary.BigEndian, uint32(1)) // track_ID
	_ = binary.Write(&tkhdBody, binary.BigEndian, uint32(0)) // reserved
	_ = binary.Write(&tkhdBody, binary.BigEndian, totalTicks)
	_ = binary.Write(&tkhdBody, binary.BigEndian, uint64(0)) // reserved[2]
	_ = binary.Write(&tkhdBody, binary.BigEndian, uint16(0)) // layer
	_ = binary.Write(&tkhdBody, binary.BigEndian, uint16(0)) // alternate_group
	_ = binary.Write(&tkhdBody, binary.BigEndian, uint16(0)) // volume
	_ = binary.Write(&tkhdBody, binary.BigEndian, uint16(0)) // reserved
	for _, m := range identityMatrix {
		_ = binary.Write(&tkhdBody, binary.BigEndian, m)
	}
	_ = binary.Write(&tkhdBody, binary.BigEndian, uint32(info.width)<<16)
	_ = binary.Write(&tkhdBody, binary.BigEndian, uint32(info.height)<<16)
	tkhdBox := buildFullBox("tkhd", 1, 0x000003, tkhdBody.Bytes())

	// mdhd (version 1)
	var mdhdBody bytes.Buffer
	_ = binary.Write(&mdhdBody, binary.BigEndian, uint64(0))
	_ = binary.Write(&mdhdBody, binary.BigEndian, uint64(0))
	_ = binary.Write(&mdhdBody, binary.BigEndian, uint32(mp4Timescale))
	_ = binary.Write(&mdhdBody, binary.BigEndian, totalTicks)
	_ = binary.Write(&mdhdBody, binary.BigEndian, uint16(0x55C4)) // language: und
	_ = binary.Write(&mdhdBody, binary.BigEndian, uint16(0))
	mdhdBox := buildFullBox("mdhd", 1, 0, mdhdBody.Bytes())

	// hdlr
	var hdlrBody bytes.Buffer
	_ = binary.Write(&hdlrBody, binary.BigEndian, uint32(0))
	hdlrBody.WriteString("vide")
	hdlrBody.Write(make([]byte, 12))
	hdlrBody.WriteString("VideoHandler\x00")
	hdlrBox := buildFullBox("hdlr", 0, 0, hdlrBody.Bytes())

	// vmhd
	var vmhdBody bytes.Buffer
	_ = binary.Write(&vmhdBody, binary.BigEndian, uint16(0))
	_ = binary.Write(&vmhdBody, binary.BigEndian, uint16(0))
	_ = binary.Write(&vmhdBody, binary.BigEndian, uint16(0))
	_ = binary.Write(&vmhdBody, binary.BigEndian, uint16(0))
	vmhdBox := buildFullBox("vmhd", 0, 1, vmhdBody.Bytes())

	// dinf -> dref -> url
	urlBox := buildFullBox("url ", 0, 1, nil)
	var drefBody bytes.Buffer
	_ = binary.Write(&drefBody, binary.BigEndian, uint32(1))
	drefBody.Write(urlBox)
	drefBox := buildFullBox("dref", 0, 0, drefBody.Bytes())
	dinfBox := buildBox("dinf", drefBox)

	// stsd -> avc1/hvc1
	var entryBody bytes.Buffer
	entryBody.Write(make([]byte, 6))                          // reserved
	_ = binary.Write(&entryBody, binary.BigEndian, uint16(1)) // data_reference_index
	entryBody.Write(make([]byte, 16))                         // pre_defined & reserved
	_ = binary.Write(&entryBody, binary.BigEndian, info.width)
	_ = binary.Write(&entryBody, binary.BigEndian, info.height)
	_ = binary.Write(&entryBody, binary.BigEndian, uint32(0x00480000)) // horizresolution 72 dpi
	_ = binary.Write(&entryBody, binary.BigEndian, uint32(0x00480000)) // vertresolution 72 dpi
	_ = binary.Write(&entryBody, binary.BigEndian, uint32(0))          // reserved
	_ = binary.Write(&entryBody, binary.BigEndian, uint16(1))          // frame_count
	entryBody.Write(make([]byte, 32))                                  // compressorname
	_ = binary.Write(&entryBody, binary.BigEndian, uint16(0x0018))     // depth
	_ = binary.Write(&entryBody, binary.BigEndian, int16(-1))          // pre_defined
	entryBody.Write(configBox)

	sampleEntryName := "avc1"
	if info.codec == "h265" {
		sampleEntryName = "hvc1"
	}
	sampleEntryBox := buildBox(sampleEntryName, entryBody.Bytes())
	var stsdBody bytes.Buffer
	_ = binary.Write(&stsdBody, binary.BigEndian, uint32(1))
	stsdBody.Write(sampleEntryBox)
	stsdBox := buildFullBox("stsd", 0, 0, stsdBody.Bytes())

	// stts (游程编码压缩相同相邻帧时长)
	type sttsEntry struct {
		count uint32
		delta uint32
	}
	sttsEntries := make([]sttsEntry, 0, 16)
	for _, d := range durations {
		if len(sttsEntries) > 0 && sttsEntries[len(sttsEntries)-1].delta == d {
			sttsEntries[len(sttsEntries)-1].count++
		} else {
			sttsEntries = append(sttsEntries, sttsEntry{count: 1, delta: d})
		}
	}
	var sttsBody bytes.Buffer
	_ = binary.Write(&sttsBody, binary.BigEndian, uint32(len(sttsEntries)))
	for _, e := range sttsEntries {
		_ = binary.Write(&sttsBody, binary.BigEndian, e.count)
		_ = binary.Write(&sttsBody, binary.BigEndian, e.delta)
	}
	sttsBox := buildFullBox("stts", 0, 0, sttsBody.Bytes())

	// stss (仅在存在关键帧时写入)
	var stssBox []byte
	if len(syncSamples) > 0 {
		var stssBody bytes.Buffer
		_ = binary.Write(&stssBody, binary.BigEndian, uint32(len(syncSamples)))
		for _, idx := range syncSamples {
			_ = binary.Write(&stssBody, binary.BigEndian, idx)
		}
		stssBox = buildFullBox("stss", 0, 0, stssBody.Bytes())
	}

	// stsc (全部样本合并为单个连续 chunk)
	var stscBody bytes.Buffer
	_ = binary.Write(&stscBody, binary.BigEndian, uint32(1))
	_ = binary.Write(&stscBody, binary.BigEndian, uint32(1))
	_ = binary.Write(&stscBody, binary.BigEndian, uint32(len(sampleSizes)))
	_ = binary.Write(&stscBody, binary.BigEndian, uint32(1))
	stscBox := buildFullBox("stsc", 0, 0, stscBody.Bytes())

	// stsz
	var stszBody bytes.Buffer
	_ = binary.Write(&stszBody, binary.BigEndian, uint32(0))
	_ = binary.Write(&stszBody, binary.BigEndian, uint32(len(sampleSizes)))
	for _, sz := range sampleSizes {
		_ = binary.Write(&stszBody, binary.BigEndian, sz)
	}
	stszBox := buildFullBox("stsz", 0, 0, stszBody.Bytes())

	// co64 (固定 8 字节偏移，避免重建时 box 尺寸变化)
	var co64Body bytes.Buffer
	_ = binary.Write(&co64Body, binary.BigEndian, uint32(1))
	_ = binary.Write(&co64Body, binary.BigEndian, chunkOffset)
	co64Box := buildFullBox("co64", 0, 0, co64Body.Bytes())

	var stblBuf bytes.Buffer
	stblBuf.Write(stsdBox)
	stblBuf.Write(sttsBox)
	stblBuf.Write(stssBox)
	stblBuf.Write(stscBox)
	stblBuf.Write(stszBox)
	stblBuf.Write(co64Box)
	stblBox := buildBox("stbl", stblBuf.Bytes())

	var minfBuf bytes.Buffer
	minfBuf.Write(vmhdBox)
	minfBuf.Write(dinfBox)
	minfBuf.Write(stblBox)
	minfBox := buildBox("minf", minfBuf.Bytes())

	var mdiaBuf bytes.Buffer
	mdiaBuf.Write(mdhdBox)
	mdiaBuf.Write(hdlrBox)
	mdiaBuf.Write(minfBox)
	mdiaBox := buildBox("mdia", mdiaBuf.Bytes())

	var trakBuf bytes.Buffer
	trakBuf.Write(tkhdBox)
	trakBuf.Write(mdiaBox)
	trakBox := buildBox("trak", trakBuf.Bytes())

	var moovBuf bytes.Buffer
	moovBuf.Write(mvhdBox)
	moovBuf.Write(trakBox)
	return buildBox("moov", moovBuf.Bytes())
}

var (
	ffmpegOnce sync.Once
	ffmpegPath string
)

// detectFFmpeg 检测本机是否安装可用的 ffmpeg 可执行文件
func detectFFmpeg() string {
	ffmpegOnce.Do(func() {
		p, err := exec.LookPath("ffmpeg")
		if err == nil {
			ffmpegPath = p
		}
	})
	return ffmpegPath
}

// transcodeMP4ToH264 调用本机 ffmpeg 将 H.265 MP4 转码为浏览器普遍兼容的 H.264 MP4
func transcodeMP4ToH264(ctx context.Context, inputMP4 []byte) ([]byte, error) {
	bin := detectFFmpeg()
	if bin == "" {
		return nil, errors.New("当前系统未安装 ffmpeg，无法转码 H.265 视频")
	}

	tmpDir, err := os.MkdirTemp("", "mcap-video-*")
	if err != nil {
		return nil, fmt.Errorf("创建临时转码目录失败: %w", err)
	}
	defer os.RemoveAll(tmpDir)

	inPath := filepath.Join(tmpDir, "input.mp4")
	outPath := filepath.Join(tmpDir, "output.mp4")
	if err := os.WriteFile(inPath, inputMP4, 0o600); err != nil {
		return nil, fmt.Errorf("写入待转码视频失败: %w", err)
	}

	cmd := exec.CommandContext(
		ctx,
		bin,
		"-y",
		"-hide_banner",
		"-loglevel", "error",
		"-i", inPath,
		"-c:v", "libx264",
		"-pix_fmt", "yuv420p",
		"-preset", "veryfast",
		"-movflags", "+faststart",
		outPath,
	)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		detail := stderr.String()
		if detail == "" {
			detail = err.Error()
		}
		return nil, fmt.Errorf("ffmpeg 转码 H.264 失败: %s", detail)
	}

	outBytes, err := os.ReadFile(outPath)
	if err != nil {
		return nil, fmt.Errorf("读取转码结果失败: %w", err)
	}
	if len(outBytes) == 0 {
		return nil, strconv.ErrSyntax
	}
	return outBytes, nil
}
