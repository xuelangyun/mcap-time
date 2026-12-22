package mcap

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

const (
	// MCAP v0 魔数与记录操作码
	opFooter       byte = 0x02
	opSchema       byte = 0x03
	opChannel      byte = 0x04
	opMessageIndex byte = 0x07
	opChunkIndex   byte = 0x08
	opStatistics   byte = 0x0B

	magicLen       = 8
	footerRecLen   = 29 // 1字节op + 8字节len + 20字节payload
	tailLen        = footerRecLen + magicLen
	minFileSize    = magicLen + tailLen
	maxSummarySize = 512 << 20 // 512 MiB 上限防止损坏文件导致内存溢出
	maxMsgIdxSize  = 64 << 20  // 64 MiB 单条 MessageIndex 上限
)

var (
	mcapMagic = []byte{0x89, 'M', 'C', 'A', 'P', '0', '\r', '\n'}

	// ErrInvalidMagic 表示文件头或文件尾不是合法的 MCAP v0 魔数
	ErrInvalidMagic = errors.New("无效的 MCAP 文件魔数")
	// ErrNoSummary 表示 MCAP Footer 中未记录 Summary 段（文件未正常封尾或缺少索引）
	ErrNoSummary = errors.New("MCAP 缺少 Summary 索引段")
	// ErrCorruptFile 表示 MCAP 文件结构损坏或偏移越界
	ErrCorruptFile = errors.New("MCAP 文件结构损坏")
)

// TopicDuration 描述单个视频 topic 的精确时长与帧数统计
type TopicDuration struct {
	ChannelID    uint16 `json:"channelId"`    // 通道 ID
	Topic        string `json:"topic"`        // topic 名称
	SchemaName   string `json:"schemaName"`   // 消息 Schema 名称
	FirstFrameNS uint64 `json:"firstFrameNs"` // 首帧纳秒时间戳
	EndFrameNS   uint64 `json:"endFrameNs"`   // 尾帧纳秒时间戳
	DurationNS   uint64 `json:"durationNs"`   // 精确时长（纳秒）
	FrameCount   uint64 `json:"frameCount"`   // 帧数
}

// FileResult 描述单个 MCAP 文件的解析结果
type FileResult struct {
	FileName         string          `json:"fileName"`         // 文件名
	FileSize         int64           `json:"fileSize"`         // 文件大小（字节）
	GlobalStartNS    uint64          `json:"globalStartNs"`    // 全局消息最小时间戳（纳秒）
	GlobalEndNS      uint64          `json:"globalEndNs"`      // 全局消息最大时间戳（纳秒）
	GlobalDurationNS uint64          `json:"globalDurationNs"` // 全局消息时长（纳秒）
	TotalMessages    uint64          `json:"totalMessages"`    // 总消息数
	VideoTopics      []TopicDuration `json:"videoTopics"`      // 视频 topic 列表
}

// chunkSpan 记录 Summary 中一条 ChunkIndex 在缓冲区内的切片区间
type chunkSpan struct {
	start int // body 起始偏移
	end   int // body 结束偏移
}

// chunkRef 记录单个视频通道在某 chunk 内的时间范围与 MessageIndex 偏移
type chunkRef struct {
	startNS      uint64 // chunk 内消息最小时间
	endNS        uint64 // chunk 内消息最大时间
	msgIdxOffset uint64 // MessageIndex 记录文件偏移
}

// channelInfo 记录通道名称与关联的 Schema ID
type channelInfo struct {
	topic    string // topic 名称
	schemaID uint16 // Schema ID
}

// offsetTask 表示需要按文件偏移顺序读取的 MessageIndex 任务
type offsetTask struct {
	offset uint64 // 文件内字节偏移
	cid    uint16 // 期望归属的通道 ID
}

// timeRange 记录通道通过 MessageIndex 扫描到的精确极值时间与消息数
type timeRange struct {
	hasTime bool   // 是否已采集到时间戳
	minNS   uint64 // 最小时间戳
	maxNS   uint64 // 最大时间戳
	count   uint64 // MessageIndex 累计条目数
}

// summaryState 保存单个 MCAP Summary 解析过程中的具名索引状态
type summaryState struct {
	schemas       map[uint16]string      // Schema ID 到名称的映射
	channels      map[uint16]channelInfo // Channel ID 到通道信息映射
	chanMsgCounts map[uint16]uint64      // Statistics 中每通道消息总数
	videoChannels map[uint16]channelInfo // 筛选出的视频通道集合
	videoChunks   map[uint16][]chunkRef  // 每个视频通道关联的 ChunkIndex 列表
	seenOffsets   map[uint64]struct{}    // 已入队的 MessageIndex 文件偏移去重集
	tasks         []offsetTask           // 待顺序读取的 MessageIndex 任务列表
}

// newSummaryState 创建空的 Summary 解析状态
func newSummaryState() *summaryState {
	return &summaryState{
		schemas:       make(map[uint16]string, 32),
		channels:      make(map[uint16]channelInfo, 64),
		chanMsgCounts: make(map[uint16]uint64, 64),
		videoChannels: make(map[uint16]channelInfo, 8),
		videoChunks:   make(map[uint16][]chunkRef, 8),
		seenOffsets:   make(map[uint64]struct{}, 32),
		tasks:         make([]offsetTask, 0, 32),
	}
}

// Parser 可复用内部缓冲区，适合扫描大量 MCAP 文件以降低内存分配与 GC 开销
type Parser struct {
	tailBuf    []byte // 文件尾部预读缓冲区（合并 Footer 与 Summary 顺序读取）
	summaryBuf []byte // Summary 段复用缓冲区
	msgIdxBuf  []byte // MessageIndex 复用缓冲区
	readBuf    []byte // 相邻 MessageIndex 连续读取缓冲区
}

const (
	tailPrefetchSize   = 512 << 10 // 尾部顺序预读窗口 512 KiB，大多数文件可 1 次顺序读拿到 Footer+Summary
	msgIdxPrefetchSize = 64 << 10  // 单条/末条 MessageIndex 顺序预读窗口 64 KiB，避免 9B 头+体两次 I/O
)

// NewParser 创建可复用缓冲区的 MCAP 解析器
func NewParser() *Parser {
	return &Parser{
		tailBuf:    make([]byte, 0, tailPrefetchSize),
		summaryBuf: make([]byte, 0, 2<<20),
		msgIdxBuf:  make([]byte, 0, 128<<10),
		readBuf:    make([]byte, 0, 2<<20),
	}
}

// ParseVideoDurations 解析单个 MCAP 文件内所有视频 topic 的精确时长
func ParseVideoDurations(filePath string) (FileResult, error) {
	return NewParser().ParseVideoDurations(filePath)
}

// ParseVideoDurations 复用缓冲区解析单个 MCAP 文件的视频 topic 精确时长
func (p *Parser) ParseVideoDurations(filePath string) (FileResult, error) {
	f, err := os.Open(filePath)
	if err != nil {
		return FileResult{}, err
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return FileResult{}, err
	}
	fileSize := info.Size()
	if fileSize < minFileSize {
		return FileResult{}, fmt.Errorf("%w: 文件过小(%d bytes)", ErrCorruptFile, fileSize)
	}

	// 校验文件头魔数
	var head [magicLen]byte
	if _, err := io.ReadFull(io.NewSectionReader(f, 0, magicLen), head[:]); err != nil {
		return FileResult{}, err
	}
	if !bytes.Equal(head[:], mcapMagic) {
		return FileResult{}, ErrInvalidMagic
	}

	// 一次性顺序预读文件尾部最多 512 KiB，合并 Footer 校验与 Summary 读取，减少小块随机 I/O
	tailWinLen := int64(tailPrefetchSize)
	if fileSize < tailWinLen {
		tailWinLen = fileSize
	}
	tailWinStart := fileSize - tailWinLen
	if cap(p.tailBuf) < int(tailWinLen) {
		p.tailBuf = make([]byte, int(tailWinLen))
	} else {
		p.tailBuf = p.tailBuf[:int(tailWinLen)]
	}
	if _, err := io.ReadFull(io.NewSectionReader(f, tailWinStart, tailWinLen), p.tailBuf); err != nil {
		return FileResult{}, err
	}
	tail := p.tailBuf[len(p.tailBuf)-tailLen:]
	if !bytes.Equal(tail[footerRecLen:], mcapMagic) {
		return FileResult{}, ErrInvalidMagic
	}
	if tail[0] != opFooter || binary.LittleEndian.Uint64(tail[1:9]) != 20 {
		return FileResult{}, fmt.Errorf("%w: Footer 记录格式异常", ErrCorruptFile)
	}

	summaryStart := binary.LittleEndian.Uint64(tail[9:17])
	summaryOffsetStart := binary.LittleEndian.Uint64(tail[17:25])
	if summaryStart == 0 {
		return FileResult{}, ErrNoSummary
	}

	summarySectionEnd := uint64(fileSize - tailLen)
	summaryEnd := summarySectionEnd
	if summaryOffsetStart > summaryStart && summaryOffsetStart <= summarySectionEnd {
		summaryEnd = summaryOffsetStart
	}
	if summaryStart < magicLen || summaryEnd <= summaryStart || summaryEnd > summarySectionEnd {
		return FileResult{}, fmt.Errorf("%w: Summary 偏移非法(%d..%d)", ErrCorruptFile, summaryStart, summaryEnd)
	}

	summaryLen := summaryEnd - summaryStart
	if summaryLen > maxSummarySize {
		return FileResult{}, fmt.Errorf("%w: Summary 体积过大(%d bytes)", ErrCorruptFile, summaryLen)
	}

	// 优先直接切片复用尾部顺序预读窗口，仅当 Summary 超过预读窗口时补读前段，零重复读取
	var buf []byte
	if summaryStart >= uint64(tailWinStart) {
		relStart := int(summaryStart - uint64(tailWinStart))
		relEnd := int(summaryEnd - uint64(tailWinStart))
		buf = p.tailBuf[relStart:relEnd]
	} else {
		if cap(p.summaryBuf) < int(summaryLen) {
			p.summaryBuf = make([]byte, int(summaryLen))
		} else {
			p.summaryBuf = p.summaryBuf[:int(summaryLen)]
		}
		prefixEnd := summaryEnd
		if prefixEnd > uint64(tailWinStart) {
			prefixEnd = uint64(tailWinStart)
		}
		prefixLen := int(prefixEnd - summaryStart)
		if _, err := io.ReadFull(io.NewSectionReader(f, int64(summaryStart), int64(prefixLen)), p.summaryBuf[:prefixLen]); err != nil {
			return FileResult{}, fmt.Errorf("读取 Summary 失败: %w", err)
		}
		if summaryEnd > uint64(tailWinStart) {
			overlapLen := int(summaryEnd - uint64(tailWinStart))
			copy(p.summaryBuf[prefixLen:], p.tailBuf[:overlapLen])
		}
		buf = p.summaryBuf
	}

	res := FileResult{
		FileName: filepath.Base(filePath),
		FileSize: fileSize,
	}

	state := newSummaryState()
	chunkSpans := make([]chunkSpan, 0, 256)

	// 第一遍遍历 Summary：提取 Schema、Channel、Statistics 与 ChunkIndex 区间
	pos := 0
	for pos < len(buf) {
		if pos+9 > len(buf) {
			return FileResult{}, fmt.Errorf("%w: Summary 记录头截断", ErrCorruptFile)
		}
		op := buf[pos]
		rlen := binary.LittleEndian.Uint64(buf[pos+1 : pos+9])
		pos += 9
		if rlen > uint64(len(buf)-pos) {
			return FileResult{}, fmt.Errorf("%w: Summary 记录体越界", ErrCorruptFile)
		}
		body := buf[pos : pos+int(rlen)]

		switch op {
		case opSchema:
			if id, name, ok := parseSchemaRecord(body); ok {
				state.schemas[id] = name
			}
		case opChannel:
			if id, ch, ok := parseChannelRecord(body); ok {
				state.channels[id] = ch
			}
		case opStatistics:
			totalMsg, startNS, endNS, globalDur, ok := state.parseStatisticsRecord(body)
			if ok {
				res.TotalMessages = totalMsg
				res.GlobalStartNS = startNS
				res.GlobalEndNS = endNS
				res.GlobalDurationNS = globalDur
			}
		case opChunkIndex:
			chunkSpans = append(chunkSpans, chunkSpan{start: pos, end: pos + int(rlen)})
		}
		pos += int(rlen)
	}

	// 筛选视频通道
	for cid, ch := range state.channels {
		if isVideoChannel(ch.topic, state.schemas[ch.schemaID]) {
			state.videoChannels[cid] = ch
		}
	}
	if len(state.videoChannels) == 0 {
		return res, nil
	}

	// 第二遍遍历 ChunkIndex：仅收集视频通道的 chunk 时间窗与 MessageIndex 偏移
	for _, span := range chunkSpans {
		state.parseChunkIndexForVideos(buf[span.start:span.end])
	}

	// 为每个视频通道选出候选首尾 chunk，合并为按文件偏移升序排列的顺序读取列表
	for cid := range state.videoChannels {
		state.collectCandidateOffsets(cid)
	}
	sort.Slice(state.tasks, func(i, j int) bool {
		return state.tasks[i].offset < state.tasks[j].offset
	})

	// MessageIndex 已按文件偏移排序；合并相邻索引读取，减少小块 I/O。
	ranges, err := p.readMessageIndexRanges(f, fileSize, state.tasks)
	if err != nil {
		return FileResult{}, err
	}

	// 组装每个视频 topic 的最终统计结果
	res.VideoTopics = make([]TopicDuration, 0, len(state.videoChannels))
	for cid, ch := range state.videoChannels {
		var firstNS, endNS uint64
		var hasTime bool

		if tr, ok := ranges[cid]; ok && tr.hasTime {
			firstNS = tr.minNS
			endNS = tr.maxNS
			hasTime = true
		} else if refs := state.videoChunks[cid]; len(refs) > 0 {
			// 无 MessageIndex 偏移时降级采用 ChunkIndex 起止时间
			firstNS, endNS = chunkMinMax(refs)
			hasTime = true
		}

		var durNS uint64
		if hasTime && endNS >= firstNS {
			durNS = endNS - firstNS
		}

		frames := state.chanMsgCounts[cid]
		if frames == 0 {
			frames = ranges[cid].count
		}

		res.VideoTopics = append(res.VideoTopics, TopicDuration{
			ChannelID:    cid,
			Topic:        ch.topic,
			SchemaName:   state.schemas[ch.schemaID],
			FirstFrameNS: firstNS,
			EndFrameNS:   endNS,
			DurationNS:   durNS,
			FrameCount:   frames,
		})
	}

	sort.Slice(res.VideoTopics, func(i, j int) bool {
		return res.VideoTopics[i].Topic < res.VideoTopics[j].Topic
	})
	return res, nil
}

const (
	maxIndexBatchGap  = 1 << 20 // 相邻索引间隙不超过 1 MiB 时合并为一次 SSD 顺序读
	maxIndexBatchSize = 8 << 20 // 单次连续读取最多 8 MiB
)

// readMessageIndexRanges 按文件偏移升序合并相邻索引，用大块顺序读替代小块随机 I/O。
func (p *Parser) readMessageIndexRanges(f *os.File, fileSize int64, tasks []offsetTask) (map[uint16]timeRange, error) {
	ranges := make(map[uint16]timeRange, 8)
	limit := uint64(fileSize - tailLen)
	for i := 0; i < len(tasks); {
		j := i + 1
		for j < len(tasks) &&
			tasks[j].offset > tasks[j-1].offset &&
			tasks[j].offset-tasks[j-1].offset <= maxIndexBatchGap &&
			tasks[j].offset-tasks[i].offset <= maxIndexBatchSize {
			j++
		}

		// 至少两条索引时直接按预读窗口一次性顺序读取整段，避免先发一次 9 字节头探针 I/O。
		batched := false
		if j-i >= 2 {
			start := tasks[i].offset
			lastOff := tasks[j-1].offset
			if start >= magicLen && lastOff+9 <= limit {
				prefetchEnd := lastOff + msgIdxPrefetchSize
				if prefetchEnd > limit {
					prefetchEnd = limit
				}
				if maxEnd := start + maxIndexBatchSize; prefetchEnd > maxEnd {
					prefetchEnd = maxEnd
				}
				if prefetchEnd > start && prefetchEnd-start <= maxIndexBatchSize {
					batchLen := int(prefetchEnd - start)
					if cap(p.readBuf) < batchLen {
						p.readBuf = make([]byte, batchLen)
					} else {
						p.readBuf = p.readBuf[:batchLen]
					}
					if _, readErr := io.ReadFull(io.NewSectionReader(f, int64(start), int64(batchLen)), p.readBuf); readErr == nil {
						lastRel := int(lastOff - start)
						if lastRel+9 <= len(p.readBuf) && p.readBuf[lastRel] == opMessageIndex {
							lastLen := binary.LittleEndian.Uint64(p.readBuf[lastRel+1 : lastRel+9])
							end := lastOff + 9 + lastLen
							if lastLen >= 6 && lastLen <= maxMsgIdxSize && end <= limit && end-start <= maxIndexBatchSize {
								needLen := int(end - start)
								ready := true
								if needLen > len(p.readBuf) {
									extraLen := needLen - len(p.readBuf)
									if cap(p.readBuf) < needLen {
										grown := make([]byte, needLen)
										copy(grown, p.readBuf)
										p.readBuf = grown
									} else {
										p.readBuf = p.readBuf[:needLen]
									}
									if _, extraErr := io.ReadFull(io.NewSectionReader(f, int64(prefetchEnd), int64(extraLen)), p.readBuf[batchLen:needLen]); extraErr != nil {
										ready = false
									}
								}
								if ready {
									for k := i; k < j; k++ {
										rel := int(tasks[k].offset - start)
										tr, ok, parseErr := parseMessageIndexRecord(p.readBuf[rel:], tasks[k].cid)
										if parseErr != nil {
											return nil, parseErr
										}
										if ok {
											mergeTimeRange(ranges, tasks[k].cid, tr)
										}
									}
									batched = true
								}
							}
						}
					}
				}
			}
		}

		if batched {
			i = j
			continue
		}

		tr, ok, err := p.readMessageIndexRange(f, fileSize, tasks[i].offset, tasks[i].cid)
		if err != nil {
			return nil, err
		}
		if ok {
			mergeTimeRange(ranges, tasks[i].cid, tr)
		}
		i++
	}
	return ranges, nil
}

func mergeTimeRange(ranges map[uint16]timeRange, cid uint16, tr timeRange) {
	cur := ranges[cid]
	if !cur.hasTime {
		ranges[cid] = tr
		return
	}
	if tr.minNS < cur.minNS {
		cur.minNS = tr.minNS
	}
	if tr.maxNS > cur.maxNS {
		cur.maxNS = tr.maxNS
	}
	cur.count += tr.count
	ranges[cid] = cur
}

// parseMessageIndexRecord 从已读取的数据片段解析一条 MessageIndex。
func parseMessageIndexRecord(record []byte, expectedCID uint16) (timeRange, bool, error) {
	if len(record) < 9 || record[0] != opMessageIndex {
		return timeRange{}, false, fmt.Errorf("%w: MessageIndex 记录头异常", ErrCorruptFile)
	}
	rlen := binary.LittleEndian.Uint64(record[1:9])
	if rlen < 6 || rlen > maxMsgIdxSize || rlen > uint64(len(record)-9) {
		return timeRange{}, false, fmt.Errorf("%w: MessageIndex 长度异常(%d)", ErrCorruptFile, rlen)
	}
	body := record[9 : 9+int(rlen)]
	cid := binary.LittleEndian.Uint16(body[0:2])
	if cid != expectedCID {
		return timeRange{}, false, nil
	}
	arrLen := binary.LittleEndian.Uint32(body[2:6])
	if uint64(6)+uint64(arrLen) > rlen {
		return timeRange{}, false, fmt.Errorf("%w: MessageIndex 数组越界", ErrCorruptFile)
	}
	count := uint64(arrLen / 16)
	if count == 0 {
		return timeRange{}, false, nil
	}
	records := body[6 : 6+int(count*16)]
	minTS := binary.LittleEndian.Uint64(records[0:8])
	maxTS := minTS
	for i := 16; i < len(records); i += 16 {
		ts := binary.LittleEndian.Uint64(records[i : i+8])
		if ts < minTS { minTS = ts }
		if ts > maxTS { maxTS = ts }
	}
	return timeRange{hasTime:true,minNS:minTS,maxNS:maxTS,count:count}, true, nil
}

// readMessageIndexRange 在指定偏移顺序预读一条未压缩 MessageIndex 记录并提取精确首尾时间戳（常规记录 1 次 I/O 完成）
func (p *Parser) readMessageIndexRange(f *os.File, fileSize int64, offset uint64, expectedCID uint16) (timeRange, bool, error) {
	limit := fileSize - tailLen
	if offset < magicLen || int64(offset)+9 > limit {
		return timeRange{}, false, fmt.Errorf("%w: MessageIndex 偏移越界(%d)", ErrCorruptFile, offset)
	}

	avail := limit - int64(offset)
	prefetch := int64(msgIdxPrefetchSize)
	if avail < prefetch {
		prefetch = avail
	}
	if cap(p.msgIdxBuf) < int(prefetch) {
		p.msgIdxBuf = make([]byte, int(prefetch))
	} else {
		p.msgIdxBuf = p.msgIdxBuf[:int(prefetch)]
	}
	if _, err := io.ReadFull(io.NewSectionReader(f, int64(offset), prefetch), p.msgIdxBuf); err != nil {
		return timeRange{}, false, err
	}
	if p.msgIdxBuf[0] != opMessageIndex {
		return timeRange{}, false, fmt.Errorf("%w: 偏移 %d 处非 MessageIndex 记录(op=%d)", ErrCorruptFile, offset, p.msgIdxBuf[0])
	}
	rlen := binary.LittleEndian.Uint64(p.msgIdxBuf[1:9])
	if rlen < 6 || rlen > maxMsgIdxSize || int64(offset)+9+int64(rlen) > limit {
		return timeRange{}, false, fmt.Errorf("%w: MessageIndex 长度异常(%d)", ErrCorruptFile, rlen)
	}

	needLen := 9 + int(rlen)
	if needLen > int(prefetch) {
		extraLen := needLen - int(prefetch)
		if cap(p.msgIdxBuf) < needLen {
			grown := make([]byte, needLen)
			copy(grown, p.msgIdxBuf)
			p.msgIdxBuf = grown
		} else {
			p.msgIdxBuf = p.msgIdxBuf[:needLen]
		}
		if _, err := io.ReadFull(io.NewSectionReader(f, int64(offset)+prefetch, int64(extraLen)), p.msgIdxBuf[int(prefetch):needLen]); err != nil {
			return timeRange{}, false, err
		}
	}

	return parseMessageIndexRecord(p.msgIdxBuf[:needLen], expectedCID)
}

// parseSchemaRecord 解析 Schema 记录，提取 schemaID 与名称
func parseSchemaRecord(body []byte) (uint16, string, bool) {
	if len(body) < 6 {
		return 0, "", false
	}
	id := binary.LittleEndian.Uint16(body[0:2])
	nameLen := binary.LittleEndian.Uint32(body[2:6])
	if uint64(6)+uint64(nameLen) > uint64(len(body)) {
		return 0, "", false
	}
	return id, string(body[6 : 6+nameLen]), true
}

// parseChannelRecord 解析 Channel 记录，提取 channelID、topic 与 schemaID
func parseChannelRecord(body []byte) (uint16, channelInfo, bool) {
	if len(body) < 8 {
		return 0, channelInfo{}, false
	}
	id := binary.LittleEndian.Uint16(body[0:2])
	schemaID := binary.LittleEndian.Uint16(body[2:4])
	topicLen := binary.LittleEndian.Uint32(body[4:8])
	if uint64(8)+uint64(topicLen) > uint64(len(body)) {
		return 0, channelInfo{}, false
	}
	topic := string(body[8 : 8+topicLen])
	return id, channelInfo{topic: topic, schemaID: schemaID}, true
}

// parseStatisticsRecord 解析 Statistics 记录，读取总消息数、全局起止时间、全局时长与每通道计数
func (s *summaryState) parseStatisticsRecord(body []byte) (uint64, uint64, uint64, uint64, bool) {
	if len(body) < 46 {
		return 0, 0, 0, 0, false
	}
	msgCount := binary.LittleEndian.Uint64(body[0:8])
	startNS := binary.LittleEndian.Uint64(body[26:34])
	endNS := binary.LittleEndian.Uint64(body[34:42])
	mapLen := binary.LittleEndian.Uint32(body[42:46])
	if uint64(46)+uint64(mapLen) <= uint64(len(body)) {
		entries := body[46 : 46+int(mapLen)]
		for i := 0; i+10 <= len(entries); i += 10 {
			cid := binary.LittleEndian.Uint16(entries[i : i+2])
			cnt := binary.LittleEndian.Uint64(entries[i+2 : i+10])
			s.chanMsgCounts[cid] = cnt
		}
	}
	var durNS uint64
	if endNS >= startNS {
		durNS = endNS - startNS
	}
	return msgCount, startNS, endNS, durNS, true
}

// parseChunkIndexForVideos 仅提取属于视频通道的 ChunkIndex 索引偏移
func (s *summaryState) parseChunkIndexForVideos(body []byte) {
	if len(body) < 36 {
		return
	}
	cStart := binary.LittleEndian.Uint64(body[0:8])
	cEnd := binary.LittleEndian.Uint64(body[8:16])
	mapLen := binary.LittleEndian.Uint32(body[32:36])
	if uint64(36)+uint64(mapLen) > uint64(len(body)) {
		return
	}
	entries := body[36 : 36+int(mapLen)]
	for i := 0; i+10 <= len(entries); i += 10 {
		cid := binary.LittleEndian.Uint16(entries[i : i+2])
		if _, isVideo := s.videoChannels[cid]; !isVideo {
			continue
		}
		idxOff := binary.LittleEndian.Uint64(entries[i+2 : i+10])
		s.videoChunks[cid] = append(s.videoChunks[cid], chunkRef{
			startNS:      cStart,
			endNS:        cEnd,
			msgIdxOffset: idxOff,
		})
	}
}

// collectCandidateOffsets 选出可能包含首帧或尾帧的所有重叠候选 chunk 的 MessageIndex 偏移
func (s *summaryState) collectCandidateOffsets(cid uint16) {
	refs := s.videoChunks[cid]
	if len(refs) == 0 {
		return
	}

	hasValidOffset := false
	var minStart, firstEndBound uint64
	var maxEnd, lastStartBound uint64

	for _, ref := range refs {
		if ref.msgIdxOffset == 0 {
			continue
		}
		if !hasValidOffset {
			hasValidOffset = true
			minStart = ref.startNS
			firstEndBound = ref.endNS
			maxEnd = ref.endNS
			lastStartBound = ref.startNS
			continue
		}
		if ref.startNS < minStart {
			minStart = ref.startNS
			firstEndBound = ref.endNS
		}
		if ref.endNS > maxEnd {
			maxEnd = ref.endNS
			lastStartBound = ref.startNS
		}
	}
	if !hasValidOffset {
		return
	}

	for _, ref := range refs {
		if ref.msgIdxOffset == 0 {
			continue
		}
		if ref.startNS <= firstEndBound || ref.endNS >= lastStartBound {
			if _, exists := s.seenOffsets[ref.msgIdxOffset]; !exists {
				s.seenOffsets[ref.msgIdxOffset] = struct{}{}
				s.tasks = append(s.tasks, offsetTask{offset: ref.msgIdxOffset, cid: cid})
			}
		}
	}
}

// chunkMinMax 计算无 MessageIndex 时的 ChunkIndex 最小起止时间
func chunkMinMax(refs []chunkRef) (uint64, uint64) {
	minNS := refs[0].startNS
	maxNS := refs[0].endNS
	for _, ref := range refs[1:] {
		if ref.startNS < minNS {
			minNS = ref.startNS
		}
		if ref.endNS > maxNS {
			maxNS = ref.endNS
		}
	}
	return minNS, maxNS
}

// isVideoChannel 判断通道是否为视频 topic（匹配 topic 含 video 或 schema 为图像/视频类型）
func isVideoChannel(topic string, schemaName string) bool {
	lowerTopic := strings.ToLower(topic)
	if strings.Contains(lowerTopic, "video") {
		return true
	}
	lowerSchema := strings.ToLower(schemaName)
	return strings.Contains(lowerSchema, "compressedvideo") ||
		strings.Contains(lowerSchema, "compressedimage") ||
		strings.Contains(lowerSchema, "sensor_msgs/msg/image")
}
