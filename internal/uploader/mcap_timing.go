package uploader

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"strconv"
	"sync"
)

const timingTailPrefetchSize = 512 << 10

var timingTailBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, timingTailPrefetchSize)
		return &b
	},
}

var mcapMagicBytes = []byte{137, 77, 67, 65, 80, 48, 13, 10}

// FormatUnixNS 将纳秒时间戳格式化为「秒.9位小数」Unix 时间字符串（对齐 MCAP Inspector）
func FormatUnixNS(ns uint64) string {
	sec := ns / 1_000_000_000
	rem := ns % 1_000_000_000
	return fmt.Sprintf("%d.%09d", sec, rem)
}

func makeRecordingTiming(startNS, endNS uint64, source string) (RecordingTiming, error) {
	if endNS < startNS {
		return RecordingTiming{}, fmt.Errorf("MCAP 记录结束时间早于开始时间")
	}
	return RecordingTiming{
		StartTimeNs:     strconv.FormatUint(startNS, 10),
		EndTimeNs:       strconv.FormatUint(endNS, 10),
		StartTimeUnix:   FormatUnixNS(startNS),
		EndTimeUnix:     FormatUnixNS(endNS),
		DurationSeconds: float64(endNS-startNS) / 1e9,
		Source:          source,
	}, nil
}

// ReadRecordingTiming 解析 MCAP 文件的真实采集起止时间（逻辑对齐 MCAP Inspector mcap.cjs）
func ReadRecordingTiming(filePath string) (RecordingTiming, error) {
	f, err := os.Open(filePath)
	if err != nil {
		return RecordingTiming{}, err
	}
	defer f.Close()

	st, err := f.Stat()
	if err != nil {
		return RecordingTiming{}, err
	}
	size := st.Size()
	if size < 45 {
		return RecordingTiming{}, fmt.Errorf("文件不是有效 MCAP")
	}

	head := make([]byte, 8)
	if _, err := io.ReadFull(io.NewSectionReader(f, 0, 8), head); err != nil {
		return RecordingTiming{}, fmt.Errorf("文件不是有效 MCAP: %w", err)
	}
	if !bytes.Equal(head, mcapMagicBytes) {
		return RecordingTiming{}, fmt.Errorf("文件不是有效 MCAP")
	}

	// 一次性顺序预读末尾最多 512 KiB（复用缓冲池避免大目录扫描 GC 抖动），合并 Footer 与 Summary 读取
	tailWinLen := int64(timingTailPrefetchSize)
	if size < tailWinLen {
		tailWinLen = size
	}
	tailWinStart := size - tailWinLen
	bufPtr := timingTailBufPool.Get().(*[]byte)
	defer timingTailBufPool.Put(bufPtr)
	tailBuf := (*bufPtr)[:int(tailWinLen)]
	if _, err := io.ReadFull(io.NewSectionReader(f, tailWinStart, tailWinLen), tailBuf); err != nil {
		return RecordingTiming{}, fmt.Errorf("读取 MCAP Footer 失败: %w", err)
	}
	footer := tailBuf[len(tailBuf)-37:]
	if footer[0] != 2 || binary.LittleEndian.Uint64(footer[1:9]) != 20 || !bytes.Equal(footer[29:37], mcapMagicBytes) {
		return RecordingTiming{}, fmt.Errorf("MCAP 缺少有效 Footer，可能尚未写入完成")
	}

	summaryStart := binary.LittleEndian.Uint64(footer[9:17])
	summaryOffsetStart := binary.LittleEndian.Uint64(footer[17:25])
	dataLimit := uint64(size - 37)
	if summaryStart != 0 && (summaryStart < 8 || summaryStart >= dataLimit) {
		return RecordingTiming{}, fmt.Errorf("MCAP 索引地址无效")
	}
	summaryEnd := dataLimit
	if summaryStart != 0 && summaryOffsetStart > summaryStart && summaryOffsetStart <= dataLimit {
		summaryEnd = summaryOffsetStart
	}

	var (
		hasTiming bool
		timing    RecordingTiming
		hasBounds bool
		earliest  uint64
		latest    uint64
	)
	addBounds := func(startNS, endNS uint64) error {
		if endNS < startNS {
			return fmt.Errorf("MCAP 记录结束时间早于开始时间")
		}
		if !hasBounds {
			earliest = startNS
			latest = endNS
			hasBounds = true
			return nil
		}
		if startNS < earliest {
			earliest = startNS
		}
		if endNS > latest {
			latest = endNS
		}
		return nil
	}

	readAt := func(off, length uint64) ([]byte, error) {
		buf := make([]byte, length)
		if _, err := io.ReadFull(io.NewSectionReader(f, int64(off), int64(length)), buf); err != nil {
			return nil, fmt.Errorf("MCAP 文件被截断")
		}
		return buf, nil
	}

	scanRecords := func(start, limit uint64, visitor func(op byte, payloadOff, length uint64) (bool, error)) error {
		off := start
		for off < limit {
			if limit-off < 9 {
				return fmt.Errorf("MCAP 记录头被截断")
			}
			hdr, err := readAt(off, 9)
			if err != nil {
				return err
			}
			recLen := binary.LittleEndian.Uint64(hdr[1:9])
			if off+9+recLen > limit {
				return fmt.Errorf("MCAP 记录长度无效")
			}
			cont, err := visitor(hdr[0], off+9, recLen)
			if err != nil {
				return err
			}
			if !cont {
				return nil
			}
			off += 9 + recLen
		}
		return nil
	}

	if summaryStart != 0 {
		sumLen := summaryEnd - summaryStart
		if sumLen <= 8*1024*1024 {
			var sumBuf []byte
			if summaryStart >= uint64(tailWinStart) {
				sumBuf = tailBuf[summaryStart-uint64(tailWinStart) : summaryEnd-uint64(tailWinStart)]
			} else {
				sumBuf = make([]byte, sumLen)
				prefixEnd := summaryEnd
				if prefixEnd > uint64(tailWinStart) {
					prefixEnd = uint64(tailWinStart)
				}
				prefixLen := int(prefixEnd - summaryStart)
				if _, err := io.ReadFull(io.NewSectionReader(f, int64(summaryStart), int64(prefixLen)), sumBuf[:prefixLen]); err != nil {
					return RecordingTiming{}, fmt.Errorf("MCAP 文件被截断")
				}
				if summaryEnd > uint64(tailWinStart) {
					copy(sumBuf[prefixLen:], tailBuf[:int(summaryEnd-uint64(tailWinStart))])
				}
			}
			off := uint64(0)
			for off < sumLen {
				if sumLen-off < 9 {
					return RecordingTiming{}, fmt.Errorf("MCAP 记录头被截断")
				}
				op := sumBuf[off]
				recLen := binary.LittleEndian.Uint64(sumBuf[off+1 : off+9])
				if off+9+recLen > sumLen {
					return RecordingTiming{}, fmt.Errorf("MCAP 记录长度无效")
				}
				body := sumBuf[off+9 : off+9+recLen]
				switch op {
				case 11: // Statistics
					if recLen < 46 {
						return RecordingTiming{}, fmt.Errorf("MCAP Statistics 记录损坏")
					}
					if binary.LittleEndian.Uint64(body[0:8]) > 0 {
						t, err := makeRecordingTiming(binary.LittleEndian.Uint64(body[26:34]), binary.LittleEndian.Uint64(body[34:42]), "statistics")
						if err != nil {
							return RecordingTiming{}, err
						}
						timing = t
						hasTiming = true
					}
				case 8: // ChunkIndex
					if recLen < 36 {
						return RecordingTiming{}, fmt.Errorf("MCAP ChunkIndex 记录损坏")
					}
					if err := addBounds(binary.LittleEndian.Uint64(body[0:8]), binary.LittleEndian.Uint64(body[8:16])); err != nil {
						return RecordingTiming{}, err
					}
				}
				if hasTiming {
					break
				}
				off += 9 + recLen
			}
		} else {
			err := scanRecords(summaryStart, summaryEnd, func(op byte, payloadOff, recLen uint64) (bool, error) {
				switch op {
				case 11:
					if recLen < 46 {
						return false, fmt.Errorf("MCAP Statistics 记录损坏")
					}
					body, err := readAt(payloadOff, 42)
					if err != nil {
						return false, err
					}
					if binary.LittleEndian.Uint64(body[0:8]) > 0 {
						t, err := makeRecordingTiming(binary.LittleEndian.Uint64(body[26:34]), binary.LittleEndian.Uint64(body[34:42]), "statistics")
						if err != nil {
							return false, err
						}
						timing = t
						hasTiming = true
						return false, nil
					}
				case 8:
					if recLen < 36 {
						return false, fmt.Errorf("MCAP ChunkIndex 记录损坏")
					}
					body, err := readAt(payloadOff, 16)
					if err != nil {
						return false, err
					}
					if err := addBounds(binary.LittleEndian.Uint64(body[0:8]), binary.LittleEndian.Uint64(body[8:16])); err != nil {
						return false, err
					}
				}
				return true, nil
			})
			if err != nil {
				return RecordingTiming{}, err
			}
		}
		if !hasTiming && hasBounds {
			t, err := makeRecordingTiming(earliest, latest, "chunk-index")
			if err != nil {
				return RecordingTiming{}, err
			}
			timing = t
			hasTiming = true
		}
	}

	if !hasTiming || summaryStart == 0 {
		hasBounds = false
		limit := dataLimit
		if summaryStart != 0 {
			limit = summaryStart
		}
		err := scanRecords(8, limit, func(op byte, payloadOff, recLen uint64) (bool, error) {
			if op == 15 {
				return false, nil
			}
			switch op {
			case 5: // Message
				if recLen < 22 {
					return false, fmt.Errorf("MCAP Message 记录损坏")
				}
				body, err := readAt(payloadOff, 22)
				if err != nil {
					return false, err
				}
				logNS := binary.LittleEndian.Uint64(body[6:14])
				if err := addBounds(logNS, logNS); err != nil {
					return false, err
				}
			case 6: // Chunk
				if recLen < 40 {
					return false, fmt.Errorf("MCAP Chunk 记录损坏")
				}
				body, err := readAt(payloadOff, 16)
				if err != nil {
					return false, err
				}
				if err := addBounds(binary.LittleEndian.Uint64(body[0:8]), binary.LittleEndian.Uint64(body[8:16])); err != nil {
					return false, err
				}
			}
			return true, nil
		})
		if err != nil {
			return RecordingTiming{}, err
		}
		if !hasTiming && hasBounds {
			t, err := makeRecordingTiming(earliest, latest, "data-records")
			if err != nil {
				return RecordingTiming{}, err
			}
			timing = t
			hasTiming = true
		}
	}

	if !hasTiming {
		return RecordingTiming{}, fmt.Errorf("MCAP 没有消息时间，无法填写真实采集起止时间")
	}
	return timing, nil
}
