package qcmedia

import (
	"errors"
	"io"
)

const defaultReadBufSize = 256 << 10 // 256 KiB 顺序预读缓冲，显著减少 MCAP 解析期的系统调用次数

// BufferedReadSeeker 为 *os.File 等 io.ReadSeeker 提供带窗口命中的预读缓冲。
// 在 SSD 上可把 MCAP 索引与数据块读取产生的大量小尺寸 Read/Seek 合并为少量顺序读。
type BufferedReadSeeker struct {
	src        io.ReadSeeker
	buf        []byte
	bufStart   int64 // 缓冲区 buf[0] 对应的文件绝对偏移
	bufLen     int   // 缓冲区当前有效字节数
	pos        int64 // 对外暴露的逻辑文件偏移
	srcPos     int64 // 底层 src 当前实际偏移
	srcPosInit bool
}

// NewBufferedReadSeeker 创建带预读缓冲的 ReadSeeker（bufSize <= 0 时默认 256 KiB）
func NewBufferedReadSeeker(src io.ReadSeeker, bufSize int) *BufferedReadSeeker {
	if bufSize <= 0 {
		bufSize = defaultReadBufSize
	}
	return &BufferedReadSeeker{
		src: src,
		buf: make([]byte, bufSize),
	}
}

// Read 优先从内存窗口返回数据，未命中时按缓冲块批量顺序预读
func (b *BufferedReadSeeker) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	// 1. 命中当前预读窗口
	if b.bufLen > 0 && b.pos >= b.bufStart && b.pos < b.bufStart+int64(b.bufLen) {
		off := int(b.pos - b.bufStart)
		n := copy(p, b.buf[off:b.bufLen])
		b.pos += int64(n)
		return n, nil
	}
	// 2. 请求长度不小于缓冲区时直接透传，避免多余拷贝
	if len(p) >= len(b.buf) {
		if err := b.syncSrcPos(b.pos); err != nil {
			return 0, err
		}
		n, err := b.src.Read(p)
		b.pos += int64(n)
		b.srcPos += int64(n)
		return n, err
	}
	// 3. 填充新的预读窗口
	if err := b.syncSrcPos(b.pos); err != nil {
		return 0, err
	}
	n, err := b.src.Read(b.buf)
	b.bufStart = b.pos
	b.bufLen = n
	b.srcPos += int64(n)
	if n == 0 {
		return 0, err
	}
	copied := copy(p, b.buf[:n])
	b.pos += int64(copied)
	// 若已成功向调用方返回字节，延迟到下次读取再暴露 EOF
	if errors.Is(err, io.EOF) {
		return copied, nil
	}
	return copied, err
}

// Seek 更新逻辑文件偏移；若目标落回当前预读窗口内则直接复用缓存，无需重新读盘
func (b *BufferedReadSeeker) Seek(offset int64, whence int) (int64, error) {
	var target int64
	switch whence {
	case io.SeekStart:
		target = offset
	case io.SeekCurrent:
		target = b.pos + offset
	case io.SeekEnd:
		endPos, err := b.src.Seek(offset, io.SeekEnd)
		if err != nil {
			return 0, err
		}
		b.srcPos = endPos
		b.srcPosInit = true
		b.pos = endPos
		return endPos, nil
	default:
		return 0, errors.New("invalid whence")
	}
	if target < 0 {
		return 0, errors.New("negative position")
	}
	b.pos = target
	return target, nil
}

func (b *BufferedReadSeeker) syncSrcPos(target int64) error {
	if b.srcPosInit && b.srcPos == target {
		return nil
	}
	actual, err := b.src.Seek(target, io.SeekStart)
	if err != nil {
		return err
	}
	b.srcPos = actual
	b.srcPosInit = true
	return nil
}
