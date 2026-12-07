package wal

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

const (
	headerSize    = 20
	MaxRecordSize = 16 << 20

	segmentExt    = ".wal"
	segmentDigits = 20
)

var ErrCorrupt = errors.New("wal: corrupt record")

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

type segmentFile struct {
	path     string
	firstLSN uint64
}

type scanResult struct {
	validEnd int64
	lastLSN  uint64
	torn     bool
}

func appendFrame(dst []byte, lsn uint64, payload []byte) []byte {
	start := len(dst)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(payload)))
	dst = binary.LittleEndian.AppendUint64(dst, lsn)
	dst = binary.LittleEndian.AppendUint32(dst, crc32.Checksum(payload, castagnoli))
	dst = binary.LittleEndian.AppendUint32(dst, crc32.Checksum(dst[start:start+16], castagnoli))
	return append(dst, payload...)
}

func segmentName(firstLSN uint64) string {
	return fmt.Sprintf("%0*d%s", segmentDigits, firstLSN, segmentExt)
}

func listSegments(dir string) ([]segmentFile, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var segs []segmentFile
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || len(name) != segmentDigits+len(segmentExt) || !strings.HasSuffix(name, segmentExt) {
			continue
		}
		lsn, err := strconv.ParseUint(name[:segmentDigits], 10, 64)
		if err != nil || lsn == 0 {
			continue
		}
		segs = append(segs, segmentFile{path: filepath.Join(dir, name), firstLSN: lsn})
	}
	return segs, nil
}

func Replay(dir string, fromLSN uint64, fn func(lsn uint64, payload []byte) error) error {
	segs, err := listSegments(dir)
	if err != nil {
		return err
	}
	for i, seg := range segs {
		last := i == len(segs)-1
		if !last && segs[i+1].firstLSN <= fromLSN {
			continue
		}
		res, err := scanSegment(seg, last, fromLSN, fn)
		if err != nil {
			return err
		}
		if last {
			continue
		}
		next := seg.firstLSN
		if res.lastLSN != 0 {
			next = res.lastLSN + 1
		}
		if next != segs[i+1].firstLSN {
			return fmt.Errorf("%w: lsn gap between %s and %s", ErrCorrupt, filepath.Base(seg.path), filepath.Base(segs[i+1].path))
		}
	}
	return nil
}

func scanSegment(seg segmentFile, last bool, fromLSN uint64, fn func(uint64, []byte) error) (scanResult, error) {
	f, err := os.Open(seg.path)
	if err != nil {
		return scanResult{}, err
	}
	defer f.Close()

	st, err := f.Stat()
	if err != nil {
		return scanResult{}, err
	}
	size := st.Size()

	br := bufio.NewReaderSize(f, 64<<10)
	var hdr [headerSize]byte
	var payload []byte
	var res scanResult
	expected := seg.firstLSN

	for res.validEnd < size {
		off := res.validEnd
		if size-off < headerSize {
			return badFrame(f, seg, res, last, size, size, "truncated header")
		}
		if _, err := io.ReadFull(br, hdr[:]); err != nil {
			return res, err
		}
		if binary.LittleEndian.Uint32(hdr[16:20]) != crc32.Checksum(hdr[:16], castagnoli) {
			return badFrame(f, seg, res, last, off+headerSize, size, "header checksum mismatch")
		}

		n := binary.LittleEndian.Uint32(hdr[0:4])
		lsn := binary.LittleEndian.Uint64(hdr[4:12])
		if n > MaxRecordSize {
			return res, corruptErr(seg, off, fmt.Sprintf("record length %d exceeds limit", n))
		}
		if lsn != expected {
			return res, corruptErr(seg, off, fmt.Sprintf("lsn %d, want %d", lsn, expected))
		}

		frameEnd := off + headerSize + int64(n)
		if frameEnd > size {
			return badFrame(f, seg, res, last, size, size, "truncated payload")
		}
		if int(n) > cap(payload) {
			payload = make([]byte, n)
		}
		payload = payload[:n]
		if _, err := io.ReadFull(br, payload); err != nil {
			return res, err
		}
		if binary.LittleEndian.Uint32(hdr[12:16]) != crc32.Checksum(payload, castagnoli) {
			return badFrame(f, seg, res, last, frameEnd, size, "payload checksum mismatch")
		}

		if fn != nil && lsn >= fromLSN {
			if err := fn(lsn, payload); err != nil {
				return res, err
			}
		}
		res.validEnd = frameEnd
		res.lastLSN = lsn
		expected++
	}
	return res, nil
}

func badFrame(f *os.File, seg segmentFile, res scanResult, last bool, tailFrom, size int64, reason string) (scanResult, error) {
	if last {
		zero, err := zeroFrom(f, tailFrom, size)
		if err != nil {
			return res, err
		}
		if zero {
			res.torn = true
			return res, nil
		}
	}
	return res, corruptErr(seg, res.validEnd, reason)
}

func zeroFrom(f *os.File, off, size int64) (bool, error) {
	if off >= size {
		return true, nil
	}
	buf := make([]byte, 32<<10)
	for off < size {
		n := min(int64(len(buf)), size-off)
		if _, err := f.ReadAt(buf[:n], off); err != nil {
			return false, err
		}
		for _, b := range buf[:n] {
			if b != 0 {
				return false, nil
			}
		}
		off += n
	}
	return true, nil
}

func corruptErr(seg segmentFile, off int64, reason string) error {
	return fmt.Errorf("%w: %s at offset %d: %s", ErrCorrupt, filepath.Base(seg.path), off, reason)
}
