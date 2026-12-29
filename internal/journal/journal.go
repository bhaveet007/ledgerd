// Package journal is an append-only, checksummed write-ahead log.
//
// Record layout: length (uint32 LE) | CRC-32C of payload (uint32 LE) | payload.
package journal

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sync"
)

const (
	headerSize = 8
	// MaxRecord bounds a single payload so a damaged length cannot trigger a huge allocation.
	MaxRecord = 1 << 20
)

var (
	// ErrCorrupt means a damaged record is followed by more data, so it is not a torn write.
	ErrCorrupt = errors.New("journal: corrupt record before end of log")
	// ErrFailed is returned once a write or sync has failed. The on-disk state is then unknown.
	ErrFailed = errors.New("journal: closed after a failed write")

	castagnoli = crc32.MakeTable(crc32.Castagnoli)
)

// Journal is safe for concurrent use.
type Journal struct {
	mu     sync.Mutex
	f      *os.File
	failed bool
}

// Open replays every intact record through apply, drops a torn tail, and returns a journal ready for appends.
func Open(path string, apply func(payload []byte) error) (*Journal, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, fmt.Errorf("journal: open: %w", err)
	}
	end, err := replay(f, apply)
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	if err := errors.Join(f.Truncate(end), f.Sync()); err != nil {
		return nil, errors.Join(fmt.Errorf("journal: drop torn tail: %w", err), f.Close())
	}
	if _, err := f.Seek(end, io.SeekStart); err != nil {
		return nil, errors.Join(err, f.Close())
	}
	return &Journal{f: f}, nil
}

func replay(f *os.File, apply func([]byte) error) (int64, error) {
	info, err := f.Stat()
	if err != nil {
		return 0, err
	}
	size, r := info.Size(), bufio.NewReader(f)
	var off int64
	var header [headerSize]byte
	for {
		if size-off < headerSize {
			return off, nil // clean end, or a torn header
		}
		if _, err := io.ReadFull(r, header[:]); err != nil {
			return 0, err
		}
		n := int64(binary.LittleEndian.Uint32(header[:4]))
		next := off + headerSize + n
		if next > size {
			return off, nil // torn payload
		}
		if n > MaxRecord {
			return 0, fmt.Errorf("%w at offset %d", ErrCorrupt, off)
		}
		payload := make([]byte, n)
		if _, err := io.ReadFull(r, payload); err != nil {
			return 0, err
		}
		if crc32.Checksum(payload, castagnoli) != binary.LittleEndian.Uint32(header[4:]) {
			if next == size {
				return off, nil // the last record was only partly written
			}
			return 0, fmt.Errorf("%w at offset %d", ErrCorrupt, off)
		}
		if err := apply(payload); err != nil {
			return 0, fmt.Errorf("journal: apply record at offset %d: %w", off, err)
		}
		off = next
	}
}

// Append writes all payloads and makes them durable with one fsync.
// After any failure the journal refuses further writes, because a retried fsync can report false success.
func (j *Journal) Append(payloads ...[]byte) error {
	var buf []byte
	for _, p := range payloads {
		if len(p) > MaxRecord {
			return fmt.Errorf("journal: record of %d bytes exceeds the limit", len(p))
		}
		buf = binary.LittleEndian.AppendUint32(buf, uint32(len(p)))
		buf = binary.LittleEndian.AppendUint32(buf, crc32.Checksum(p, castagnoli))
		buf = append(buf, p...)
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.failed {
		return ErrFailed
	}
	if _, err := j.f.Write(buf); err != nil {
		j.failed = true
		return fmt.Errorf("journal: write: %w", err)
	}
	if err := j.f.Sync(); err != nil {
		j.failed = true
		return fmt.Errorf("journal: sync: %w", err)
	}
	return nil
}

// Close releases the file. Later appends fail.
func (j *Journal) Close() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.failed = true
	return j.f.Close()
}
