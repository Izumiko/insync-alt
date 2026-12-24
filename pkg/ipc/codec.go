package ipc

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"sync"
)

const readerBufSize = 64 * 1024

var (
	// ErrFrameTooLarge is returned when an NDJSON frame exceeds MaxFrameSize bytes.
	ErrFrameTooLarge = errors.New("ipc: frame exceeds maximum size")
	// ErrInvalidFrame is returned when an encoded JSON frame contains raw CR/LF bytes.
	ErrInvalidFrame = errors.New("ipc: frame contains raw newline")
)

// Codec frames compact UTF-8 JSON values over a stream using '\n' delimiters (NDJSON).
// Writes are mutex-serialized so concurrent RPC responses and event notifications never interleave mid-line.
type Codec struct {
	rwc     io.ReadWriteCloser
	readMu  sync.Mutex
	r       *bufio.Reader
	writeMu sync.Mutex
}

// NewCodec wraps rwc with a bounded NDJSON codec.
func NewCodec(rwc io.ReadWriteCloser) *Codec {
	return &Codec{
		rwc: rwc,
		r:   bufio.NewReaderSize(rwc, readerBufSize),
	}
}

// WriteJSON marshals v as compact single-line JSON, verifies it contains no raw newlines
// and does not exceed MaxFrameSize, appends '\n', and writes it atomically under a mutex.
func (c *Codec) WriteJSON(v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	if bytes.IndexAny(data, "\r\n") >= 0 {
		return ErrInvalidFrame
	}
	if len(data) > MaxFrameSize {
		return ErrFrameTooLarge
	}
	frame := append(data, '\n')

	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	_, err = c.rwc.Write(frame)
	return err
}

// ReadRawFrame reads the next non-empty NDJSON frame up to MaxFrameSize bytes.
// It uses bufio.Reader (not bufio.Scanner) so frames larger than 64 KiB round-trip cleanly,
// and returns a final frame lacking a trailing newline before returning io.EOF on the next call.
func (c *Codec) ReadRawFrame() ([]byte, error) {
	c.readMu.Lock()
	defer c.readMu.Unlock()

	for {
		var buf []byte
		for {
			frag, err := c.r.ReadSlice('\n')
			if errors.Is(err, bufio.ErrBufferFull) {
				// Allow one extra byte for a trailing '\r' before '\n'.
				if len(buf)+len(frag) > MaxFrameSize+1 {
					return nil, ErrFrameTooLarge
				}
				buf = append(buf, frag...)
				continue
			}

			if err != nil && !errors.Is(err, io.EOF) {
				return nil, err
			}

			trimmed := trimLineEnding(frag)
			if len(buf) == 0 {
				if len(trimmed) > MaxFrameSize {
					return nil, ErrFrameTooLarge
				}
				if errors.Is(err, io.EOF) && len(trimmed) == 0 {
					return nil, io.EOF
				}
				if len(trimmed) == 0 {
					break
				}
				out := make([]byte, len(trimmed))
				copy(out, trimmed)
				return out, nil
			}

			if len(buf)+len(trimmed) > MaxFrameSize+1 {
				return nil, ErrFrameTooLarge
			}
			buf = append(buf, trimmed...)
			if err == nil && len(buf) > 0 && buf[len(buf)-1] == '\r' {
				buf = buf[:len(buf)-1]
			}
			if len(buf) > MaxFrameSize {
				return nil, ErrFrameTooLarge
			}
			if errors.Is(err, io.EOF) && len(buf) == 0 {
				return nil, io.EOF
			}
			if len(buf) == 0 {
				break
			}
			return buf, nil
		}
	}
}

// Close closes the underlying ReadWriteCloser.
func (c *Codec) Close() error {
	return c.rwc.Close()
}

func trimLineEnding(b []byte) []byte {
	if len(b) > 0 && b[len(b)-1] == '\n' {
		b = b[:len(b)-1]
	}
	if len(b) > 0 && b[len(b)-1] == '\r' {
		b = b[:len(b)-1]
	}
	return b
}
