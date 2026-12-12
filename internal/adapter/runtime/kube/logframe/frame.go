// Package logframe implements a compact, line-oriented, binary-safe wire
// framing protocol for multiplexing stdout and stderr over Kubernetes' single
// combined container log stream.
//
// Every emitted frame is strictly smaller than PIPE_BUF (4096 bytes) so each
// Write to container stdout is atomic and never split by CRI/kubelet:
//
//   - "\x1eK1 <line>\n"   -> stdout complete line (decodes to "<line>\n")
//   - "\x1eK2 <line>\n"   -> stderr complete line (decodes to "<line>\n")
//   - "\x1eK1+<chunk>\n"  -> stdout partial chunk without trailing "\n"
//   - "\x1eK2+<chunk>\n"  -> stderr partial chunk without trailing "\n"
//   - "\x1eK1b<base64>\n" -> stdout binary-safe chunk (used when bytes contain
//     NUL, CR, LF, or invalid UTF-8)
//   - "\x1eK2b<base64>\n" -> stderr binary-safe chunk
//
// Any input line that does not begin with a valid frame header is decoded
// verbatim as stdout, preserving 100% backward compatibility with pre-upgrade
// pods and non-toolbox workloads.
package logframe

import (
	"bufio"
	"bytes"
	"encoding/base64"
	"errors"
	"io"
	"sync"
	"unicode/utf8"
)

// Stream identifies one standard output stream in the wire protocol.
type Stream byte

const (
	// StreamStdout identifies standard output (fd 1).
	StreamStdout Stream = '1'
	// StreamStderr identifies standard error (fd 2).
	StreamStderr Stream = '2'
)

const (
	// PrefixByte is ASCII Record Separator (0x1e), chosen so ordinary log
	// output stays readable while frame headers remain unambiguous.
	PrefixByte byte = 0x1e
	// HeaderLen is the fixed four-byte frame prefix: "\x1eK<stream><kind>".
	HeaderLen = 4
	// MaxFrameBytes bounds every encoded frame below Linux PIPE_BUF (4096) so
	// each Write syscall is atomic and CRI never splits a frame across lines.
	MaxFrameBytes = 4094
	// MaxRawPayload is the maximum raw UTF-8 payload in one frame (excluding
	// the 4-byte header and trailing '\n').
	MaxRawPayload = MaxFrameBytes - HeaderLen - 1
	// MaxBinaryPayload is the maximum raw byte count whose standard base64
	// encoding fits within MaxRawPayload.
	MaxBinaryPayload = (MaxRawPayload / 4) * 3

	// demuxBufferSize exceeds MaxFrameBytes so any valid frame always completes
	// in a single bufio.Reader.ReadSlice('\n') call; any line returning
	// bufio.ErrBufferFull is guaranteed to be an unframed line.
	demuxBufferSize = 8192
)

var (
	// ErrInvalidStream reports an unknown stream identifier.
	ErrInvalidStream = errors.New("logframe: invalid stream")
	// ErrInvalidArguments reports negative offsets or a non-positive limit.
	ErrInvalidArguments = errors.New("logframe: invalid demux arguments")
)

// Writer serializes framed stdout and stderr records onto one underlying writer
// (typically container stdout). Each frame is emitted in a single Write call
// under a mutex so concurrent stream writers never interleave bytes and live
// output has zero buffering latency.
type Writer struct {
	mu  sync.Mutex
	w   io.Writer
	buf []byte
}

// NewWriter constructs a frame Writer targeting w.
func NewWriter(w io.Writer) *Writer {
	return &Writer{
		w:   w,
		buf: make([]byte, 0, MaxFrameBytes),
	}
}

// StreamWriter returns an io.Writer that writes all bytes to stream.
func (w *Writer) StreamWriter(stream Stream) io.Writer {
	return streamWriter{w: w, stream: stream}
}

type streamWriter struct {
	w      *Writer
	stream Stream
}

func (s streamWriter) Write(p []byte) (int, error) {
	return s.w.WriteStream(s.stream, p)
}

// WriteStream frames p for stream and writes every frame immediately to the
// underlying writer. It handles arbitrary chunk sizes, partial lines, NUL/CR
// bytes, and split multi-byte UTF-8 sequences losslessly.
func (w *Writer) WriteStream(stream Stream, p []byte) (int, error) {
	if stream != StreamStdout && stream != StreamStderr {
		return 0, ErrInvalidStream
	}
	if len(p) == 0 {
		return 0, nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()

	written := 0
	for line := range bytes.SplitAfterSeq(p, []byte{'\n'}) {
		binary := bytes.IndexByte(line, 0) >= 0 || bytes.IndexByte(line, '\r') >= 0 || !utf8.Valid(line)
		for len(line) > 0 {
			kind, size := byte('+'), len(line)
			switch {
			case binary:
				// Encode the newline too, so CRLF and arbitrary bytes round-trip.
				kind, size = 'b', min(size, MaxBinaryPayload)
			case size <= MaxRawPayload+1 && line[size-1] == '\n':
				kind = ' ' // The original newline also terminates the frame.
			case size > MaxRawPayload:
				size = utf8SplitPoint(line, MaxRawPayload)
			}

			w.buf = append(w.buf[:0], PrefixByte, 'K', byte(stream), kind)
			if binary {
				w.buf = base64.StdEncoding.AppendEncode(w.buf, line[:size])
			} else {
				w.buf = append(w.buf, line[:size]...)
			}
			if kind != ' ' {
				w.buf = append(w.buf, '\n')
			}

			n, err := w.w.Write(w.buf)
			if n == len(w.buf) {
				written += size
			} else if err == nil {
				err = io.ErrShortWrite
			}
			if err != nil {
				return written, err
			}
			line = line[size:]
		}
	}
	return written, nil
}

// utf8SplitPoint picks the largest cut <= maxBytes that does not split a
// multi-byte UTF-8 rune. Caller guarantees seg is valid UTF-8 and len(seg) > maxBytes.
func utf8SplitPoint(seg []byte, maxBytes int) int {
	cut := maxBytes
	for cut > 0 && (seg[cut]&0xc0) == 0x80 {
		cut--
	}
	if cut == 0 {
		return maxBytes
	}
	return cut
}

// DemuxResult holds one bounded, single-pass demultiplexed page for both
// stdout and stderr.
type DemuxResult struct {
	Stdout          []byte
	StdoutNext      int64
	StdoutTruncated bool
	Stderr          []byte
	StderrNext      int64
	StderrTruncated bool
}

type streamCollector struct {
	offset    int64
	seen      int64
	limit     int
	buf       []byte
	truncated bool
}

func (c *streamCollector) add(data []byte) {
	if len(data) == 0 || c.truncated {
		return
	}
	end := c.seen + int64(len(data))
	if end <= c.offset {
		c.seen = end
		return
	}
	if c.seen < c.offset {
		skip := c.offset - c.seen
		data = data[skip:]
		c.seen = c.offset
	}
	remaining := c.limit - len(c.buf)
	if remaining <= 0 {
		c.truncated = true
		return
	}
	if len(data) > remaining {
		c.buf = append(c.buf, data[:remaining]...)
		c.seen += int64(remaining)
		c.truncated = true
		return
	}
	c.buf = append(c.buf, data...)
	c.seen += int64(len(data))
}

func (c *streamCollector) nextOffset() int64 {
	return c.offset + int64(len(c.buf))
}

// Demux reads r in a single streaming pass with O(limit) memory, demultiplexing
// framed records into stdout and stderr starting at their respective byte
// offsets and collecting at most limit bytes per stream.
//
// Any line that does not begin with a valid frame header is attributed verbatim
// to stdout, preserving backward compatibility with unframed container logs.
// Once both streams have observed more than limit bytes past their offsets,
// Demux stops reading early.
func Demux(r io.Reader, stdoutOffset, stderrOffset int64, limit int) (DemuxResult, error) {
	if r == nil || stdoutOffset < 0 || stderrOffset < 0 || limit <= 0 {
		return DemuxResult{}, ErrInvalidArguments
	}
	br := bufio.NewReaderSize(r, demuxBufferSize)
	stdout := streamCollector{offset: stdoutOffset, limit: limit}
	stderr := streamCollector{offset: stderrOffset, limit: limit}
	var decodeBuf []byte

	for !(stdout.truncated && stderr.truncated) {
		fragment, err := br.ReadSlice('\n')
		switch {
		case err == nil:
			// Complete line ending with '\n' and fitting in demuxBufferSize.
			decodeLine(fragment, &stdout, &stderr, &decodeBuf)
		case errors.Is(err, io.EOF):
			if len(fragment) > 0 {
				// Trailing bytes without '\n' are never a complete frame;
				// emit verbatim as unframed stdout without inventing a newline.
				stdout.add(fragment)
			}
			return buildDemuxResult(&stdout, &stderr), nil
		case errors.Is(err, bufio.ErrBufferFull):
			// Every valid frame is <= MaxFrameBytes (< demuxBufferSize), so a
			// line overflowing the buffer cannot be framed. Stream it straight
			// to stdout in bounded chunks without unbounded buffering.
			stdout.add(fragment)
			for errors.Is(err, bufio.ErrBufferFull) {
				if stdout.truncated && stderr.truncated {
					return buildDemuxResult(&stdout, &stderr), nil
				}
				fragment, err = br.ReadSlice('\n')
				if len(fragment) > 0 {
					stdout.add(fragment)
				}
			}
			if err != nil {
				if errors.Is(err, io.EOF) {
					return buildDemuxResult(&stdout, &stderr), nil
				}
				return DemuxResult{}, err
			}
		default:
			return DemuxResult{}, err
		}
	}
	return buildDemuxResult(&stdout, &stderr), nil
}

func decodeLine(line []byte, stdout, stderr *streamCollector, decodeBuf *[]byte) {
	if len(line) >= HeaderLen+1 && line[0] == PrefixByte && line[1] == 'K' {
		var target *streamCollector
		switch Stream(line[2]) {
		case StreamStdout:
			target = stdout
		case StreamStderr:
			target = stderr
		}
		if target != nil {
			switch line[3] {
			case ' ':
				// Complete line: payload plus the existing trailing '\n'.
				target.add(line[HeaderLen:])
				return
			case '+':
				// Partial chunk: payload without the frame's trailing '\n'.
				target.add(line[HeaderLen : len(line)-1])
				return
			case 'b':
				payload := line[HeaderLen : len(line)-1]
				maxDec := base64.StdEncoding.DecodedLen(len(payload))
				if cap(*decodeBuf) < maxDec {
					*decodeBuf = make([]byte, maxDec)
				} else {
					*decodeBuf = (*decodeBuf)[:maxDec]
				}
				n, err := base64.StdEncoding.Decode(*decodeBuf, payload)
				if err == nil {
					target.add((*decodeBuf)[:n])
					return
				}
				// Malformed base64 falls through to unframed stdout verbatim.
			}
		}
	}
	stdout.add(line)
}

func buildDemuxResult(stdout, stderr *streamCollector) DemuxResult {
	return DemuxResult{
		Stdout:          stdout.buf,
		StdoutNext:      stdout.nextOffset(),
		StdoutTruncated: stdout.truncated,
		Stderr:          stderr.buf,
		StderrNext:      stderr.nextOffset(),
		StderrTruncated: stderr.truncated,
	}
}
