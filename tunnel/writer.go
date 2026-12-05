package tunnel

import (
	"encoding/binary"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"
)

// The writer turns what yamux writes into chunks. Frames of different yamux
// streams may be reordered — yamux only needs each stream's own frames in
// order — so rather than cutting chunks off the front of one FIFO, the writer
// keeps frames in per-stream queues and composes a chunk only when a PUT slot
// is free, taking frames from the streams in turn. A reply on an interactive
// stream then rides the next PUT instead of waiting behind megabytes of a
// download that were queued before it.

const yamuxTypeData = 0

// maxParsedFrame is the largest data frame frameSplitter accepts as yamux;
// our own frames are at most maxFrameSize.
const maxParsedFrame = 1 << 20

// frameSplitter cuts the bytes written to a pipe into yamux frames,
// whatever the write boundaries.
type frameSplitter struct {
	pending []byte
	// raw is set once the bytes don't parse as yamux (only tests write
	// anything else); they are then passed through in order, unsplit.
	raw bool
}

// split adds data and calls emit for each frame it completes, with the
// frame's stream ID (0 for session frames such as pings).
func (s *frameSplitter) split(data []byte, emit func(stream uint32, frame []byte)) {
	if s.raw {
		emit(0, data)
		return
	}
	s.pending = append(s.pending, data...)
	for len(s.pending) >= yamuxHeaderSize {
		h := s.pending[:yamuxHeaderSize]
		n := yamuxHeaderSize
		if h[1] == yamuxTypeData {
			n += int(binary.BigEndian.Uint32(h[8:12]))
		}
		if h[0] != 0 || h[1] > 3 || n > maxParsedFrame {
			s.raw = true
			rest := s.pending
			s.pending = nil
			emit(0, rest)
			return
		}
		if len(s.pending) < n {
			return
		}
		frame := s.pending[:n:n]
		s.pending = s.pending[n:]
		emit(binary.BigEndian.Uint32(h[4:8]), frame)
	}
}

// frameScheduler holds frames waiting for a chunk, one queue per stream.
type frameScheduler struct {
	queues map[uint32][][]byte
	order  []uint32 // streams other than 0 with queued frames, round-robin
	next   int      // index in order of the stream to serve next
	// carry is the rest of a frame split at the end of the last chunk; it
	// must open the next one.
	carry []byte
	bytes int // queued bytes, carry included
}

func newFrameScheduler() *frameScheduler {
	return &frameScheduler{queues: make(map[uint32][][]byte)}
}

func (s *frameScheduler) push(stream uint32, frame []byte) {
	q := s.queues[stream]
	if len(q) == 0 && stream != 0 {
		s.order = append(s.order, stream)
	}
	s.queues[stream] = append(q, frame)
	s.bytes += len(frame)
}

// compose takes up to max bytes for the next chunk: the carry first, then
// session frames (pings must not wait), then one frame per stream in turn.
// A frame that doesn't fit is split, and its rest becomes the carry.
func (s *frameScheduler) compose(max int) []byte {
	out := make([]byte, 0, min(max, s.bytes))
	// add appends f, splitting it if the chunk fills up; false means full.
	add := func(f []byte) bool {
		s.bytes -= len(f)
		room := max - len(out)
		if len(f) <= room {
			out = append(out, f...)
			return len(out) < max
		}
		out = append(out, f[:room]...)
		s.carry = f[room:]
		s.bytes += len(s.carry)
		return false
	}
	if c := s.carry; len(c) > 0 {
		s.carry = nil
		if !add(c) {
			return out
		}
	}
	for q := s.queues[0]; len(q) > 0; {
		f := q[0]
		q[0] = nil
		q = q[1:]
		s.queues[0] = q
		if !add(f) {
			return out
		}
	}
	for len(s.order) > 0 {
		if s.next >= len(s.order) {
			s.next = 0
		}
		id := s.order[s.next]
		q := s.queues[id]
		f := q[0]
		q[0] = nil
		q = q[1:]
		if len(q) == 0 {
			delete(s.queues, id)
			s.order = append(s.order[:s.next], s.order[s.next+1:]...)
		} else {
			s.queues[id] = q
			s.next++
		}
		if !add(f) {
			break
		}
	}
	return out
}

func (p *Pipe) startWriter() {
	defer close(p.writerDone)
	var (
		split   frameSplitter
		sched   = newFrameScheduler()
		free    = MaxConcurrentPuts // PUT slots not in use
		since   time.Time           // when the queue last went from empty to not
		writeCh = p.writeCh         // nil once closed
	)
	timer := time.NewTimer(time.Hour)
	timer.Stop()

	for {
		closing := writeCh == nil
		// Dispatch while there are slots. A partial chunk waits up to
		// CoalesceDelay for more data — but only while a slot is free:
		// under load the queue fills up while all slots are busy, and the
		// next free slot gets a full chunk.
		for free > 0 && sched.bytes > 0 {
			if sched.bytes < ChunkDataSize && !closing && time.Since(since) < CoalesceDelay {
				break
			}
			p.dispatch(sched.compose(ChunkDataSize), false)
			free--
		}
		if closing && sched.bytes == 0 && free > 0 {
			p.dispatch(nil, true) // EOF sentinel
			return
		}
		if free > 0 && sched.bytes > 0 && !closing {
			timer.Reset(CoalesceDelay - time.Since(since))
		} else {
			timer.Stop()
		}

		select {
		case data, ok := <-writeCh:
			if !ok {
				writeCh = nil
				continue
			}
			wasEmpty := sched.bytes == 0
			split.split(data, sched.push)
			if wasEmpty && sched.bytes > 0 {
				since = time.Now()
			}
		case <-p.slotFree:
			free++
		case <-timer.C:
		case <-p.ctx.Done():
			// The remote side is done, or Close gave up waiting.
			return
		}
	}
}

// dispatch uploads data as the next chunk on a PUT slot, which it hands
// back through slotFree when the upload is over. eof sends the EOF sentinel.
func (p *Pipe) dispatch(data []byte, eof bool) {
	seq := p.writeSeq.Add(1)
	payload := make([]byte, 1+8+len(data))
	payload[0] = headerData
	if eof {
		payload[0] = headerEOF
	}
	binary.BigEndian.PutUint64(payload[1:9], uint64(time.Now().UnixNano()))
	copy(payload[9:], data)

	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		defer func() { p.slotFree <- struct{}{} }()
		p.putChunk(seq, payload)
	}()
}

// putChunk uploads one chunk, retrying until it lands, the pipe closes, or
// it fails too often — which aborts the pipe, since the stream can't skip a
// chunk.
func (p *Pipe) putChunk(seq int64, b []byte) {
	if len(p.encKey) > 0 {
		var err error
		if b, err = encryptChunk(p.encKey, b); err != nil {
			log.Printf("[%s] encrypt seq=%d: %v", p.sessionID, seq, err)
			p.doneOnce.Do(func() { close(p.doneCh) })
			return
		}
	}
	path := p.chunkPath(p.writeDir, seq)
	writeDir := fmt.Sprintf("tunnel/%s/%s", p.sessionID, p.writeDir)
	attempts := 0
	backoff := 500 * time.Millisecond
	for {
		err := p.dav.Put(p.ctx, path, b)
		if err == nil {
			return
		}
		if p.ctx.Err() != nil {
			return
		}
		var rlErr *rateLimitError
		if errors.As(err, &rlErr) {
			log.Printf("[%s] PUT seq=%d rate limited, waiting %v", p.sessionID, seq, rlErr.wait)
			select {
			case <-time.After(rlErr.wait):
			case <-p.ctx.Done():
				return
			}
			continue
		}
		attempts++
		log.Printf("[%s] PUT seq=%d attempt=%d: %v", p.sessionID, seq, attempts, err)
		if attempts >= 15 {
			log.Printf("[%s] too many PUT failures, aborting pipe", p.sessionID)
			p.doneOnce.Do(func() { close(p.doneCh) })
			return
		}
		if strings.Contains(err.Error(), "409") {
			p.dav.Mkcol(p.ctx, fmt.Sprintf("tunnel/%s", p.sessionID))
			p.dav.Mkcol(p.ctx, writeDir)
			time.Sleep(500 * time.Millisecond)
		} else {
			select {
			case <-time.After(backoff):
			case <-p.ctx.Done():
				return
			}
			backoff = min(time.Duration(float64(backoff)*1.5), 10*time.Second)
		}
	}
}
