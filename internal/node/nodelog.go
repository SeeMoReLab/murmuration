package node

import (
	"io"
	"log"
	"sync"
)

// nodeLog is every node's operational log (the "[node i] …" lines). It
// writes through an asyncWriter, so a caller — often one holding a lock, such
// as setStatusLocked under hist.mu — only formats the line and queues it,
// never waits on stderr or a pipe. Off (SetLogOutput(io.Discard)), the log
// package skips formatting too.
var nodeLog = log.New(newAsyncWriter(log.Writer), "", log.LstdFlags)

// SetLogOutput sends the node log to w: io.Discard turns it off, anything
// else is written asynchronously. Default: the standard logger's output.
func SetLogOutput(w io.Writer) {
	FlushLog()
	if w == io.Discard {
		nodeLog.SetOutput(io.Discard)
		return
	}
	nodeLog.SetOutput(newAsyncWriter(func() io.Writer { return w }))
}

// SetLogFlags sets the node log's flags (log.Ldate, log.Lmicroseconds, …).
func SetLogFlags(flags int) { nodeLog.SetFlags(flags) }

// FlushLog waits until every queued node-log line is written. Call it before
// the process exits, after the servers drain.
func FlushLog() {
	if w, ok := nodeLog.Writer().(*asyncWriter); ok {
		w.pending.Wait()
	}
}

// asyncWriter queues each write and writes it from one goroutine, in order.
// A full queue blocks the writer; nothing is dropped.
type asyncWriter struct {
	lines   chan []byte      // queued lines, oldest first
	pending sync.WaitGroup   // lines queued but not yet written
	target  func() io.Writer // where a line goes, read at write time
}

// newAsyncWriter starts the goroutine writing to target().
func newAsyncWriter(target func() io.Writer) *asyncWriter {
	w := &asyncWriter{lines: make(chan []byte, 65536), target: target}
	go func() {
		for b := range w.lines {
			w.target().Write(b)
			w.pending.Done()
		}
	}()
	return w
}

// Write queues a copy of p (the log package reuses its buffer).
func (w *asyncWriter) Write(p []byte) (int, error) {
	w.pending.Add(1)
	w.lines <- append([]byte(nil), p...)
	return len(p), nil
}
