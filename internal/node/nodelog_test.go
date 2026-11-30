package node

import (
	"bytes"
	"fmt"
	"io"
	"log"
	"strings"
	"sync"
	"testing"
)

// lockedBuffer is a bytes.Buffer safe for the writer goroutine and the test.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// TestNodeLogFlushWritesEveryLineInOrder: concurrent writers lose nothing, and FlushLog waits for all.
func TestNodeLogFlushWritesEveryLineInOrder(t *testing.T) {
	defer SetLogOutput(log.Writer())
	var out lockedBuffer
	SetLogOutput(&out)
	SetLogFlags(0)
	defer SetLogFlags(log.LstdFlags)

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 1000; i++ {
				nodeLog.Printf("g%d line %d", g, i)
			}
		}(g)
	}
	wg.Wait()
	FlushLog()

	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 8000 {
		t.Fatalf("got %d lines, want 8000", len(lines))
	}
	next := map[string]int{} // per goroutine, the next line number expected
	for _, l := range lines {
		var g string
		var i int
		if _, err := fmt.Sscanf(strings.Replace(l, " line ", " ", 1), "%s %d", &g, &i); err != nil {
			t.Fatalf("bad line %q: %v", l, err)
		}
		if i != next[g] {
			t.Fatalf("%s: line %d out of order, want %d", g, i, next[g])
		}
		next[g]++
	}
}

// TestNodeLogOff: io.Discard writes nothing.
func TestNodeLogOff(t *testing.T) {
	defer SetLogOutput(log.Writer())
	SetLogOutput(io.Discard)
	nodeLog.Printf("dropped %d", 1)
	FlushLog()
	if nodeLog.Writer() != io.Discard {
		t.Fatalf("node log writer is %T, want io.Discard", nodeLog.Writer())
	}
}
