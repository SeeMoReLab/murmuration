package main

import (
	"runtime"
	"runtime/debug"
	"strings"
	"testing"
)

// readGCStat reads this process's GC cost and settings, as -role node dumps them.
func TestReadGCStat(t *testing.T) {
	old := debug.SetGCPercent(400)
	defer debug.SetGCPercent(old)
	runtime.GC()
	g := readGCStat()
	if g.Cycles == 0 || g.UserCPUSec <= 0 || g.GCCPUSec < 0 {
		t.Fatalf("gcStat %+v: want cycles > 0 and CPU seconds read", g)
	}
	if s := g.share(); s < 0 || s > 1 {
		t.Errorf("share %v not in [0, 1]", s)
	}
	if s := g.settings(); !strings.HasPrefix(s, "GOGC 400") {
		t.Errorf("settings %q, want GOGC 400", s)
	}
}
