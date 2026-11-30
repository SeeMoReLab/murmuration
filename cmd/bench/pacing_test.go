package main

import (
	"testing"
	"time"
)

// isReleased reports whether burst b of g may go now.
func isReleased(g *burstGate, b int) bool {
	select {
	case <-g.released[b]:
		return true
	default:
		return false
	}
}

// A windowed burst: the first window bursts go by the clock, each later one
// only once burst more requests have finished.
func TestBurstGateReleasesOnReplies(t *testing.T) {
	p := pacing{burst: 3, burstGap: time.Millisecond, window: 2}
	g := newBurstGate(p, seq(15), time.Now())
	for b := 0; b < 2; b++ {
		select {
		case <-g.released[b]:
		case <-time.After(time.Second):
			t.Fatalf("burst %d was not released by the clock", b)
		}
	}
	for i := 0; i < 6; i++ {
		g.sent()
	}
	g.replied()
	g.replied()
	if isReleased(g, 2) {
		t.Fatal("burst 2 released after 2 replies, want 3")
	}
	g.replied()
	if !isReleased(g, 2) || isReleased(g, 3) {
		t.Fatal("after 3 replies: want burst 2 released, burst 3 not")
	}
	g.replied()
	g.replied()
	g.replied()
	if !isReleased(g, 3) || isReleased(g, 4) {
		t.Fatal("after 6 replies: want burst 3 released, burst 4 not")
	}
	if g.peakInFlight() != 6 {
		t.Errorf("peak in flight = %d, want 6", g.peakInFlight())
	}
}

// seq is 0 … n−1: every job of a run, held by one driver.
func seq(n int) []int {
	out := make([]int, n)
	for i := range out {
		out[i] = i
	}
	return out
}

// A driver holding only some jobs (here the even ones of bursts of 4, window
// 2) waits for its own replies only: burst b ≥ 2 goes once its jobs of
// bursts 0 … b−2 have finished — 2 per burst here, not 4.
func TestBurstGateCountsOwnJobs(t *testing.T) {
	p := pacing{burst: 4, burstGap: time.Millisecond, window: 2}
	var own []int
	for i := 0; i < 20; i += 2 {
		own = append(own, i)
	}
	g := newBurstGate(p, own, time.Now())
	for b := 0; b < 2; b++ {
		select {
		case <-g.released[b]:
		case <-time.After(time.Second):
			t.Fatalf("burst %d was not released by the clock", b)
		}
	}
	for range 4 {
		g.sent()
	}
	g.replied()
	if isReleased(g, 2) {
		t.Fatal("burst 2 released after 1 reply, want 2")
	}
	g.replied()
	if !isReleased(g, 2) || isReleased(g, 3) {
		t.Fatal("after 2 replies: want burst 2 released, burst 3 not")
	}
	g.replied()
	g.replied()
	if !isReleased(g, 3) || isReleased(g, 4) {
		t.Fatal("after 4 replies: want burst 3 released, burst 4 not")
	}
}

// A burst whose earlier bursts hold none of the driver's jobs needs no reply:
// with nothing in flight, waiting for one would never end.
func TestBurstGateNoEarlierJobs(t *testing.T) {
	p := pacing{burst: 4, burstGap: time.Hour, window: 1}
	g := newBurstGate(p, []int{9, 10}, time.Now()) // bursts 2 only; 0 and 1 hold none of them
	if !isReleased(g, 1) || !isReleased(g, 2) {
		t.Fatal("bursts 1 and 2 not released at once, with no earlier jobs to wait for")
	}
}

// The window is burst pacing only, and never negative.
func TestNewPacingWindow(t *testing.T) {
	if _, err := newPacing(pacingBurst, 0, 0, 10, time.Second, -1); err == nil {
		t.Error("a negative window was accepted")
	}
	if _, err := newPacing(pacingClient, 2, 0, 0, 0, 5); err == nil {
		t.Error("a window with client pacing was accepted")
	}
	p, err := newPacing(pacingBurst, 0, 0, 10, time.Second, 5)
	if err != nil || p.window != 5 {
		t.Fatalf("burst pacing with window 5: %+v, %v", p, err)
	}
	if p, _ := newPacing(pacingBurst, 0, 0, 10, time.Second, 0); p.window != 0 {
		t.Errorf("window 0 gave %d", p.window)
	}
}
