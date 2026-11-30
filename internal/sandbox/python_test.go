package sandbox

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestRunPython_Pass(t *testing.T) {
	res := RunPython(context.Background(), Config{
		Code:    "print('hello'); assert 2 + 2 == 4",
		Timeout: 5 * time.Second,
	})
	if !res.Passed {
		t.Fatalf("expected pass; got exit=%d stderr=%q", res.ExitCode, res.Stderr)
	}
	if !strings.Contains(res.Stdout, "hello") {
		t.Errorf("stdout missing 'hello': %q", res.Stdout)
	}
}

func TestRunPython_AssertFail(t *testing.T) {
	res := RunPython(context.Background(), Config{
		Code:    "assert 1 == 2",
		Timeout: 5 * time.Second,
	})
	if res.Passed {
		t.Fatalf("expected fail; got passed")
	}
	if res.TimedOut {
		t.Errorf("did not expect timeout")
	}
}

func TestRunPython_Timeout(t *testing.T) {
	res := RunPython(context.Background(), Config{
		Code:    "while True:\n    pass\n",
		Timeout: 500 * time.Millisecond,
	})
	if !res.TimedOut {
		t.Fatalf("expected timeout; got passed=%v exit=%d", res.Passed, res.ExitCode)
	}
	if res.Passed {
		t.Errorf("timed-out run should not be marked passed")
	}
}
