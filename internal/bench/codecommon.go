package bench

import (
	"context"
	"strings"
	"time"

	"murmuration/internal/sandbox"
	"murmuration/internal/validator"
)

// buildCodePrompt assembles a Regime-B prompt: instruction + visible spec +
// hidden test block delimited by validator.CodeTestMarkers. Datasets share
// this so the Code validator's regex-based test extraction is always valid.
func buildCodePrompt(instruction, visibleSpec, tests string) string {
	begin, end := validator.CodeTestMarkers()
	var b strings.Builder
	b.WriteString(strings.TrimSpace(instruction))
	b.WriteString("\n\n")
	b.WriteString(visibleSpec)
	if !strings.HasSuffix(visibleSpec, "\n") {
		b.WriteString("\n")
	}
	b.WriteString(begin)
	b.WriteString("\n")
	b.WriteString(strings.TrimSpace(tests))
	b.WriteString("\n")
	b.WriteString(end)
	b.WriteString("\n")
	return b.String()
}

// codePassScore re-runs the hidden tests offline against pred under the given
// budget. Returns {"pass": 1} or {"pass": 0}; runtime is reported for the
// efficiency suites that care about it (callers can merge into their map).
func codePassScore(pred, tests string, budget time.Duration) (map[string]float64, time.Duration) {
	if tests == "" {
		return map[string]float64{"pass": 0}, 0
	}
	if budget <= 0 {
		budget = 3 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), budget+2*time.Second)
	defer cancel()
	res := sandbox.RunPython(ctx, sandbox.Config{
		Code:       pred + "\n\n" + tests + "\n",
		Timeout:    budget,
		CPUSeconds: int(budget.Seconds()) + 1,
		MemoryMB:   256,
	})
	pass := 0.0
	if res.Passed {
		pass = 1.0
	}
	return map[string]float64{"pass": pass}, res.Duration
}
