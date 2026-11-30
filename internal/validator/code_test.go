package validator

import (
	"strings"
	"testing"
)

func TestCode_RanksPassersAhead(t *testing.T) {
	prompt := "Write a function add(a, b) that returns a+b.\n\n" +
		codeTestsBegin + "\n" +
		"assert add(1, 2) == 3\n" +
		"assert add(-1, 1) == 0\n" +
		codeTestsEnd + "\n"

	candidates := []string{
		"def add(a, b):\n    return a - b\n",    // wrong
		"def add(a, b):\n    return a + b\n",    // correct
		"def add(a, b):\n    raise Exception\n", // crashes
	}

	order := Code{}.Rank(prompt, candidates)
	if order[0] != 1 {
		t.Fatalf("expected correct candidate (idx 1) to rank first, got order=%v", order)
	}
}

func TestCode_NoTestsFallsBack(t *testing.T) {
	order := Code{}.Rank("hello", []string{"bbb", "a"})
	if order[0] != 1 {
		t.Fatalf("expected shorter candidate first, got order=%v", order)
	}
}

func TestCode_MarkersExported(t *testing.T) {
	begin, end := CodeTestMarkers()
	if !strings.Contains(begin, "CODE_TESTS") || !strings.Contains(end, "CODE_TESTS") {
		t.Errorf("markers look wrong: %q %q", begin, end)
	}
}

// A non-terminating candidate must lose to a passing one, and must not be
// ranked ahead of it by accident.
func TestCodeRankerHandlesNonTermination(t *testing.T) {
	prompt := "solve it\n" + codeTestsBegin + "\nassert f(1) == 1\n" + codeTestsEnd + "\n"
	cands := []string{
		"def f(x):\n    while True: pass\n", // hangs → timeout
		"def f(x):\n    return x\n",         // passes
		"def f(x):\n    return x + 1\n",     // fails assertion
	}
	c := Code{Timeout: 1500000000} // 1.5s
	order := c.Rank(prompt, cands)
	if order[0] != 1 {
		t.Fatalf("expected the passing candidate (1) first, got order %v", order)
	}
	// Repeat: the same inputs must give the same permutation.
	for i := 0; i < 2; i++ {
		if got := c.Rank(prompt, cands); got[0] != order[0] {
			t.Fatalf("Rank not reproducible: %v then %v", order, got)
		}
	}
}
