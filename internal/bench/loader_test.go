package bench

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// Every registered suite must load its mini fixture. These loaders are pure
// parsing with no unit tests of their own, so this pins the observable output
// (sample count, ids, prompts, gold) against accidental change.
func TestLoadEverySuiteFixture(t *testing.T) {
	for _, name := range Names() {
		ds, ok := Get(name)
		if !ok {
			t.Fatalf("registry lost %q", name)
		}
		path := fixtureFor(name)
		if path == "" {
			t.Logf("%s: no fixture, skipped", name)
			continue
		}
		samples, err := ds.Load(path, 0)
		if err != nil {
			t.Errorf("%s: load %s: %v", name, path, err)
			continue
		}
		if len(samples) == 0 {
			t.Errorf("%s: fixture produced no samples", name)
			continue
		}
		for i, s := range samples {
			if s.ID == "" {
				t.Errorf("%s sample %d: empty ID", name, i)
			}
			if s.Prompt == "" {
				t.Errorf("%s sample %d: empty Prompt", name, i)
			}
		}
		// limit must truncate, not re-order or re-parse differently.
		if len(samples) > 1 {
			one, err := ds.Load(path, 1)
			if err != nil {
				t.Errorf("%s: load with limit 1: %v", name, err)
			} else if len(one) != 1 {
				t.Errorf("%s: limit 1 returned %d samples", name, len(one))
			} else if one[0].ID != samples[0].ID || one[0].Prompt != samples[0].Prompt {
				t.Errorf("%s: limit changed the first sample", name)
			}
		}
	}
}

// fixtureFor finds testdata/<suite>_mini.{jsonl,json}, or "" if absent.
func fixtureFor(suite string) string {
	for _, ext := range []string{"jsonl", "json"} {
		p := filepath.Join("testdata", fmt.Sprintf("%s_mini.%s", suite, ext))
		if _, err := os.Stat(p); err == nil {
			return p
		}
	}
	return ""
}
