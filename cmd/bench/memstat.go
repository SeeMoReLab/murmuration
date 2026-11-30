package main

import (
	"bufio"
	"flag"
	"fmt"
	"log"
	"math"
	"os"
	"runtime"
	"runtime/metrics"
	"sort"
	"strings"
	"syscall"
	"time"
)

// Memory measurement (measurement only): peak RSS of the process, and an
// optional periodic heap sampler next to the -memprofile file.

var memEveryF = flag.Duration("memprofile-every", 0, "with -memprofile: sample the heap every this often into <memprofile>.tsv (0: off)")

// maxRSSBytes is the process's peak resident set size so far (getrusage
// ru_maxrss: bytes on darwin, KB on linux); 0 if unknown.
func maxRSSBytes() int64 {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return 0
	}
	if runtime.GOOS == "darwin" {
		return int64(ru.Maxrss)
	}
	return int64(ru.Maxrss) * 1024
}

// mb is bytes in MB, for printing.
func mb(b int64) float64 { return float64(b) / (1 << 20) }

// printMaxRSS prints the process's peak RSS and its live heap now.
func printMaxRSS(label string) {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	fmt.Printf("  memory            : %s peak RSS %.0f MB, heap in use now %.0f MB\n", label, mb(maxRSSBytes()), mb(int64(ms.HeapInuse)))
}

// printNodeRSS prints each node's peak RSS from a distributed run's dumps.
func printNodeRSS(c *cluster) {
	ft, ok := c.tel.(fileTel)
	if !ok {
		return
	}
	ids := ft.ids()
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	line := ""
	for _, id := range ids {
		if d := ft.dumps[id]; d != nil && d.MaxRSSBytes > 0 {
			line += fmt.Sprintf("  n%d %.0f", id, mb(d.MaxRSSBytes))
		}
	}
	if line != "" {
		fmt.Printf("  node peak RSS (MB):%s\n", line)
	}
}

// gcStat is a process's garbage-collection cost so far (runtime/metrics;
// measurement only): the runtime's estimate of the CPU spent collecting and
// of the CPU spent in the program's own code, the cycles run, and the
// settings in effect (GOGC, GOMEMLIMIT).
type gcStat struct {
	GCCPUSec   float64 `json:"gc_cpu_sec"`       // /cpu/classes/gc/total
	UserCPUSec float64 `json:"user_cpu_sec"`     // /cpu/classes/user
	Cycles     uint64  `json:"cycles"`           // /gc/cycles/total
	GOGC       int64   `json:"gogc"`             // percent; −1: off
	MemLimit   int64   `json:"gomemlimit_bytes"` // math.MaxInt64: none
}

// readGCStat reads this process's gcStat.
func readGCStat() *gcStat {
	s := []metrics.Sample{
		{Name: "/cpu/classes/gc/total:cpu-seconds"},
		{Name: "/cpu/classes/user:cpu-seconds"},
		{Name: "/gc/cycles/total:gc-cycles"},
		{Name: "/gc/gogc:percent"},
		{Name: "/gc/gomemlimit:bytes"},
	}
	metrics.Read(s)
	f := func(i int) float64 {
		if s[i].Value.Kind() == metrics.KindFloat64 {
			return s[i].Value.Float64()
		}
		return 0
	}
	u := func(i int) uint64 {
		if s[i].Value.Kind() == metrics.KindUint64 {
			return s[i].Value.Uint64()
		}
		return 0
	}
	return &gcStat{GCCPUSec: f(0), UserCPUSec: f(1), Cycles: u(2), GOGC: int64(u(3)), MemLimit: int64(u(4))}
}

// share is GC's share of the CPU the process used (GC + its own code).
func (g *gcStat) share() float64 {
	if g.GCCPUSec+g.UserCPUSec == 0 {
		return 0
	}
	return g.GCCPUSec / (g.GCCPUSec + g.UserCPUSec)
}

// settings is GOGC and GOMEMLIMIT as Go reports them.
func (g *gcStat) settings() string {
	s := fmt.Sprintf("GOGC %d", g.GOGC)
	if g.GOGC < 0 {
		s = "GOGC off"
	}
	if g.MemLimit <= 0 || g.MemLimit == math.MaxInt64 {
		return s + ", no GOMEMLIMIT"
	}
	return s + fmt.Sprintf(", GOMEMLIMIT %.0f MB", mb(g.MemLimit))
}

// printNodeGC prints each node's GC share of its CPU and its GC cycles from a
// distributed run's dumps, and the GC settings the nodes ran with.
func printNodeGC(c *cluster) {
	ft, ok := c.tel.(fileTel)
	if !ok {
		return
	}
	ids := ft.ids()
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	line, settings := "", map[string]bool{}
	var order []string
	for _, id := range ids {
		if d := ft.dumps[id]; d != nil && d.GC != nil {
			line += fmt.Sprintf("  n%d %.1f%%/%d", id, 100*d.GC.share(), d.GC.Cycles)
			if s := d.GC.settings(); !settings[s] {
				settings[s] = true
				order = append(order, s)
			}
		}
	}
	if line != "" {
		fmt.Printf("  node GC (%%CPU/cycles):%s  [%s]\n", line, strings.Join(order, "; "))
	}
}

// startMemSampler, with -memprofile and -memprofile-every set, writes one
// line every interval to path: elapsed ms, heap in use / allocated / from the
// OS (MB), peak RSS so far (MB), and status() (e.g. the stable epochs). It
// returns its stop.
func startMemSampler(path string, status func() string) func() {
	if path == "" || *memEveryF <= 0 {
		return func() {}
	}
	f, err := os.Create(path)
	if err != nil {
		log.Printf("bench: -memprofile-every: %v", err)
		return func() {}
	}
	w := bufio.NewWriter(f)
	fmt.Fprintln(w, "elapsed_ms\theap_inuse_mb\theap_alloc_mb\tsys_mb\tmax_rss_mb\tstatus")
	start := time.Now()
	sample := func() {
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		fmt.Fprintf(w, "%d\t%.1f\t%.1f\t%.1f\t%.1f\t%s\n", time.Since(start).Milliseconds(),
			mb(int64(ms.HeapInuse)), mb(int64(ms.HeapAlloc)), mb(int64(ms.Sys)), mb(maxRSSBytes()), status())
	}
	done, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		t := time.NewTicker(*memEveryF)
		defer t.Stop()
		for {
			sample()
			select {
			case <-done:
				return
			case <-t.C:
			}
		}
	}()
	return func() {
		close(done)
		<-stopped
		sample()
		w.Flush()
		f.Close()
	}
}

// memSamplePath is where -memprofile-every samples go for a -memprofile path.
func memSamplePath(profile string) string {
	if profile == "" {
		return ""
	}
	return profile + ".tsv"
}

// stableEpochs is every in-process node's stable epoch, e.g. "e3 e3 e2 e3".
func stableEpochs(c *cluster) string {
	s := ""
	for i, nd := range c.nodes {
		if nd == nil {
			continue
		}
		if i > 0 {
			s += " "
		}
		s += fmt.Sprintf("e%d", nd.StableEpochForTest())
	}
	return s
}
