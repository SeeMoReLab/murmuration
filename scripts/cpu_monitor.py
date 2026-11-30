#!/usr/bin/env python3
"""Sample one process's CPU and memory, and the whole machine's CPU, every INTERVAL seconds until it exits.

Writes OUT as TSV (t_s, proc_cpu_pct, proc_cores, rss_mb, sys_cpu_pct) and, at the end, prints a summary:
mean and peak of the process's CPU (in cores, 100% = one core), the machine's CPU, and the process's peak RSS.
Linux reads /proc (per-interval deltas of utime + stime and of /proc/stat); macOS falls back to ps.
No GPU: the LLM calls run at the API providers.

  python3 -I scripts/cpu_monitor.py --pid PID --out run.cpu.tsv [--interval 1]
"""
import argparse
import os
import subprocess
import sys
import time

LINUX = os.path.exists("/proc/self/stat")


def proc_linux(pid):
    """(utime + stime in seconds, rss MB) of pid, or None once it is gone."""
    try:
        with open(f"/proc/{pid}/stat") as f:
            fields = f.read().rsplit(")", 1)[1].split()  # after "(comm)": fields 3.. of proc(5)
        with open(f"/proc/{pid}/status") as f:
            rss = next((int(l.split()[1]) for l in f if l.startswith("VmRSS:")), 0)
    except (FileNotFoundError, ProcessLookupError, StopIteration):
        return None
    ticks = os.sysconf("SC_CLK_TCK")
    return (int(fields[11]) + int(fields[12])) / ticks, rss / 1024  # utime, stime are fields 14, 15


def sys_linux():
    """(busy, total) jiffies of the whole machine from /proc/stat."""
    with open("/proc/stat") as f:
        v = [int(x) for x in f.readline().split()[1:]]
    idle = v[3] + (v[4] if len(v) > 4 else 0)  # idle + iowait
    return sum(v) - idle, sum(v)


def sample_mac(pid, ncpu):
    """(proc cpu %, rss MB, machine cpu %) from ps, or None once pid is gone."""
    out = subprocess.run(["ps", "-o", "%cpu=,rss=", "-p", str(pid)], capture_output=True, text=True).stdout.split()
    if len(out) < 2:
        return None
    total = subprocess.run(["ps", "-A", "-o", "%cpu="], capture_output=True, text=True).stdout.split()
    return float(out[0]), int(out[1]) / 1024, sum(float(x) for x in total) / ncpu


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pid", type=int, required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--interval", type=float, default=1.0)
    a = ap.parse_args()
    ncpu = os.cpu_count() or 1
    rows = []
    start = time.time()
    prev = proc_linux(a.pid) if LINUX else None
    prev_sys = sys_linux() if LINUX else None
    prev_t = time.time()
    with open(a.out, "w") as f:
        f.write("t_s\tproc_cpu_pct\tproc_cores\trss_mb\tsys_cpu_pct\n")
        while True:
            time.sleep(a.interval)
            now = time.time()
            if LINUX:
                cur = proc_linux(a.pid)
                if cur is None:
                    break
                busy, total = sys_linux()
                pct = 100 * (cur[0] - prev[0]) / (now - prev_t)
                sys_pct = 100 * (busy - prev_sys[0]) / max(1, total - prev_sys[1])
                rss = cur[1]
                prev, prev_sys, prev_t = cur, (busy, total), now
            else:
                s = sample_mac(a.pid, ncpu)
                if s is None:
                    break
                pct, rss, sys_pct = s
            row = (now - start, pct, pct / 100, rss, sys_pct)
            rows.append(row)
            f.write("%.1f\t%.1f\t%.2f\t%.0f\t%.1f\n" % row)
            f.flush()
    if not rows:
        print("cpu monitor: no samples (the process ended within one interval)")
        return
    peak = max(rows, key=lambda r: r[1])
    mean = sum(r[1] for r in rows) / len(rows)
    print(f"cpu monitor: {len(rows)} samples every {a.interval:g}s, machine has {ncpu} cores")
    print(f"  bench process : mean {mean:.0f}% ({mean / 100:.2f} cores), peak {peak[1]:.0f}% "
          f"({peak[2]:.2f} cores) at {peak[0]:.0f}s")
    print(f"  whole machine : mean {sum(r[4] for r in rows) / len(rows):.0f}%, peak {max(r[4] for r in rows):.0f}%")
    print(f"  memory        : peak RSS {max(r[3] for r in rows):.0f} MB")


if __name__ == "__main__":
    sys.exit(main())
