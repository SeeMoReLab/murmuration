#!/usr/bin/env python3
"""Summarize every finished run of scripts/solo_run.sh under OUT: writes OUT/summary.md, OUT/summary.csv and
OUT/experiments.md from OUT/runs/<name>.jsonl (+ .meta, .summary.txt, .epochs.jsonl, .cpu.tsv).

Only runs with a .done marker count. Latency is over every request, failed and failed-over ones included; "correct"
is over committed verification requests with gold.

  python3 -I scripts/llm_run_summary.py <OUT>              # rebuild the files, print the table
  python3 -I scripts/llm_run_summary.py <OUT> --run NAME   # rebuild, print (and write runs/NAME.experiment.md) one run

OUT defaults to experiments/LLM_run; solo_run.sh passes its SOLO_OUT (default experiments/LLM_solo).
"""
import csv
import glob
import json
import os
import re
import sys

args = [a for a in sys.argv[1:] if a != '--run']
run = None  # --run NAME: print that run's summary block instead of the table (the files are rebuilt either way)
if '--run' in sys.argv:
    run = sys.argv[sys.argv.index('--run') + 1]
    args.remove(run)
out = args[0] if args else 'experiments/LLM_run'
TYPES = ('verification', 'selection', 'ranking')


def pct(vals, p):
    if not vals:
        return 0
    s = sorted(vals)
    return s[min(len(s) - 1, max(0, int(round(p * len(s) + 0.5)) - 1))]


def mean(vals):
    return sum(vals) / len(vals) if vals else 0


def tm(r, key):
    """r's <key> time in ms, to the µs from <key>_us when the record has the µs split (else its whole <key>_ms)."""
    if 'total_us' in r:
        return r.get(key + '_us', 0) / 1000
    return r.get(key + '_ms', 0)


def attempt_kind(a):
    """Why a failed attempt (one of attempt_log's, not the answered one) failed, from its error."""
    e = a.get('error', '')
    if a.get('success'):
        return 'refused'  # reached its quorum, its reply or COMMIT refused (a ranking aggregation lie)
    if 'rejected by' in e:
        return 'rejected'
    if 'timeout' in e or 'deadline' in e:
        return 'timeout'
    if 'below floor' in e:
        return 'below floor'
    return 'other'


def attempt_stats(recs):
    """The failed attempts of recs' attempt logs: None without logs, else counts, kinds and walls."""
    logged = [r for r in recs if r.get('attempt_log')]
    if not logged:
        return None
    failed = [a for r in logged for a in r['attempt_log'] if not a.get('answered')]
    hit = [r for r in logged if any(not a.get('answered') for a in r['attempt_log'])]
    kinds = {}
    for a in failed:
        k = attempt_kind(a)
        kinds[k] = kinds.get(k, 0) + 1
    return {
        'failed_attempts': len(failed), 'requests_with_failed': len(hit),
        'failed_kinds': ', '.join(f'{k} {v}' for k, v in sorted(kinds.items(), key=lambda kv: -kv[1])),
        'failed_wall_mean_ms': mean([a.get('wall_us', a.get('wall_ms', 0) * 1000) / 1000 for a in failed]) if failed else None,
        # what failures cost a request that had one: failed attempts + waits between attempts
        'failure_cost_mean_ms': mean([tm(r, 'failed_attempts') + tm(r, 'between_attempts') for r in hit]) if hit else None,
    }


def meta(path):
    m = {}
    if os.path.exists(path):
        for line in open(path):
            k, _, v = line.partition(':')
            m[k.strip()] = v.strip()
    return m


rows = []
for path in glob.glob(os.path.join(out, 'runs', '*.jsonl')):
    if path.endswith('.epochs.jsonl'):
        continue
    base = path[:-len('.jsonl')]
    if not os.path.exists(base + '.done'):
        continue  # in progress, or cut off: its JSONL is incomplete
    recs = []
    for l in open(path):  # a truncated line (a run cut off mid-write) is skipped, not fatal
        if l.strip():
            try:
                recs.append(json.loads(l))
            except json.JSONDecodeError:
                pass
    if not recs:
        continue
    info = meta(base + '.meta')
    ok = [r for r in recs if r.get('success')]
    lat = [r.get('total_ms', 0) for r in recs]
    # Only verification has gold in these test sets: the code suites count as gold-known but carry no tests here.
    gold = [r for r in ok if r.get('gold_known') and r.get('mode') == 'verification']
    wall, agent = None, ''  # agent: a solo run's (scripts/solo_run.sh) node and model, from its summary header
    if os.path.exists(base + '.summary.txt'):
        txt = open(base + '.summary.txt').read()
        w = re.search(r'wall_time\s*:\s*([\d.]+)s', txt)
        wall = float(w.group(1)) if w else None
        a = re.search(r'^  agent\s*=\s*(.*)$', txt, re.M)
        agent = a.group(1) if a else ''
    # Byzantine draws (-byzantine-config): a request is eligible when some rate-driven node drew for it, attacked
    # when one drew an attack; correct split by that, over the committed verification requests with gold.
    elig = [r for r in recs if r.get('byz_decisions')]
    attacked = [r for r in elig if any(v != 'honest' for v in r['byz_decisions'].values())]
    att_ids = {id(r) for r in attacked}
    gold_att = [r for r in gold if id(r) in att_ids]
    gold_clean = [r for r in gold if id(r) not in att_ids]
    if wall is None:
        wall = max(r.get('sent_at_ms', 0) + r.get('total_ms', 0) for r in recs) / 1000
    by_type = {}
    for t in TYPES:
        tr = [r for r in recs if r.get('mode') == t]
        tl = [r.get('total_ms', 0) for r in tr]
        by_type[t] = {'n': len(tr), 'committed': sum(1 for r in tr if r.get('success')),
                      'p50': pct(tl, 0.5) if tl else None, 'p95': pct(tl, 0.95) if tl else None}
    eps = []  # the run's checkpoint epochs (<name>.epochs.jsonl)
    if os.path.exists(base + '.epochs.jsonl'):
        eps = [json.loads(l) for l in open(base + '.epochs.jsonl') if l.strip()]
    ep_total = [e.get('total_ms', 0) for e in eps]
    interval = eps[0].get('interval', 0) if eps else 0
    name = os.path.basename(base)
    cpu = []  # (proc cores, rss MB, machine %) per second, from scripts/cpu_monitor.py
    if os.path.exists(base + '.cpu.tsv'):
        for l in list(open(base + '.cpu.tsv'))[1:]:
            v = l.split('\t')
            if len(v) >= 5:
                cpu.append((float(v[2]), float(v[3]), float(v[4])))
    rows.append({
        'name': name, 'n': recs[0].get('n', info.get('n')), 'config': info.get('config', ''), 'agent': agent,
        'test_set': os.path.basename(info.get('test_set', '')),
        'tasks': len(recs),
        'committed_pct': 100 * len(ok) / len(recs),
        'failed_over_pct': 100 * sum(1 for r in recs if r.get('failed_over')) / len(recs),
        'retried': sum(1 for r in recs if r.get('attempts')),  # rounds at other proposers before the answering one
        'client_refused': sum(1 for r in recs if r.get('client_refused')),
        'retried_same': sum(1 for r in recs if r.get('prev_attempts')),  # earlier failed attempts at the answering proposer
        'rejects_mean': mean([r.get('rejects', 0) + r.get('prev_rejects', 0) for r in recs]),  # every attempt's at the answering proposer
        'gold_tasks': len(gold),
        'byz_eligible': len(elig), 'byz_attacked': len(attacked),
        'correct_attacked_pct': 100 * mean([1 if r.get('gold_correct') else 0 for r in gold_att]) if gold_att else None,
        'correct_clean_pct': 100 * mean([1 if r.get('gold_correct') else 0 for r in gold_clean]) if gold_att else None,
        'gold_attacked': len(gold_att), 'gold_clean': len(gold_clean),
        'correct_pct': 100 * mean([1 if r.get('gold_correct') else 0 for r in gold]) if gold else None,
        'lat_mean_ms': mean(lat), 'lat_p50_ms': pct(lat, 0.5), 'lat_p95_ms': pct(lat, 0.95), 'lat_max_ms': max(lat),
        **{f'{t[:3]}_{k}': by_type[t][k] for t in TYPES for k in ('n', 'committed', 'p50', 'p95')},
        'wall_s': wall, 'throughput_rps': len(recs) / wall if wall else 0,
        'llm_gen_ms': mean([tm(r, 'llm_gen') for r in recs]),
        'llm_judge_ms': mean([tm(r, 'llm_judge') for r in recs]),
        'protocol_ms': mean([tm(r, 'protocol_part') for r in recs]),  # total − LLM
        'wait_ms': mean([tm(r, 'wait') for r in recs]),
        'compute_ms': mean([tm(r, 'compute') for r in recs]),
        'other_ms': mean([tm(r, 'other') for r in recs]),
        # outside phases split by the attempt log: failed attempts, waits between attempts, the rest (transport)
        'outside_failed_ms': mean([tm(r, 'failed_attempts') for r in recs]),
        'outside_between_ms': mean([tm(r, 'between_attempts') for r in recs]),
        'outside_rest_ms': mean([tm(r, 'outside_rest') for r in recs]),
        'has_attempt_log': any(r.get('attempt_log') for r in recs),
        **(attempt_stats(recs) or {'failed_attempts': None, 'requests_with_failed': None, 'failed_kinds': '',
                                    'failed_wall_mean_ms': None, 'failure_cost_mean_ms': None}),
        'proto_kb_per_req': mean([r.get('proto_bytes', 0) for r in recs]) / 1e3,
        'proto_msgs_per_req': mean([r.get('proto_msgs', 0) for r in recs]),
        'relay_mb': sum(r.get('relay_bytes', 0) for r in recs) / 1e6,
        'fetch_mb': sum(r.get('fetch_bytes', 0) for r in recs) / 1e6,
        'client_mb': sum(r.get('client_bytes', 0) for r in recs) / 1e6,
        'epochs': len(eps),
        'ckpt_ms_mean': mean(ep_total), 'ckpt_ms_p95': pct(ep_total, 0.95),
        'ckpt_ms_per_seq': mean(ep_total) / interval if interval else 0,  # an epoch's time spread over the I sequences it certifies
        'ckpt_mb': sum(e.get('bytes', 0) for e in eps) / 1e6,
        'cpu_cores_mean': mean([c[0] for c in cpu]) if cpu else None,
        'cpu_cores_peak': max(c[0] for c in cpu) if cpu else None,
        'machine_cpu_pct_mean': mean([c[2] for c in cpu]) if cpu else None,
        'machine_cpu_pct_peak': max(c[2] for c in cpu) if cpu else None,
        'rss_mb_peak': max(c[1] for c in cpu) if cpu else None,
        'started': info.get('started', ''), 'ended': info.get('ended', ''), 'commit': info.get('commit', ''),
        '_order': (int(recs[0].get('n', 0)), name),
    })
rows.sort(key=lambda r: r['_order'])
for r in rows:
    del r['_order']

if not rows:
    sys.exit(f'no finished runs under {out}/runs')


def replace(name, write):
    """Write OUT/name through a temporary file renamed over it (atomic)."""
    tmp = os.path.join(out, f'.{name}.{os.getpid()}.tmp')
    with open(tmp, 'w', newline='') as f:
        write(f)
    os.replace(tmp, os.path.join(out, name))


def write_csv(f):
    w = csv.DictWriter(f, fieldnames=list(rows[0]))
    w.writeheader()
    w.writerows(rows)


replace('summary.csv', write_csv)


def s(v):
    return '—' if v is None else f'{v / 1000:.1f}s'


def ms(v):
    """v ms to the µs."""
    return '—' if v is None else f'{v:.3f}ms'


def p(v):
    return '—' if v is None else f'{v:.1f}%'


lines = [
    '# LLM runs', '',
    f'{len(rows)} finished run(s). Every node on its real model (cluster_config/config.llm.n<n>.yaml).',
    'Latency is over every request (failed and failed-over included). correct = committed gold-known requests '
    '(verification) whose answer matches the gold. Time split per request: total = LLM gen + LLM judge + protocol '
    '(waits, compute, outside phases); compute to the µs. ckpt = per stable epoch; /seq = that spread over the I sequences it certifies.', '',
    '| run | n | tasks | committed | failed over | retried | refused | correct | mean | p50 | p95 | max | p50 verif | '
    'p50 sel | p50 rank | LLM gen | LLM judge | protocol | wait | compute | other | wall | req/s | KB/req | msgs/req | epochs | '
    'ckpt mean | ckpt /seq |',
    '|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|',
]
for r in rows:
    lines.append('| ' + ' | '.join([
        r['name'], str(r['n']), str(r['tasks']), p(r['committed_pct']), p(r['failed_over_pct']), str(r['retried']),
        str(r['client_refused']), p(r['correct_pct']),
        s(r['lat_mean_ms']), s(r['lat_p50_ms']), s(r['lat_p95_ms']), s(r['lat_max_ms']),
        s(r['ver_p50']), s(r['sel_p50']), s(r['ran_p50']),
        s(r['llm_gen_ms']), s(r['llm_judge_ms']), s(r['protocol_ms']), s(r['wait_ms']), ms(r['compute_ms']), s(r['other_ms']),
        f"{r['wall_s']:.0f}s", f"{r['throughput_rps']:.2f}", f"{r['proto_kb_per_req']:.1f}",
        f"{r['proto_msgs_per_req']:.1f}", str(r['epochs']), s(r['ckpt_ms_mean']), f"{r['ckpt_ms_per_seq']:.0f}ms",
    ]) + ' |')
replace('summary.md', lambda f: f.write('\n'.join(lines) + '\n'))


def block(r):
    """One run's summary, as markdown lines."""
    types = ', '.join(f"{t} {r[t[:3] + '_committed']}/{r[t[:3] + '_n']} (p50 {s(r[t[:3] + '_p50'])}, p95 "
                      f"{s(r[t[:3] + '_p95'])})" for t in TYPES if r[t[:3] + '_n'])
    head = [f"## {r['name']}: n={r['n']}, {r['test_set']}, {r['config']}", '']
    if r.get('agent'):
        head.append(f"- **solo agent** {r['agent']} — no consensus, every request answered by this node alone")
    if r.get('byz_eligible'):
        head.append(f"- **byzantine** attacked {r['byz_attacked']} of {r['byz_eligible']} eligible requests "
                    f"({100 * r['byz_attacked'] / r['byz_eligible']:.1f}%); correct {p(r['correct_attacked_pct'])} of "
                    f"{r['gold_attacked']} attacked vs {p(r['correct_clean_pct'])} of {r['gold_clean']} clean "
                    "(committed, with gold)")
    return head + [
        f"- **requests** {r['tasks']}: committed {p(r['committed_pct'])}, failed over {p(r['failed_over_pct'])}, "
        f"retried at another proposer {r['retried']}, retried at the same proposer {r.get('retried_same', 0)}, "
        f"refused by the client {r['client_refused']}, "
        f"{r['rejects_mean']:.2f} REJECTs per request",
        f"- **by type** {types}",
        f"- **correct** {p(r['correct_pct'])} of {r['gold_tasks']} committed requests with gold",
        f"- **latency** mean {s(r['lat_mean_ms'])}, p50 {s(r['lat_p50_ms'])}, p95 {s(r['lat_p95_ms'])}, max {s(r['lat_max_ms'])}",
        f"- **time split** per request: LLM gen {s(r['llm_gen_ms'])} + LLM judge {s(r['llm_judge_ms'])} + protocol "
        f"{s(r['protocol_ms'])} (waits {s(r['wait_ms'])}, compute {s(r['compute_ms'])}, outside phases {s(r['other_ms'])}); "
        "per phase and per node: runs/" + r['name'] + ".analyze.txt",
        f"- **protocol time, exact** (mean per request): protocol {ms(r['protocol_ms'])} = waits {ms(r['wait_ms'])} + "
        f"compute {ms(r['compute_ms'])} + outside phases {ms(r['other_ms'])}; LLM gen {ms(r['llm_gen_ms'])}, "
        f"LLM judge {ms(r['llm_judge_ms'])}",
        (f"- **outside phases, per attempt** (mean per request): {s(r['other_ms'])} = failed attempts "
         f"{s(r['outside_failed_ms'])} + between attempts {s(r['outside_between_ms'])} (client timer, relays' t_retry "
         f"waits) + rest {s(r['outside_rest_ms'])} (transport, reply checks); {r['failed_attempts']} failed attempts in "
         f"{r['requests_with_failed']} requests ({r['failed_kinds'] or 'none'}), "
         f"mean {s(r['failed_wall_mean_ms'])} each; a request with one lost {s(r['failure_cost_mean_ms'])} to them "
         "(failed attempts + between)"
         if r['has_attempt_log'] else "- **outside phases, per attempt** not recorded (JSONL before the attempt log)"),
        f"- **messages** {r['proto_kb_per_req']:.1f} KB and {r['proto_msgs_per_req']:.1f} messages per request; "
        f"relay {r['relay_mb']:.1f} MB, fetch {r['fetch_mb']:.1f} MB, client {r['client_mb']:.1f} MB",
        f"- **checkpoints** {r['epochs']} epochs: mean {s(r['ckpt_ms_mean'])}, p95 {s(r['ckpt_ms_p95'])} "
        f"({r['ckpt_ms_per_seq']:.0f} ms per sequence), {r['ckpt_mb']:.1f} MB of checkpoint messages",
        (f"- **cpu** bench process mean {r['cpu_cores_mean']:.2f} cores, peak {r['cpu_cores_peak']:.2f}; whole machine mean "
         f"{r['machine_cpu_pct_mean']:.0f}%, peak {r['machine_cpu_pct_peak']:.0f}%; peak RSS {r['rss_mb_peak']:.0f} MB "
         "(per second: runs/" + r['name'] + ".cpu.tsv)" if r['cpu_cores_mean'] is not None else "- **cpu** not monitored"),
        f"- **run** wall {r['wall_s']:.0f}s, {r['throughput_rps']:.2f} requests/s; {r['started']} → {r['ended']}; "
        f"commit {r['commit']}",
        '',
    ]


exp = ['# LLM run summaries', '', f'{len(rows)} finished run(s). The table of all of them is summary.md.', '']
for r in rows:
    exp += block(r)
replace('experiments.md', lambda f: f.write('\n'.join(exp) + '\n'))

if run is None:
    print('\n'.join(lines))
else:  # one run's summary: printed, and written to runs/<name>.experiment.md, right after it finishes
    r = next((x for x in rows if x['name'] == run), None)
    if r is None:
        sys.exit(f'{run}: not a finished run')
    b = block(r)
    with open(os.path.join(out, 'runs', run + '.experiment.md'), 'w') as f:
        f.write('\n'.join(b) + '\n')
    print(f"{len(rows)} run(s) finished so far")
    print('\n'.join(b))
