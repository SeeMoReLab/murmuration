#!/usr/bin/env python3
"""Rescore the committed verification answers of LLM runs offline (the protocol's matcher is not changed).

  python3 -I scripts/rescore/rescore.py [--misses]

Reads experiments/<folder>/runs/<run>/<run>.jsonl for each folder in FOLDERS, with the test sets under
datasets/final_LLM_run_datasets/<FOLDERS[folder]>/ (SET_OF maps a run's name prefix to its set), and scores each
answer through `go run ./scripts/rescore`. Per run:
  strict      the suite's own scorer (bench.IsCorrect)
  non-strict  strict, or validator.SameAnswer against any gold
  extended    non-strict, or: MATH/GSM8K — LaTeX wrappers and \\frac forms normalized, mixed numbers, units and
              thousands separators dropped, comma lists compared as sets, GOLD_EXTRA answers; squad — "if not X"
              read as X (the gold's words, in order, within the answer's)
  hand        extended, or a hand-reviewed acceptance (HAND)

--misses lists every answer still wrong after the extended rules, once per (task, answer).
"""
import json
import os
import re
import subprocess
import sys
from collections import defaultdict
from fractions import Fraction

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
EXP = os.path.join(ROOT, "experiments")
SETS = os.path.join(ROOT, "datasets", "final_LLM_run_datasets")
# run folder → the test-set folder its runs used
FOLDERS = {"LLM_run_mix_zone": "benchmark_mix_v1", "LLM_run_mix_zone_v2": "benchmark_mix_v1",
           "LLM_run_bal_zone": "benchmark_mix", "LLM_run_bal_faults": "benchmark_mix",
           "LLM_run_bal8_zone": "benchmark_mix", "LLM_run_bal8_faults": "benchmark_mix"}
SET_OF = {"exp1": "exp1_default", "exp2.1": "exp2.1_verification", "exp2.2": "exp2.2_selection",
          "exp2.3": "exp2.3_ranking", "exp3.1": "exp3.1_load_40-20-20-20", "exp3.2": "exp3.2_load_70-10-10-10",
          "exp3.3": "exp3.3_load_100-0-0-0", "exp5": "exp1_default", "exp6.1": "exp1_default",
          "exp6.2": "exp1_default", "exp6.3": "exp1_default"}
# sample_id → (answers the gold leaves out but the problem admits, why)
GOLD_EXTRA = {
    "math-003248": (["506₇"], "the gold 506_7 written with a Unicode subscript seven"),
    "math-002549": (["-3/2,-3/4"], "y = (x/(x+1))^2 gives y = 9, so x/(x+1) = ±3: x = -3/2 and x = -3/4 both solve it; "
                                   "the gold lists only -3/4"),
}
# sample_id → (text an accepted answer contains, compared on letters and digits only, why) — hand review
HAND = {
    "squad-003521": (["silica"], "the passage: 'oxides of silicon (silica SiO 2, as found in granite …)' — silica is the "
                                 "oxide"),
    "squad-006469": (["enhancedresponsetosubsequentencounters"],
                     "the passage: immunity 'creates immunological memory …, leading to an enhanced response to "
                     "subsequent encounters with that same pathogen' — the effect, where the gold gives the mechanism"),
    "squad-002346": (["reckless"], "ambiguous: 'seen as by others' — the wedding 'set the seal of approval on clerical "
                                   "marriage' (the gold), and Melanchthon 'called it reckless'; both are in the passage"),
    "squad-004427": (["livestockpasture"], "the passage: 'is used for livestock pasture' — its own words"),
    "squad-005461": (["muma"], "the passage: 'McInnes Usher McKnight Architects (MUMA) … designed the new Medieval …' — "
                               "its own acronym for the gold"),
    "squad-001480": (["wirelesstelecommunicationsfacility"],
                     "the facility the passage names Wardenclyffe, described without its name"),
    "squad-008697": (["phycoerytherin"], "the pigment the gold names (phycobilin phycoerytherin)"),
    "squad-008779": (["genesitdonatedtotheformerhostsnucleus"], "the passage: 'Endosymbiotic gene transfer is how we know …: the genes it donated to the former host's nucleus persist, providing evidence' — the evidence itself"),
    "math-001193": (["2632531951"], "26^3 - 25^3 = 1{,}951: the gold 1951 with a LaTeX thousands separator, after the expression it evaluates"),
    "squad-008540": (["sixgoldfoursilverandfourbronze", "wonseveralmedals"],
                     "how well Kenya did, as the passage gives it: its medal count, or its first clause 'Kenya won "
                     "several medals during the Beijing Olympics'"),
    "squad-003505": (["theoxidant"], "the gold 'the oxidant', with the rest of the passage's clause ('not the fuel')"),
    "squad-006863": (["toexplaintheiractions"], "the gold 'explaining their actions' as an infinitive"),
    "math-000373": (["656511"], "the value 11, after its working (6+5)(6-5) = 11 and an empty box"),
    "squad-008906": (["g3p", "glyceraldehyde3phosphate"],
                     "defensible: G3P is the Calvin cycle's sugar output; the gold is the fixation step's immediate "
                     "product ('The result is unstable six-carbon molecules')"),
}
# Reviewed and left wrong: math-001450 '2' (the minimum is f(2) = 1); squad-002553 'a new element' (echoes the
# question; the element is violence); squad-002065 'teaching and also to non-teaching posts' (posts, not who: new
# entrants); gsm8k_platinum-000536 '318' (Alex needs a seat too: 319); gsm8k_platinum-000929 '139' (compounds the 5%;
# the problem adds 5% of the original price each year: 138).


def strip_latex(s):
    s = s.strip()
    s = re.sub(r"\\[()\[\]]", "", s)
    s = s.replace("\\$", "").replace("$", "")  # \$2.50 → 2.50
    while True:  # \boxed{…} → …
        m = re.search(r"\\boxed\s*\{", s)
        if not m:
            break
        i, depth = m.end(), 1
        j = i
        while j < len(s) and depth:
            depth += {"{": 1, "}": -1}.get(s[j], 0)
            j += 1
        s = s[:m.start()] + s[i:j - 1] + s[j:]
    for t in (r"\displaystyle", r"\left", r"\right", r"\!", r"\,", r"\;", r"\ ", "~"):
        s = s.replace(t, "")
    s = re.sub(r"\^\s*\{?\\circ\}?", "", s)
    s = re.sub(r"\\(?:text|mathrm)\{[^}]*\}(\^\{?\d\}?)?", "", s)  # a unit, with its power: \text{ cm}^3
    s = s.replace("{,}", "").replace("\\$", "").replace("\\{", "").replace("\\}", "")
    s = re.sub(r"(^|,)\s*[a-z]\s*=\s*", r"\1", s)  # x = -7, 9 → -7, 9
    s = re.sub(r"(?<=[\d}])\s+[A-Za-z][A-Za-z ]*$", "", s)  # a trailing unit word: 5/2 dollars → 5/2
    s = re.sub(r"\s+(square\s+|cubic\s+)?(units?|cm|meters?|feet|foot|inches|degrees|dollars|cents|miles)\b.*$", "", s)  # 8-2\pi square units
    s = s.rstrip(".").strip()
    return s


def frac_value(s):
    """A number written in LaTeX or plain text, or None."""
    t = s.replace(" ", "").replace("\\tfrac", "\\frac").replace("\\dfrac", "\\frac")
    t = re.sub(r"(?<=\d),(?=\d{3}(\D|$))", "", t)  # thousands separators
    m = re.fullmatch(r"(-?)(\d+)?\\frac\{?(-?\d+)\}?\{?(\d+)\}?", t)
    if not m:  # \frac65 (one digit each, no braces)
        m2 = re.fullmatch(r"(-?)(\d+)?\\frac(\d)(\d)", t)
        m = m2
    if m:
        sign = -1 if m.group(1) else 1
        whole = int(m.group(2)) if m.group(2) else 0
        f = Fraction(int(m.group(3)), int(m.group(4)))
        return sign * (whole + f)
    m = re.fullmatch(r"(-?\d+)/(\d+)", t)
    if m:
        return Fraction(int(m.group(1)), int(m.group(2)))
    try:
        return Fraction(t)
    except (ValueError, ZeroDivisionError):
        return None


def items(s):
    """A comma list as its items (top level, outside braces)."""
    out, depth, cur = [], 0, ""
    for ch in s:
        if ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
        if ch == "," and depth == 0:
            out.append(cur)
            cur = ""
        else:
            cur += ch
    out.append(cur)
    return [x.strip() for x in out if x.strip()]


def item_key(x):
    v = frac_value(x)
    if v is None:  # a trailing unit word: "6 miles per hour" → 6
        m = re.match(r"\s*(-?[\d,]*\.?\d+)\s+[A-Za-z]", x)
        if m:
            v = frac_value(m.group(1))
    return ("v", v) if v is not None else ("s", re.sub(r"\s+", "", x).replace("\\tfrac", "\\frac").replace("\\dfrac", "\\frac"))


def math_equal(a, g):
    A, G = items(strip_latex(a)), items(strip_latex(g))
    return len(A) == len(G) and sorted(map(item_key, A), key=str) == sorted(map(item_key, G), key=str)


def norm(s):
    """letters and digits only, lower case"""
    return re.sub(r"[^a-z0-9]", "", s.lower())


def words(s):
    return re.findall(r"[a-z0-9]+", s.lower())


def squad_if_not(a, g):
    if "if not" not in a.lower():
        return False
    aw, gw = words(a), words(g)
    return bool(gw) and any(aw[i:i + len(gw)] == gw for i in range(len(aw) - len(gw) + 1))


def collect():
    out = []
    for folder, setdir in FOLDERS.items():
        runs = os.path.join(EXP, folder, "runs")
        if not os.path.isdir(runs):
            continue
        for run in sorted(os.listdir(runs)):
            f = os.path.join(runs, run, run + ".jsonl")
            if not os.path.exists(f):
                continue
            key = run.split("_")[0]
            if key not in SET_OF:
                continue
            tasks = {t["task_id"]: t for t in map(json.loads, open(os.path.join(SETS, setdir, SET_OF[key] + ".jsonl")))}
            for r in map(json.loads, open(f)):
                t = tasks[r["task_id"]]
                if t["type"] != "verification" or not r.get("success"):
                    continue
                out.append({"run": f"{folder}/{run}", "sid": t["sample_id"], "bench": t["source_benchmark"],
                            "dataset": t["dataset"], "a": r.get("answer") or "", "golds": t["gold"]})
    return out


def main():
    its = collect()
    p = subprocess.run(["go", "run", "./scripts/rescore"], cwd=ROOT, check=True, capture_output=True, text=True,
                       input="".join(json.dumps(i, ensure_ascii=False) + "\n" for i in its))
    flags = [l.split() for l in p.stdout.split("\n") if l.strip()]
    agg = defaultdict(lambda: defaultdict(lambda: [0, 0, 0, 0, 0]))  # run → bench → n, strict, non-strict, ext, hand
    misses = {}
    for it, (strict, same) in zip(its, flags):
        st = strict == "true"
        ns = st or same == "true"
        ext = ns
        if not ext and it["dataset"] in ("math", "gsm8k"):
            golds = it["golds"] + GOLD_EXTRA.get(it["sid"], ([], ""))[0]
            ext = any(math_equal(it["a"], g) for g in golds)
        if not ext and it["dataset"] == "squad":
            ext = any(squad_if_not(it["a"], g) for g in it["golds"])
        hand = ext or any(h in norm(it["a"]) for h in HAND.get(it["sid"], ([], ""))[0])
        if not ext:
            misses.setdefault((it["sid"], it["a"]), (it["golds"], set()))[1].add(it["run"].split("/")[0])
        for b in (it["bench"], "ALL"):
            row = agg[it["run"]][b]
            row[0] += 1
            row[1] += st
            row[2] += ns
            row[3] += ext
            row[4] += hand
    for run in sorted(agg):
        r = agg[run]["ALL"]
        line = f"{run:<62} n={r[0]:<4} strict {100 * r[1] / r[0]:5.1f}  non-strict {100 * r[2] / r[0]:5.1f}  " \
               f"extended {100 * r[3] / r[0]:5.1f}  hand {100 * r[4] / r[0]:5.1f}"
        per = "  ".join(f"{b} {agg[run][b][4]}/{agg[run][b][0]}" for b in sorted(agg[run]) if b != "ALL")
        print(line + "   | hand per benchmark: " + per)
    if "--misses" in sys.argv:
        print(f"\n{len(misses)} (task, answer) still wrong after the extended rules:")
        for (sid, a), (golds, runs) in sorted(misses.items()):
            mark = " [HAND]" if any(h in norm(a) for h in HAND.get(sid, ([], ""))[0]) else ""
            print(f"  {sid:<18} {a[:70]!r:<74} gold {golds}  ({len(runs)} folders){mark}")


if __name__ == "__main__":
    main()
