#!/usr/bin/env python3
"""Turn the merged datasets into ready-to-send prompt files, one per application family.

Frozen copy of datasets/build_prompts.py (datasets/reproduce/code/), run by reproduce.py on <work_dir>/llmbft/datasets.

Reads only from this directory and writes only

    deterministic/prompts.jsonl   efficiency/prompts.jsonl   open_ended/prompts.jsonl

No existing file is modified or removed. Each output goes to a temp file first,
then is renamed into place.

Row schema (one JSON object per line):

    id            "<benchmark>-<6-digit index>", unique within a family file
    source        {benchmark, benchmark_id, subset?, split?, ...}; benchmark_id is the
                  upstream id, else "subset/split#row" (row = line within that upstream split)
    prompt        the text to send to the LLM as is
    gold_answer   deterministic only: list of accepted answers
    test_cases    efficiency only: {format, visible, hidden, ...harness fields}
                  visible = the cases the benchmark's official prompt itself shows
                  hidden  = every case the benchmark keeps from the model; never in prompt

Efficiency prompts follow each benchmark's official template, verified against
its repo (Mercury prompt_generate, EffiBench prompts/prompt.txt, BigO(Bench)
complexity_generation, COFFE final_prompt, EvalPlus perf-instruct, EvalPlus
instruct (HumanEval), PIE
knn prompt, CodeGolf Bench prompt template, ARC-AGI convention). Each gets the
same efficiency/brevity + self-check addition (golf: the brevity-only version).

EffiBench's `small_test_cases` (the visible example asserts) are not in the HF
copy (effibench.jsonl), so they are joined from the official GitHub
data/dataset.json, kept beside it as effibench/dataset.json.

Usage:
    python3 -I build_prompts.py                 # build every family
    python3 -I build_prompts.py --only gsm8k,pie  # rebuild these benchmarks, keep the rest
    python3 -I build_prompts.py --check         # validate the outputs
"""

import argparse
import ast
import doctest
import hashlib
import json
import os
import re
import sys
from collections import Counter, defaultdict

HERE = os.path.dirname(os.path.abspath(__file__))
OUT_NAME = "prompts.jsonl"


class Skip:
    """A source record left out, with the reason."""

    def __init__(self, reason):
        self.reason = reason


def path(*parts):
    return os.path.join(HERE, *parts)


def records(rel):
    """Yield (record, position) for each line; position is "subset/split#row" within that split."""
    counters = Counter()
    with open(path(rel), encoding="utf-8") as f:
        for line in f:
            rec = json.loads(line)
            key = "/".join(p for p in (rec.get("_subset"), rec.get("_split")) if p)
            pos = f"{key}#{counters[key]}" if key else f"#{counters[key]}"
            counters[key] += 1
            yield rec, pos


def tags(rec):
    """The merge script's subset/split tags, as source fields."""
    return {k: rec[f"_{k}"] for k in ("subset", "split") if rec.get(f"_{k}")}


def statements(code):
    """Split Python test code into top-level statements (an assert may span lines)."""
    code = code.strip()
    if not code:
        return []
    try:
        tree = ast.parse(code)
    except SyntaxError:
        return [code]
    return [ast.get_source_segment(code, node) for node in tree.body]


# ---------------------------------------------------------------- deterministic

CLOSED_BOOK = ("Answer the question with the shortest factual answer only "
               "(a name, date, number or short phrase).\n\nQuestion: {q}\n\nAnswer:")


def gsm8k():
    for rec, pos in records("deterministic/gsm8k.jsonl"):
        gold = rec["answer"].rsplit("####", 1)[-1].strip().replace(",", "")
        if "####" not in rec["answer"] or not gold:
            yield Skip("no #### answer")
            continue
        yield {
            "source": {"benchmark_id": pos, **tags(rec)},
            "prompt": ("Solve the following math word problem. Respond with only the final answer as a plain "
                       "number, with no explanation or working.\n\nProblem: " + rec["question"].strip()),
            "gold_answer": [gold],
        }


def gsm8k_platinum():
    """GSM8K-Platinum (madrylab): gsm8k's test set with mislabelled answers revised and ambiguous or flawed
    questions removed; gsm8k's prompt, plus each question's cleaning_status (consensus / verified / revised)."""
    for rec, pos in records("deterministic/gsm8k_platinum.jsonl"):
        gold = rec["answer"].rsplit("####", 1)[-1].strip().replace(",", "")
        if "####" not in rec["answer"] or not gold:
            yield Skip("no #### answer")
            continue
        yield {
            "source": {"benchmark_id": pos, **tags(rec), "cleaning_status": rec.get("cleaning_status")},
            "prompt": ("Solve the following math word problem. Respond with only the final answer as a plain "
                       "number, with no explanation or working.\n\nProblem: " + rec["question"].strip()),
            "gold_answer": [gold],
        }


def last_boxed(s):
    """Content of the last \\boxed{...} (or \\fbox{...}), braces matched."""
    start = max(s.rfind("\\boxed"), s.rfind("\\fbox"))
    if start < 0:
        return None
    i = s.find("{", start)
    if i < 0:
        return None
    depth = 0
    for j in range(i, len(s)):
        if s[j] == "{":
            depth += 1
        elif s[j] == "}":
            depth -= 1
            if depth == 0:
                return s[i + 1:j].strip()
    return None


def math_():
    for rec, pos in records("deterministic/math.jsonl"):
        gold = last_boxed(rec["solution"])
        if not gold:
            yield Skip("no \\boxed answer")
            continue
        yield {
            "source": {"benchmark_id": pos, **tags(rec), "level": rec.get("level")},
            "prompt": ("Solve the following math problem. Respond with only the final answer, with no "
                       "explanation or working; write it in LaTeX if needed (e.g. \\frac{1}{2}).\n\n"
                       "Problem: " + rec["problem"].strip()),
            "gold_answer": [gold],
        }


def squad():
    for rec, pos in records("deterministic/squad.jsonl"):
        gold = list(dict.fromkeys(t.strip() for t in rec["answers"]["text"] if t.strip()))
        if not gold:
            yield Skip("no answer")
            continue
        yield {
            "source": {"benchmark_id": rec["id"], **tags(rec)},
            "prompt": ("Read the passage and answer the question with a short span copied from the passage."
                       f"\n\nPassage:\n{rec['context'].strip()}\n\nQuestion: {rec['question'].strip()}\n\nAnswer:"),
            "gold_answer": gold,
        }


def logiqa():
    for rec, pos in records("deterministic/logiqa.jsonl"):
        opts = rec["options"]
        if not isinstance(rec.get("answer"), int) or not 0 <= rec["answer"] < len(opts):
            yield Skip("bad answer index")
            continue
        letters = "ABCDEFGH"
        lines = "\n".join(f"{letters[i]}) {o.strip()}" for i, o in enumerate(opts))
        yield {
            "source": {"benchmark_id": pos, **tags(rec)},
            "prompt": ("Read the passage and answer the multiple-choice question. Respond with the letter of "
                       f"the correct option only.\n\nPassage:\n{rec['context'].strip()}\n\nQuestion: "
                       f"{rec['question'].strip()}\n\n{lines}\n\nAnswer:"),
            "gold_answer": [letters[rec["answer"]]],
        }


def natural_questions():
    for rec, pos in records("deterministic/natural_questions.jsonl"):
        gold = list(dict.fromkeys(a.strip() for a in rec["answer"] if a.strip()))
        if not gold:
            yield Skip("no answer")
            continue
        yield {
            "source": {"benchmark_id": pos, **tags(rec)},
            "prompt": CLOSED_BOOK.format(q=rec["question"].strip()),
            "gold_answer": gold,
        }


def triviaqa():
    seen = set()
    for rec, pos in records("deterministic/triviaqa.jsonl"):
        if rec["question_id"] in seen:
            yield Skip("repeated question_id")
            continue
        seen.add(rec["question_id"])
        ans = rec["answer"]
        gold = list(dict.fromkeys(a.strip() for a in [ans.get("value") or ""] + (ans.get("aliases") or [])
                                  if a and a.strip()))
        if not gold:
            yield Skip("no answer")
            continue
        yield {
            "source": {"benchmark_id": rec["question_id"], **tags(rec)},
            "prompt": CLOSED_BOOK.format(q=rec["question"].strip()),
            "gold_answer": gold,
        }


def hotpotqa():
    seen = set()
    with open(path("deterministic/hotpotqa.jsonl"), encoding="utf-8") as f:
        counters = Counter()
        for line in f:
            if line.startswith(('{"_subset":"fullwiki"', '{"_subset": "fullwiki"')):
                continue  # the same questions again, without the distractor setting
            rec = json.loads(line)
            key = f"{rec['_subset']}/{rec['_split']}"
            counters[key] += 1
            if rec["id"] in seen:
                yield Skip("repeated id")
                continue
            seen.add(rec["id"])
            ctx = rec["context"]
            paras = "\n\n".join(f"[{i + 1}] {t}\n{''.join(s).strip()}"
                                for i, (t, s) in enumerate(zip(ctx["title"], ctx["sentences"])))
            yield {
                "source": {"benchmark_id": rec["id"], **tags(rec), "type": rec.get("type"),
                           "level": rec.get("level")},
                "prompt": ("Answer the question using the paragraphs below. Respond with the shortest answer "
                           "only (a name, date, number, short phrase, or yes/no).\n\n"
                           f"{paras}\n\nQuestion: {rec['question'].strip()}\n\nAnswer:"),
                "gold_answer": [rec["answer"].strip()],
            }


# ---------------------------------------------------------------- efficiency

EFF_NOTE = (
    "\n\nGoal: give the most efficient correct solution. Minimize the asymptotic time complexity first, "
    "then memory. Among equally efficient solutions, give the shortest code (counted in UTF-8 bytes, "
    "comments excluded).\n"
    "Your code will be judged on hidden test cases that are not shown here, including large and edge-case "
    "inputs. Before answering, trace your code by hand on the examples given above (if any) and on edge "
    "cases you construct yourself (minimum or empty input, maximum sizes, duplicates, negative numbers), "
    "and fix any failure. Respond with only the code, in a single ```python block."
)

GOLF_NOTE = (
    "\n\nGoal: the shortest correct program, counted in UTF-8 bytes of the whole code.\n"
    "Your code will be judged on hidden test cases that are not shown here. Before answering, trace your "
    "code by hand on the examples given above (if any) and on edge cases you construct yourself, and fix "
    "any failure. Respond with only the code, in a single ```python block."
)


def mercury():
    for rec, pos in records("efficiency/mercury.jsonl"):
        content = (rec.get("pretty_content") or [""])[0]
        if not content.strip():
            yield Skip("no description")
            continue
        raw = rec.get("test_cases")
        cases = [] if raw in (None, "", "None") else json.loads(raw)
        src = {"benchmark_id": rec["slug_name"], **tags(rec), "difficulty": rec.get("difficulty")}
        if not cases:
            src["tests"] = "none_upstream"
        yield {
            "source": src,
            # Mercury src/evaluator.py prompt_generate
            "prompt": ("Complete python3 code to solve the following coding problem:\n"
                       f"{content}\n{rec['prompt']}" + EFF_NOTE),
            "test_cases": {
                "format": "leetcode_io", "entry_point": rec.get("entry_point"),
                "visible": [], "hidden": cases,
                "convert_offline": rec.get("convert_offline"), "evaluate_offline": rec.get("evaluate_offline"),
            },
        }


EFFIBENCH_INSTRUCTION = """Please based on the task description write Solution to pass the provided test cases.
You must follow the following rules:
First, the code should be in ```python\\n[Code]\\n``` block.
Second, You should not add the provided test cases into your ```\\npython[Code]\\n``` block.
Third, You are not need to write the test cases, we will provide the test cases for you.
Finally, You should make sure that the provided test cases can pass your solution.

Here is a example:
Example:
# Task description
```python
Given an array of integers, return indices of the two numbers such that they add up to a specific target.
You may assume that each input would have exactly one solution, and you may not use the same element twice.
Example:
Given nums = [2, 7, 11, 15], target = 9,
Because nums[0] + nums[1] = 2 + 7 = 9,
return [0, 1].
```

# Test cases
```python
solution = Solution()
assert solution.twoSum([2, 7, 11, 15], 9) == [[0, 1]]
```

# Code
```python
from typing import *
import random

class Solution:
    def twoSum(self, nums, target):
        hashtable = dict()
        for i, num in enumerate(nums):
            if target - num in hashtable:
                return [hashtable[target - num], i]
            hashtable[nums[i]] = i
        return []
```
"""  # EffiBench prompts/prompt.txt, verbatim


def effibench():
    with open(path("efficiency/effibench/dataset.json"), encoding="utf-8") as f:
        small = {r["problem_idx"]: r.get("small_test_cases") or "" for r in json.load(f)}
    for rec, pos in records("efficiency/effibench.jsonl"):
        visible_code = small.get(rec["problem_idx"], "")
        src = {"benchmark_id": str(rec["problem_idx"]), **tags(rec), "task_name": rec.get("task_name")}
        if not visible_code.strip():
            src["small_test_cases"] = "missing"
        # EffiBench src/closed_source_model_completion.py
        prompt = (f"{EFFIBENCH_INSTRUCTION}\n# Task description:\n```python\n{rec['markdown_description']}\n```")
        if visible_code.strip():
            prompt += f"\n# Test case:\n```python\n{visible_code}\n```"
        yield {
            "source": src,
            "prompt": prompt + EFF_NOTE,
            "test_cases": {
                "format": "python_asserts", "setup": "solution = Solution()",
                "visible": [s for s in statements(visible_code) if s.startswith("assert")],
                "hidden": statements(rec["test_case"]),
            },
        }


def bigobench():
    seen = set()
    for rec, pos in records("efficiency/bigobench.jsonl"):
        if rec["problem_id"] in seen:
            yield Skip("repeated problem_id (time/space subsets)")
            continue
        seen.add(rec["problem_id"])
        tests = rec.get("tests") or {}
        hidden = ([dict(t, kind="private") for t in tests.get("private_tests") or []] +
                  [dict(t, kind="generated") for t in tests.get("generated_tests") or []])
        yield {
            "source": {"benchmark_id": str(rec["problem_id"]), **tags(rec), "problem_name": rec.get("problem_name")},
            # BigO(Bench) src/eval/task/complexity_generation.py; the complexity target is replaced by EFF_NOTE
            "prompt": ("Provide a Python solution for the following competitive programming question: "
                       f"{rec['description']}.\nOutput the code only. The program reads standard input and "
                       "writes standard output." + EFF_NOTE),
            "test_cases": {"format": "stdio", "visible": tests.get("public_tests") or [], "hidden": hidden},
        }


def coffe():
    for rec, pos in records("efficiency/coffe.jsonl"):
        fp = rec.get("final_prompt") or ""
        if not fp.strip():
            yield Skip("no final_prompt")
            continue
        fp = fp.rstrip()
        if fp.endswith("```python"):
            fp = fp[: -len("```python")].rstrip()  # an open code fence for completion; the note asks for one
        tc = {"visible": [], "hidden": rec.get("correctness_testcases") or []}
        if rec.get("io"):
            tc = {"format": "stdio", **tc, "stress_generators": rec.get("stressful_testcases") or []}
        else:
            tc = {"format": "function_call", "entry_point": rec.get("entry_point"), **tc,
                  "stress_inputs": rec.get("stressful_testcases") or []}
            if rec.get("test"):
                tc["check"] = rec["test"]
            if rec.get("test_list"):
                tc["asserts"] = rec["test_list"]
                tc["test_imports"] = rec.get("test_imports") or []
        yield {
            "source": {"benchmark_id": str(rec.get("task_id")), "subset": rec.get("_subset"),
                       "origin": rec.get("dataset")},
            "prompt": fp + EFF_NOTE,  # COFFE coffe/dataset.py get_prompt: final_prompt as is
            "test_cases": tc,
        }


def evalperf():
    for rec, pos in records("efficiency/evalperf.jsonl"):
        yield {
            "source": {"benchmark_id": rec["task_id"], **tags(rec)},
            # EvalPlus codegen.py perf-instruct prefix + provider/utility.py wrapping
            "prompt": ("Please provide an efficient and self-contained Python script that solves the following "
                       f"problem in a markdown code block:\n```\n{rec['prompt'].strip()}\n```" + EFF_NOTE),
            "test_cases": {"format": "function_call_perf", "entry_point": rec.get("entry_point"),
                           "visible": [], "hidden": [{"input": rec["pe_input"], "kind": "pe_input"}]},
        }


def doctest_case(ex):
    """A >>> example as {input, output}: the closing quotes cut off; ">>> f(x) == y" with no
    output line split into f(x) and y."""
    src, want = ex.source.strip(), re.sub(r"\s*(\"\"\"|''')$", "", ex.want.strip())
    if not want:
        try:
            node = ast.parse(src, mode="eval").body
        except SyntaxError:
            node = None
        if isinstance(node, ast.Compare) and len(node.ops) == 1 and isinstance(node.ops[0], ast.Eq):
            return {"input": ast.get_source_segment(src, node.left),
                    "output": ast.get_source_segment(src, node.comparators[0])}
    return {"input": src, "output": want}


def humaneval():
    parser = doctest.DocTestParser()
    for rec, pos in records("efficiency/humaneval.jsonl"):
        # the docstring's >>> examples, as the prompt shows them; the other prompts show theirs in prose
        shown = [doctest_case(ex) for ex in parser.get_examples(rec["prompt"])]
        yield {
            "source": {"benchmark_id": rec["task_id"], **tags(rec)},
            # EvalPlus codegen.py instruct prefix + provider/utility.py wrapping
            "prompt": ("Please provide a self-contained Python script that solves the following problem in a "
                       f"markdown code block:\n```\n{rec['prompt'].strip()}\n```" + EFF_NOTE),
            "test_cases": {"format": "function_check", "entry_point": rec["entry_point"], "visible": shown,
                           "hidden": [{"check": rec["test"], "kind": "check"}]},
        }


def pie():
    for rec, pos in records("efficiency/pie.jsonl"):
        yield {
            "source": {"benchmark_id": f"{rec['problem_id']}/{rec['submission_id_v0']}", **tags(rec),
                       "tests": "not_in_dataset"},
            # PIE knn prompt "# slower version: ... # optimized version of the same code:"
            "prompt": ("Rewrite the slower Python program below into a faster version that prints the same "
                       "output for every input." + EFF_NOTE +
                       f"\n\n# slower version:\n\n{rec['input']}\n\n# optimized version of the same code:"),
            "test_cases": {"format": "stdio", "visible": [], "hidden": []},
        }


# CodeGolf Bench prompt template; {{EXAMPLE}} carries the I/O contract (code.golf shows no sample I/O)
CODEGOLF_TEMPLATE = """You are an expert code golfer, tasked with solving programming challenges using the minimum number of characters or bytes possible while maintaining functionality. Your goal is to provide correct, extremely concise solutions to coding problems.

Here's the code golf challenge you need to solve:

problem_name : {name}

problem_description :
{description}

programming_language : Python

{io}

Remember these key points:
- Ensure that the solution will execute within the specified time limit of 5 seconds.
- Ensure your final code is free of syntax errors.

Provide your solution in the following format:
Your ultra-concise final code should start with triple backquotes (Python) and end in triple backquotes."""


def codegolf():
    with open(path("efficiency/codegolf_problems/_index.json"), encoding="utf-8") as f:
        index = json.load(f)
    for entry in index:
        with open(path("efficiency/codegolf_problems", entry["file"]), encoding="utf-8") as f:
            rec = json.load(f)
        takes = rec.get("takes_input") in (True, "True", "true")
        io = ("Input: the program receives its inputs as command-line arguments; read them from sys.argv[1:]. "
              "Output: print the result to standard output." if takes else
              "Input: none. Output: print the result to standard output.")
        yield {
            "source": {"benchmark_id": rec["id"], "category": rec.get("category"),
                       "experimental": rec.get("experimental") in (True, "True", "true"), "url": rec.get("url")},
            "prompt": CODEGOLF_TEMPLATE.format(name=rec["name"], description=rec["problem_statement"].strip(),
                                               io=io) + GOLF_NOTE,
            "test_cases": {"format": "argv_stdout" if takes else "stdout", "visible": [],
                           "hidden": rec.get("test_cases") or []},
        }


def grid(g):
    """A grid as JSON, one row per line."""
    return "[" + ",\n ".join(json.dumps(row) for row in g) + "]"


def google_code_golf():
    folder = path("efficiency/google-code-golf-2025")
    for name in sorted(n for n in os.listdir(folder) if re.fullmatch(r"task\d{3}\.json", n)):
        with open(os.path.join(folder, name), encoding="utf-8") as f:
            task = json.load(f)
        shown = "\n\n".join(f"Example {i + 1}\nInput:\n{grid(ex['input'])}\nOutput:\n{grid(ex['output'])}"
                            for i, ex in enumerate(task["train"]))
        tests = "\n\n".join(f"Test input {i + 1}:\n{grid(ex['input'])}" for i, ex in enumerate(task["test"]))
        # ARC-AGI convention: demonstration pairs + test inputs shown, test outputs hidden
        prompt = ("You are an expert code golfer. Write a Python 3 function `p(g)` that solves the ARC-AGI task "
                  "below. The input `g` is a grid given as a list of lists of integers 0-9 (each integer is a "
                  "color); `p(g)` must return the output grid in the same form. The examples demonstrate the "
                  f"transformation.\n\n{shown}\n\n{tests}" + GOLF_NOTE)
        yield {
            "source": {"benchmark_id": name[:-5]},
            "prompt": prompt,
            "test_cases": {"format": "arc_grid", "entry_point": "p", "visible": task["train"],
                           "hidden": [dict(ex, kind="test") for ex in task["test"]] +
                                     [dict(ex, kind="arc-gen") for ex in task.get("arc-gen", [])]},
        }


# ---------------------------------------------------------------- open-ended

def turns(v):
    """A list of turns that may arrive as a JSON-encoded string."""
    if isinstance(v, str):
        try:
            v = json.loads(v)
        except ValueError:
            return [v]
    return [t for t in v or [] if isinstance(t, str)]


def chatbot_arena():
    for rec, pos in records("open_ended/chatbot_arena.jsonl"):
        first = (turns(rec.get("prompt")) or [""])[0].strip()
        if not first:
            yield Skip("empty first turn")
            continue
        yield {"source": {"benchmark_id": str(rec["id"]), **tags(rec)}, "prompt": first}


def mt_bench():
    seen = set()
    for rec, pos in records("open_ended/mt_bench.jsonl"):
        if rec["question_id"] in seen:
            yield Skip("repeated question_id")
            continue
        seen.add(rec["question_id"])
        yield {"source": {"benchmark_id": str(rec["question_id"])},
               "prompt": rec["conversation_a"][0]["content"].strip()}


def mt_bench_101():
    for rec, pos in records("open_ended/mt_bench_101.jsonl"):
        hist = rec.get("history") or []
        if not hist or not (hist[-1].get("user") or "").strip():
            yield Skip("no final user turn")
            continue
        last = hist[-1]["user"].strip()
        if len(hist) == 1:
            prompt = last
        else:
            convo = "\n\n".join(f"User: {t['user'].strip()}\n\nAssistant: {t['bot'].strip()}" for t in hist[:-1])
            prompt = ("The following is a conversation between a user and an assistant.\n\n"
                      f"{convo}\n\nUser: {last}\n\nRespond as the assistant to the last user turn.")
        yield {"source": {"benchmark_id": str(rec["id"]), "subset": rec.get("task")}, "prompt": prompt}


def wildbench():
    for rec, pos in records("open_ended/wildbench.jsonl"):
        convo = rec.get("conversation_input") or []
        if not convo or convo[-1].get("role") != "user" or not (convo[-1].get("content") or "").strip():
            yield Skip("no final user turn")
            continue
        last = convo[-1]["content"].strip()
        if len(convo) == 1:
            prompt = last
        else:
            said = {"user": "User", "assistant": "Assistant"}
            history = "\n\n".join(f"{said[t['role']]}: {t['content'].strip()}" for t in convo[:-1])
            prompt = ("The following is a conversation between a user and an assistant.\n\n"
                      f"{history}\n\nUser: {last}\n\nRespond as the assistant to the last user turn.")
        yield {"source": {"benchmark_id": rec["session_id"], **tags(rec), "primary_tag": rec.get("primary_tag"),
                          "turns": len(convo)},
               "prompt": prompt}


def soda_eval():
    for rec, pos in records("open_ended/soda_eval.jsonl"):
        history = (rec.get("dialog_history") or "").strip()
        if not history:
            yield Skip("empty dialogue")
            continue
        resp = rec.get("response") or ""
        speaker = resp.split(":", 1)[0].strip() if ":" in resp else ""
        tail = f"\n{speaker}:" if speaker else ""
        yield {
            "source": {"benchmark_id": f"{rec['dialog_id']}/turn{history.count(chr(10)) + 1}", **tags(rec)},
            "prompt": f"Continue the following dialogue with the next line.\n\n{history}{tail}",
        }


def toqb():
    for rec, pos in records("open_ended/toqb.jsonl"):
        yield {"source": {"benchmark_id": f"{rec.get('_subset')}/{rec['id']}", **tags(rec)},
               "prompt": f"Domain: {rec['domain']}\n\n{rec['query'].strip()}"}


# ---------------------------------------------------------------- driver

TRANSFORMS = {
    "deterministic": [("gsm8k", gsm8k), ("math", math_), ("squad", squad), ("logiqa", logiqa),
                      ("natural_questions", natural_questions), ("triviaqa", triviaqa), ("hotpotqa", hotpotqa),
                      ("gsm8k_platinum", gsm8k_platinum)],
    "efficiency": [("mercury", mercury), ("effibench", effibench), ("bigobench", bigobench), ("coffe", coffe),
                   ("evalperf", evalperf), ("humaneval", humaneval), ("pie", pie), ("codegolf", codegolf),
                   ("google_code_golf", google_code_golf)],
    "open_ended": [("chatbot_arena", chatbot_arena), ("mt_bench", mt_bench), ("mt_bench_101", mt_bench_101),
                   ("soda_eval", soda_eval), ("toqb", toqb), ("wildbench", wildbench)],
}


def existing_lines(out_path):
    """Lines of a previous family file, grouped by benchmark (for --only)."""
    kept = defaultdict(list)
    if os.path.exists(out_path):
        with open(out_path, encoding="utf-8") as f:
            for line in f:
                kept[json.loads(line)["source"]["benchmark"]].append(line)
    return kept


def build(family, only):
    out_path = path(family, OUT_NAME)
    keep = existing_lines(out_path) if only else {}
    tmp = out_path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as out:
        for bench, fn in TRANSFORMS[family]:
            if only and bench not in only:
                for line in keep.get(bench, []):
                    out.write(line)
                print(f"  {family}/{bench}: kept {len(keep.get(bench, []))} existing rows")
                continue
            seen, n, skipped = set(), 0, Counter()
            for row in fn():
                if isinstance(row, Skip):
                    skipped[row.reason] += 1
                    continue
                digest = hashlib.sha1(row["prompt"].encode("utf-8")).digest()
                if digest in seen:
                    skipped["duplicate prompt"] += 1
                    continue
                seen.add(digest)
                src = {"benchmark": bench, **{k: v for k, v in row["source"].items() if v not in (None, "")}}
                obj = {"id": f"{bench}-{n:06d}", "source": src, "prompt": row["prompt"]}
                for k in ("gold_answer", "test_cases"):
                    if k in row:
                        obj[k] = row[k]
                out.write(json.dumps(obj, ensure_ascii=False) + "\n")
                n += 1
            why = ", ".join(f"{r}: {c}" for r, c in skipped.most_common())
            print(f"  {family}/{bench}: {n} rows" + (f" (skipped {why})" if why else ""))
    os.replace(tmp, out_path)


# ---------------------------------------------------------------- check

def norm(s):
    return re.sub(r"\s+", "", s)


def expected_strings(bench, tc):
    """Strings a hidden case would reveal if they appeared in the prompt."""
    for case in tc.get("hidden", []):
        if bench == "google_code_golf":
            if case.get("kind") == "test":
                yield grid(case["output"])
            continue
        if bench == "effibench":
            yield case
            continue
        if bench == "evalperf":
            yield case["input"]
            continue
        if bench == "humaneval":
            # the expected value of each `assert candidate(...) == expected`
            for node in ast.walk(ast.parse(case["check"])):
                if (isinstance(node, ast.Assert) and isinstance(node.test, ast.Compare)
                        and isinstance(node.test.ops[0], ast.Eq)):
                    yield ast.get_source_segment(case["check"], node.test.comparators[0])
            continue
        out = case.get("output", case.get("expected"))
        if isinstance(out, list) and len(out) == 1:
            out = out[0]
        yield out if isinstance(out, str) else json.dumps(out)


def visible_strings(bench, tc):
    for case in tc.get("visible", []):
        if isinstance(case, str):
            yield norm(case)
        elif isinstance(case, dict):
            out = case.get("output", case.get("expected"))
            yield norm(out if isinstance(out, str) else json.dumps(out))


def check():
    ok = True
    for family in TRANSFORMS:
        out_path = path(family, OUT_NAME)
        if not os.path.exists(out_path):
            print(f"MISSING {out_path}")
            ok = False
            continue
        ids, counts = set(), Counter()
        overlap, overlap_shown, leaks, hidden_n = Counter(), Counter(), Counter(), Counter()
        with open(out_path, encoding="utf-8") as f:
            for lineno, line in enumerate(f, 1):
                r = json.loads(line)
                where = f"{family}:{lineno}"
                src = r.get("source") or {}
                if not r.get("id") or not src.get("benchmark") or not src.get("benchmark_id") or not r.get("prompt"):
                    print(f"{where}: missing id/source/prompt"); ok = False
                if r.get("id") in ids:
                    print(f"{where}: duplicate id {r.get('id')}"); ok = False
                ids.add(r.get("id"))
                bench = src.get("benchmark")
                counts[bench] += 1
                if (family == "deterministic") != bool(r.get("gold_answer")):
                    print(f"{where}: gold_answer present/absent wrongly"); ok = False
                if (family == "efficiency") != ("test_cases" in r):
                    print(f"{where}: test_cases present/absent wrongly"); ok = False
                if family != "efficiency":
                    continue
                tc = r["test_cases"]
                if "hidden" not in tc or "visible" not in tc:
                    print(f"{where}: test_cases lacks visible/hidden"); ok = False
                prompt = norm(r["prompt"])
                shown = set(visible_strings(bench, tc))
                for s in expected_strings(bench, tc):
                    hidden_n[bench] += 1
                    s = norm(s)
                    if len(s) < 12 or s not in prompt:
                        continue  # short outputs ("3", "YES") match anywhere; not evidence of a leak
                    if s in shown:
                        overlap_shown[bench] += 1  # the paper shows this case itself
                    elif bench in ("google_code_golf", "evalperf"):
                        leaks[bench] += 1
                    else:
                        overlap[bench] += 1
        print(f"{family}/{OUT_NAME}: {sum(counts.values())} rows")
        for bench, _ in TRANSFORMS[family]:
            line = f"  {bench}: {counts[bench]}"
            if family == "efficiency":
                line += (f", hidden cases {hidden_n[bench]}, in prompt: {overlap_shown[bench]} also visible, "
                         f"{overlap[bench]} statement examples, {leaks[bench]} leaks")
            print(line)
            if leaks[bench]:
                ok = False
    print("OK" if ok else "FAILED")
    return ok


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--only", help="comma-separated benchmarks to rebuild; the others' rows are kept")
    ap.add_argument("--check", action="store_true", help="validate the outputs instead of building")
    args = ap.parse_args()
    if args.check:
        sys.exit(0 if check() else 1)
    only = set(args.only.split(",")) if args.only else None
    known = {b for entries in TRANSFORMS.values() for b, _ in entries}
    if only and only - known:
        sys.exit(f"unknown benchmark(s): {', '.join(sorted(only - known))}")
    for family, entries in TRANSFORMS.items():
        if only and not only & {b for b, _ in entries}:
            continue
        print(family)
        build(family, only)


if __name__ == "__main__":
    main()
