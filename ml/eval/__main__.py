"""Command: python -m eval run (--endpoint URL | --replies FILE) --cases FILE.jsonl [gates]"""

from __future__ import annotations

import argparse
import json
import os
import sys

from . import runner
from .runner import EvalError


def _fmt(x) -> str:
    return "-" if x is None else f"{x:.3f}"


def print_summary(report: dict, out=sys.stdout) -> None:
    for task, t in report["tasks"].items():
        print(f"\n{task}  (questions {t['questions']}, labelled {t['labelled']})", file=out)
        if t["kind"] is None:
            print("  no labels, nothing to score", file=out)
            continue
        print(f"  accuracy {_fmt(t['accuracy'])}  ece {_fmt(t['calibration']['ece'])}"
              f"  brier {_fmt(t['calibration']['brier'])}"
              f"  p50 {_fmt(t['latency_ms']['p50'])} ms  p95 {_fmt(t['latency_ms']['p95'])} ms", file=out)
        if t["kind"] == "yesno":
            y = t["yes"]
            print(f"  yes: precision {_fmt(y['precision'])}  recall {_fmt(y['recall'])}  f1 {_fmt(y['f1'])}"
                  f"  specificity {_fmt(y['specificity'])}", file=out)
            b = t["best_threshold_for_recall"]
            msg = f"threshold {b['threshold']} (precision {_fmt(b['precision'])})" if b else "none reaches it"
            print(f"  best threshold for recall >= {t['recall_target']}: {msg}", file=out)
        else:
            print(f"  macro F1 {_fmt(t['macro_f1'])}  top1 {_fmt(t['top1'])}  top3 {_fmt(t['top3'])}", file=out)
        for lang, s in t["by_lang"].items():
            print(f"    [{lang}] accuracy {_fmt(s.get('accuracy'))} (n={s['labelled']})", file=out)


def cmd_run(args: argparse.Namespace) -> int:
    key = None
    if args.api_key_env:
        if args.replies:
            raise EvalError("--api-key-env goes with --endpoint, not with --replies")
        key = os.environ.get(args.api_key_env)
        if not key:
            raise EvalError(f"environment variable {args.api_key_env} is empty or unset")
    gates = [runner.parse_gate(name, text) for name in runner.GATES for text in getattr(args, name.replace("-", "_"))]
    cases = runner.load_cases(args.cases)
    if args.replies:
        items = runner.collect_replies(args.replies, cases)
    else:
        items = runner.collect(args.endpoint, cases, key, args.timeout)
    report = runner.build_report(items, args.recall_target, [t for _, _, t, _ in gates if t is not None])
    report["endpoint"] = args.endpoint
    report["replies_file"] = os.path.basename(args.replies) if args.replies else None
    report["cases_file"] = os.path.basename(args.cases)
    report["gates"] = runner.check_gates(report, gates)
    report["passed"] = all(g["passed"] for g in report["gates"])
    if args.out:
        with open(args.out, "w", encoding="utf-8") as fh:
            json.dump(report, fh, ensure_ascii=False, indent=2)
    print_summary(report)
    for g in report["gates"]:
        word = "PASS" if g["passed"] else "FAIL"
        extra = f" ({g['reason']})" if "reason" in g else ""
        at = f"@{g['threshold']}" if "threshold" in g else ""
        print(f"gate {word}: {g['gate']} {g['task']}{at} limit {g['limit']} value {_fmt(g['value'])}{extra}")
    return 0 if report["passed"] else 1


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="eval", description=__doc__)
    sub = p.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run", help="score an endpoint, or saved replies, on labelled cases")
    source = r.add_mutually_exclusive_group(required=True)
    source.add_argument("--endpoint", help="ask this server of the decide contract")
    source.add_argument("--replies", metavar="FILE",
                        help="read the answers from this file, written by 'yggd ask' for the same cases")
    r.add_argument("--cases", required=True)
    r.add_argument("--api-key-env")
    r.add_argument("--out", help="write the JSON report here")
    r.add_argument("--timeout", type=float, default=60.0)
    r.add_argument("--recall-target", type=float, default=0.98,
                   help="recall target for the threshold sweep")
    for name in runner.GATES:
        spec = "TASK[@THRESHOLD]=VALUE" if name in runner.AT_THRESHOLD else "TASK=VALUE"
        r.add_argument(f"--{name}", action="append", default=[], metavar=spec,
                       help="gate; the exit code is 1 when it fails")
    args = p.parse_args(argv)
    try:
        return cmd_run(args)
    except (EvalError, OSError) as e:  # OSError: a file that cannot be read or written
        print(f"eval: {e}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
