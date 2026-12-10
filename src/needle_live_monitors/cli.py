"""needle-live-monitors light | full | rescore | delete"""
import argparse
import json
import math
import os
import re
import tempfile
from pathlib import Path

from . import costs, hooks, judge, run
from .net import key, load_env
from .vendors import SERVICES

ROOT = Path(__file__).resolve().parents[2]
SETS = {"light": 240, "full": 1440}   # minutes the monitors run


def read_queries(path, sample, seed, light=False):
    queries, ids = [], set()
    for n, line in enumerate(Path(path).read_text().splitlines(), 1):
        if not line.strip():
            continue
        q = json.loads(line)
        if not all(isinstance(q.get(k), str) and q[k].strip() for k in ("query_id", "query", "width", "use_case")):
            raise ValueError(f"{path}, line {n}: needs query_id, query, width and use_case")
        if not re.fullmatch(r"[A-Za-z0-9_.-]{1,64}", q["query_id"]) or q["query_id"] in ids:
            raise ValueError(f"{path}, line {n}: invalid or repeated query_id {q['query_id']!r}")
        if q["width"] not in ("entity", "topic", "broad"):
            raise ValueError(f"{path}, line {n}: width must be entity, topic or broad")
        ids.add(q["query_id"])
        queries.append(q)
    if light:
        queries = run.light(queries, seed)
    if sample is not None:
        if not 1 <= sample <= len(queries):
            raise ValueError(f"--sample must be between 1 and {len(queries)}")
        queries = run.sample(queries, sample, seed)
    if not queries:
        raise ValueError(f"{path}: no queries")
    return queries


def check(queries, engines, monitor_limit):
    """Everything that can be checked without creating a monitor: keys, free monitor slots, the judge key and the
    webhook URL. Returns the clients."""
    a, _, err = judge.ask('Reply with JSON only: {"ok": true}')
    if not isinstance(a, dict):
        raise SystemExit(f"the judge ({judge.model()}) did not answer: {err}")
    print(f"judge {judge.model()}: ok")
    title, text, _, err = judge.firecrawl_fetch("https://example.com/")
    if not text:
        raise SystemExit(f"the fallback reader (Firecrawl) did not answer: {err}")
    print("fallback reader Firecrawl: ok")
    clients = {}
    for svc in engines:
        c = SERVICES[svc]()
        try:
            n = c.active()
        except RuntimeError as e:
            raise SystemExit(f"{svc}: {e} (check {svc.upper()}_API_KEY)")
        limit = monitor_limit.get(svc, c.max_active)
        print(f"{svc} key: ok, {n} active monitors" + (f", limit {limit}" if limit else ""))
        if limit and n + len(queries) > limit:
            raise SystemExit(f"{svc}: {n} active + {len(queries)} new > limit {limit}; free slots, or pass --monitor-limit "
                             "if your account allows more")
        clients[svc] = c
    return clients


def main(argv=None):
    p = argparse.ArgumentParser(prog="needle-live-monitors", description="NEEDLE Live Monitors: a benchmark of live web monitors")
    sub = p.add_subparsers(dest="cmd", required=True)
    for name, minutes in SETS.items():
        s = sub.add_parser(name, help=f"live run: {'64 random' if name == 'light' else 'all 304'} queries, {minutes // 60} h")
        s.add_argument("--engines", default=",".join(SERVICES), help="comma-separated services (default: all)")
        s.add_argument("--sample", type=int, help="a random sample of N of these queries, in proportion by width")
        s.add_argument("--seed", type=int, help="the random draw's seed (default: new each run, saved in the run folder)")
        s.add_argument("--minutes", type=float, default=minutes, help="how long the monitors run")
        s.add_argument("--monitor-limit", default="", help="raised limits, e.g. keenable=304,perplexity=304")
        s.add_argument("--dry-run", action="store_true", help="check everything, create nothing")
    s = sub.add_parser("rescore", help="judge what is not judged yet and score a finished run")
    s.add_argument("run")
    s.add_argument("--offline", action="store_true", help="cached judgements only, no network")
    s = sub.add_parser("delete", help="delete a run's monitors after a hard kill")
    s.add_argument("run")
    a = p.parse_args(argv)
    load_env(ROOT / ".env")
    try:
        return execute(a)
    except (OSError, ValueError) as e:
        p.exit(1, f"{p.prog}: {e}\n")


def execute(a):
    if a.cmd in SETS:
        engines = [e.strip() for e in a.engines.split(",") if e.strip()]
        if not engines or len(set(engines)) != len(engines) or any(e not in SERVICES for e in engines):
            raise ValueError(f"--engines: distinct names from {', '.join(SERVICES)}")
        if not (math.isfinite(a.minutes) and a.minutes > 0):
            raise ValueError("--minutes must be positive")
        limits = {k.strip(): int(v) for k, v in (x.split("=") for x in a.monitor_limit.split(",") if x.strip())}
        seed = a.seed if a.seed is not None else int.from_bytes(os.urandom(4), "big")
        queries = read_queries(ROOT / "data" / "queries" / "full.jsonl", a.sample, seed, light=a.cmd == "light")
        print(f"{a.cmd}: {len(queries)} queries x {', '.join(engines)}, {a.minutes:g} min")
        print(costs.table(len(queries), a.minutes, engines))
        clients = check(queries, engines, limits)
        if a.dry_run:
            print("webhook URL: opening it to check it answers (1-2 minutes)")
            hooks.Receiver(tempfile.mkdtemp(), lambda reason: None).stop()
            print("dry run: all checks passed; nothing created")
            return 0
        path = run.prepare(a.cmd, queries, engines, a.minutes, runs_dir=str(ROOT / "runs"), seed=seed)
        print(f"run folder {path}", flush=True)
        run.live(path, clients, a.minutes)
    elif a.cmd == "rescore":
        if not a.offline:
            key("OPENROUTER_API_KEY")
            key("FIRECRAWL_API_KEY")
        run.score(a.run, offline=a.offline)
    elif a.cmd == "delete":
        cfg = json.load(open(Path(a.run) / "config.json"))
        run.delete_all(a.run, {s: SERVICES[s]() for s in cfg["services"]})
        print("every monitor of this run is deleted")
    return 0
