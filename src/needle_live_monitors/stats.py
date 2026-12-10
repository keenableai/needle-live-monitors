"""Scores of a run: one row per delivered page, then Fresh Updates@T and precision per service with bootstrap intervals.

Writes <run>/results.json (the rows) and <run>/stats.json (the scores); prints a summary. Rules: README.md."""
import datetime as dt
import json
import math
import os
import random
import statistics
from collections import defaultdict

from . import dates, judge
from .vendors import SERVICES

WIDTHS = ["entity", "topic", "broad"]
WITHIN_H = (1, 4, 24, 72)   # Fresh Updates@T for these T in hours; @72h is the headline
HEADLINE_H = 72
SKEW_MIN = 2         # a publication time up to this long after our first receipt is clock skew
STALE_DAYS = 2       # an older date of the page this many days before its time marks a re-posted old page


def weight(delay):
    """An update's weight: 1 at once, then one step down each time the delay in hours plus one doubles:
    1/2 an hour late, 1/3 after 3 h, 1/4 after 7 h, 1/5 after 15 h, 0.18 a day late."""
    return 1 / (1 + math.log2(1 + delay / 60))


def page_time(page, j, first_arrival):
    """(usable publication time or None, issue). The page's own HTML time, read as the earliest moment it can mean
    (a date only or a time with no zone: in UTC+14), not later than our first receipt of the page from any service,
    and with no older date elsewhere on the page."""
    raw = page.get("html_published_at")
    t = dates.earliest(raw)
    if not raw or not t:
        return None, "missing"
    if t > first_arrival + dt.timedelta(minutes=SKEW_MIN):
        return None, "published_after_arrival"
    older = dates.day(j.get("earliest_date"))   # the judge's reading of the page text
    if older and (dates.day(raw) - older).days >= STALE_DAYS:   # calendar dates as written, not the UTC+14 instant
        return None, "older_date_on_page"
    return t, None


def rows(run, dels, judged, pages, news_of):
    """One row per delivery: its verdict, its update, and for the service's first delivery of an update the credited delay.
    An update's publication is the earliest usable time among its pages. If any service received the update more than
    SKEW_MIN before that, the time is disproved and the update is undated: no Fresh Updates credit, still in precision."""
    first_seen = {}
    for (svc, qid, cn), d in dels.items():
        a = dates.parse(d["arrived_at"])
        first_seen[cn] = min(a, first_seen.get(cn, a))
    out = []   # in arrival order; pages of one record in the vendor's order
    for (svc, qid, cn), d in sorted(dels.items(), key=lambda kv: (dates.parse(kv[1]["arrived_at"]), kv[1].get("pos", 0))):
        j, page = judged.get((qid, cn)) or {}, pages.get(cn) or {}
        status = ("unreadable" if j.get("unreadable") else "broken" if j.get("broken")
                  else "judge_failed" if j.get("error") or not j
                  else "relevant" if j["relevant"] else "irrelevant")
        pub, issue = page_time(page, j, first_seen[cn]) if status == "relevant" else (None, None)
        q = run.by_id[qid]
        out.append({"service": svc, "query_id": qid, "width": q["width"], "use_case": q["use_case"], "canonical": cn,
                    "record": d.get("record"), "clock": d.get("clock"),
                    "url": d["url"], "arrived_at": d["arrived_at"], "status": status, "published_at": page.get("html_published_at"),
                    "time_issue": issue, "_pub": pub, "news_item": news_of.get((qid, cn)) if status == "relevant" else None})
    start, seen_from = {}, {}
    for r in out:
        if r["news_item"]:
            a = dates.parse(r["arrived_at"])
            seen_from[r["news_item"]] = min(a, seen_from.get(r["news_item"], a))
            if r["_pub"] and (r["news_item"] not in start or r["_pub"] < start[r["news_item"]]):
                start[r["news_item"]] = r["_pub"]
    first_in, event_news = {}, {}   # (service, update) -> record that first brought it; (service, record) -> its update
    for r in out:
        s, svc = r["news_item"], r["service"]
        r["news_first"] = bool(s) and (svc, s) not in first_in
        if s:
            first_in.setdefault((svc, s), r["record"])
        if SERVICES[svc].event_sources and r["record"]:
            # an event says its sources are one update: the update of its first relevant source. A source of that update
            # is a hit if the event first brought it; a source of another update is a miss.
            if s:
                event_news.setdefault((svc, r["record"]), s)
            r["hit"] = bool(s) and s == event_news.get((svc, r["record"])) and first_in[(svc, s)] == r["record"]
        else:
            r["hit"] = r["news_first"]   # each page says it is a new update
        t = start.get(s)
        dated = t is not None and seen_from[s] >= t - dt.timedelta(minutes=SKEW_MIN)
        r["news_published_at"] = t.isoformat() if dated else None
        r["delay_min"] = None
        # an update published before the monitors existed (the first load of a new monitor) is credited like any other,
        # with its full delay; it is also counted as backfill
        r["backfill"] = bool(r["news_first"] and dated and t < run.start)
        if r["news_first"] and dated:
            r["delay_min"] = max((dates.parse(r["arrived_at"]) - t).total_seconds() / 60, 0.0)
        del r["_pub"]
    return out


def vendor_runs_failed(run, svc):
    """Vendor runs that ended without results: reported, they do not leave the service out."""
    return sum(r.get("status") in ("failed", "cancelled", "partial", "skipped") or str(r.get("id")).startswith("error")
               for r in judge.read_jsonl(run.file(SERVICES[svc].raw_file)))


def per_query(run, rws):
    """{(service, query_id): {N, hits, rel, lf}}. N: judged pages; hits: pages that bring an update new to the service;
    rel: relevant pages.
    lf: {T: score@T} = log2(1 + S), S = the weights of the updates delivered within T of publication. The log keeps
    every update worth something and stops one busy query from deciding."""
    st = defaultdict(lambda: {"N": 0, "hits": 0, "rel": 0, "S": dict.fromkeys(WITHIN_H, 0.0)})
    for r in rws:
        s = st[(r["service"], r["query_id"])]
        if r["status"] in ("relevant", "irrelevant", "broken"):   # a broken page is a miss
            s["N"] += 1
            s["hits"] += r["hit"]
            s["rel"] += r["status"] == "relevant"
        if r["delay_min"] is not None:
            for h in WITHIN_H:
                if r["delay_min"] <= 60 * h:   # @T: only updates delivered within T of publication
                    s["S"][h] += weight(r["delay_min"])
    for s in st.values():
        s["lf"] = {h: math.log2(1 + s["S"][h]) for h in WITHIN_H}
    return st


def page_delay(r):
    """Minutes from a relevant page's own usable time to its delivery, else None."""
    if r["status"] != "relevant" or r["time_issue"] is not None or not r["published_at"]:
        return None
    t = dates.earliest(r["published_at"])
    return max((dates.parse(r["arrived_at"]) - t).total_seconds() / 60, 0.0) if t else None


def headline(st, svc, by_width):
    """Fresh Updates@T = the plain mean of the per-query scores over all queries; precision = all hits / all judged
    pages. The log per query already keeps busy queries from deciding, so query types get no extra weighting."""
    qids = [q for qs in by_width.values() for q in qs]
    cells = [st.get((svc, q)) or {"N": 0, "hits": 0, "rel": 0, "lf": dict.fromkeys(WITHIN_H, 0.0)} for q in qids]
    lf = {h: sum(c["lf"][h] for c in cells) / len(cells) if cells else None for h in WITHIN_H}
    n = sum(c["N"] for c in cells)
    return lf, (sum(c["hits"] for c in cells) / n if n else None), (sum(c["rel"] for c in cells) / n if n else None)


def quantile(xs, q):
    xs = sorted(x for x in xs if x is not None)
    if not xs:
        return None
    pos = (len(xs) - 1) * q
    lo, hi = math.floor(pos), math.ceil(pos)
    if math.isinf(xs[hi]):   # an unbounded ratio stays unbounded
        return xs[hi] if pos > lo else xs[lo]
    return xs[lo] + (xs[hi] - xs[lo]) * (pos - lo)


def ci(xs):
    return [quantile(xs, 0.025), quantile(xs, 0.975)]


def bootstrap(run, reps, seed=20261125):
    """Draws of {width: [query ids]}, the same draws for every service. Use cases are resampled with replacement:
    whole, when every use case has every width; else within each width, so no width drops out of a draw."""
    by_uc = defaultdict(lambda: defaultdict(list))
    for q in run.queries:
        by_uc[q["use_case"]][q["width"]].append(q["query_id"])
    ucs, rng = sorted(by_uc), random.Random(seed)
    whole = all(by_uc[u][w] for u in ucs for w in WIDTHS)
    for _ in range(reps):
        if whole:
            picks = [rng.choice(ucs) for _ in ucs]
            yield {w: [q for u in picks for q in by_uc[u][w]] for w in WIDTHS}
        else:
            draw = {}
            for w in WIDTHS:
                have = [u for u in ucs if by_uc[u][w]]
                draw[w] = [q for u in (rng.choice(have) for _ in have) for q in by_uc[u][w]]
            yield draw


def scores(run, rws, reps):
    by_width = {w: [q["query_id"] for q in run.queries if q["width"] == w] for w in WIDTHS}
    st = per_query(run, rws)
    scored = [s for s in run.services if s not in run.failures]
    point = {s: headline(st, s, by_width) for s in scored}
    draws = [{s: headline(st, s, d) for s in scored} for d in bootstrap(run, reps)]
    out = {"minutes_per_monitor": run.days * 1440, "reps": reps,
           "queries": {w: len(q) for w, q in by_width.items()}, "services": {}, "excluded": run.failures}
    pool = {r["news_item"] for r in rws if r["service"] in scored and r["status"] == "relevant" and r["news_item"]}
    for s in scored:
        mine = [r for r in rws if r["service"] == s]
        rel = [r for r in mine if r["status"] == "relevant"]
        delays = [r["delay_min"] for r in mine if r["delay_min"] is not None]
        judged = [r for r in mine if r["status"] in ("relevant", "irrelevant", "broken")]
        out["services"][s] = {
            "fresh_news": {f"{h}h": {"score": point[s][0][h], "ci95": ci([d[s][0][h] for d in draws])}
                              for h in WITHIN_H},
            "precision": point[s][1], "precision_ci95": ci([d[s][1] for d in draws]),
            "page_precision": point[s][2], "page_precision_ci95": ci([d[s][2] for d in draws]),
            "judged_pages": len(judged), "hits": sum(r["hit"] for r in judged),
            "news": len({r["news_item"] for r in rel}), "news_credited": len(delays),
            "median_delay_min": statistics.median(delays) if delays else None,
            # recall: the share of all updates any scored service delivered that this service delivered too
            "recall": len({r["news_item"] for r in rel}) / len(pool) if pool else None,
            "delay_quantiles_min": {f"p{int(100 * q)}": quantile(delays, q) for q in (0.1, 0.5, 0.9)},
            # per page: every relevant page with a usable time of its own, from that time to its delivery
            "page_delay_quantiles_min": {f"p{int(100 * q)}": quantile([d for d in map(page_delay, rel) if d is not None], q)
                                         for q in (0.1, 0.5, 0.9)},
            "vendor_runs_failed": vendor_runs_failed(run, s),
            "timed_by_webhook": sum(r["clock"] == "webhook" for r in mine) / len(mine) if mine else None,
            # updates delivered within T of publication, per query per day, no weight: points of the delay curve
            "news_within": {f"{h}h": sum(d < 60 * h for d in delays) / (len(run.queries) * run.days)
                               for h in WITHIN_H},
            "delays_min": sorted(round(d, 2) for d in delays),
            "matches_by_width": {w: sum(st.get((s, q), {"N": 0})["N"] for q in qs) for w, qs in by_width.items()},
            "pages": {k: sum(r["status"] == k for r in mine) for k in ("relevant", "irrelevant", "broken", "unreadable", "judge_failed")},
            "relevant_without_usable_time": sum(r["time_issue"] is not None for r in rel),
            "backfill_news": sum(r.get("backfill", False) for r in mine)}
    return out


def fmt(v, pct=False):
    if v is None:
        return "n/a"
    if math.isinf(v):
        return "inf"
    return f"{100 * v:.1f}%" if pct else f"{v:.2f}"


def report(o):
    L = [f"queries {o['queries']}, bootstrap {o['reps']} draws over use cases"]
    for s, x in o["services"].items():
        hl = f"{HEADLINE_H}h"
        a, b = x["fresh_news"][hl]["ci95"], x["precision_ci95"]
        L.append(f"{s:11s} Fresh Updates@{hl} {fmt(x['fresh_news'][hl]['score'])} [{fmt(a[0])}, {fmt(a[1])}]   "
                 f"precision {fmt(x['precision'], 1)} [{fmt(b[0], 1)}, {fmt(b[1], 1)}]   "
                 f"updates {x['news']}, credited {x['news_credited']}, median delay {fmt(x['median_delay_min'])} min"
                 f"   pages {x['pages']}   timed by webhook {fmt(x['timed_by_webhook'], True)}   backfill {x['backfill_news']}")
        L.append(f"{'':11s} Fresh Updates@T " + ", ".join(f"{k} {fmt(v['score'])}" for k, v in x["fresh_news"].items())
                 + " | updates per query per day within " + ", ".join(f"{k} {fmt(v)}" for k, v in x["news_within"].items()))
    for s, reason in o["excluded"].items():
        L.append(f"{s:11s} EXCLUDED: {reason}")
    return "\n".join(L)


def hours(m):
    """A delay for a table: minutes under an hour, hours under two days, else days."""
    if m is None:
        return "n/a"
    return f"{m:.0f} min" if m < 60 else f"{m / 60:.1f} h" if m < 2880 else f"{m / 1440:.0f} d"


def table(o):
    """The results table in HTML: a column per service, best Fresh Updates@72h first, and a row per metric, grouped.
    Scores and precision carry their 95% bootstrap interval on a second line. The best value of a row is in bold with a star:
    highest score, count, precision and recall, shortest delay; page counts by verdict have no best."""
    def cell(v, c, pct=False):
        if not c or c[0] is None:
            return fmt(v, pct)
        return f"{fmt(v, pct)}<br>[{fmt(c[0], pct)},&nbsp;{fmt(c[1], pct)}]"
    svcs = sorted(o["services"].items(), key=lambda kv: -(kv[1]["fresh_news"][f"{HEADLINE_H}h"]["score"] or 0))
    n = lambda v: f"{v:,}"
    fresh = lambda x, h: x["fresh_news"][f"{h}h"]
    delay = lambda x, f, k: x[f][k]
    # (label, text, value, best): best is max, min or None
    groups = [("Fresh Updates@T", [(f"{h} h", lambda x, h=h: cell(fresh(x, h)["score"], fresh(x, h).get("ci95")),
                                    lambda x, h=h: fresh(x, h)["score"], max) for h in (72, 24, 1)]),
              ("Relevant updates", [("", lambda x: n(x["news"]), lambda x: x["news"], max)]),
              ("Delivered pages", [("all", lambda x: n(sum(x["pages"].values())), None, None)]
               + [(k, lambda x, k=k: n(x["pages"][k]), (lambda x: x["pages"]["relevant"]) if k == "relevant" else None,
                   max if k == "relevant" else None) for k in ("relevant", "irrelevant", "broken", "unreadable")]),
              ("Precision", [("updates", lambda x: cell(x["precision"], x.get("precision_ci95"), 1), lambda x: x["precision"], max),
                             ("pages", lambda x: cell(x["page_precision"], x.get("page_precision_ci95"), 1),
                              lambda x: x["page_precision"], max)]),
              ("Recall (of&nbsp;all&nbsp;found)", [("", lambda x: fmt(x["recall"], 1), lambda x: x["recall"], max)]),
              ("Freshness", [((kind, k), lambda x, f=f, k=k: hours(delay(x, f, k)), lambda x, f=f, k=k: delay(x, f, k), min)
                             for kind, f in (("updates", "delay_quantiles_min"), ("pages", "page_delay_quantiles_min"))
                             for k in ("p10", "p50", "p90")])]
    # a label is "", one name, or (subgroup, name): up to three label columns
    L = ["<table>", '<tr><th colspan="3"></th>' + "".join(f"<th>{s.capitalize()}</th>" for s, _ in svcs) + "</tr>"]
    for name, rows in groups:
        for i, (label, get, value, best) in enumerate(rows):
            if not label:
                head = f'<th colspan="3" align="left">{name}</th>'
            else:
                head = f'<th rowspan="{len(rows)}" align="left">{name}</th>' if i == 0 else ""
                if isinstance(label, tuple):
                    firsts = [r[0][0] for r in rows]
                    if firsts.index(label[0]) == i:
                        head += f'<td rowspan="{firsts.count(label[0])}">{label[0]}</td>'
                    head += f"<td>{label[1]}</td>"
                else:
                    head += f'<td colspan="2">{label}</td>'
            vals = [value(x) for _, x in svcs] if best else []
            top = best(v for v in vals if v is not None) if any(v is not None for v in vals) else None
            cells = []
            for j, (_, x) in enumerate(svcs):
                t = get(x).replace(" ", "&nbsp;")
                if best and vals[j] is not None and vals[j] == top:
                    t = "<b>" + t.replace("<br>", "*</b><br>", 1) + ("" if "<br>" in t else "*</b>")
                cells.append(f"<td>{t}</td>")
            L.append("<tr>" + head + "".join(cells) + "</tr>")
    return "\n".join(L + ["</table>"]) + "\n"


def clean(v):
    if isinstance(v, dict):
        return {k: clean(x) for k, x in v.items()}
    if isinstance(v, list):
        return [clean(x) for x in v]
    return None if isinstance(v, float) and (math.isinf(v) or math.isnan(v)) else v


def write(run, rws, reps=10000):
    o = scores(run, rws, reps)
    for name, data in (("results.json", {"rows": rws}), ("stats.json", o)):
        with open(run.file(name + ".tmp"), "w") as f:
            json.dump(clean(data), f, indent=1)
        os.replace(run.file(name + ".tmp"), run.file(name))
    with open(run.file("results.md"), "w") as f:
        f.write(table(o))
    print(report(o))
    return o
