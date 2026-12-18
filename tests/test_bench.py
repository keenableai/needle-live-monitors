"""Offline tests: no vendor, judge or tunnel is called."""
import datetime as dt
import math
import io
import json
import os
import threading
import time
import urllib.error
import urllib.request

import re

import numpy as np
import pytest

from needle_live_monitors import cli, costs, dates, hooks, judge, run, stats, vendors

T0 = dt.datetime(2026, 12, 1, 12, 0, tzinfo=dt.timezone.utc)


def iso(minutes):
    return (T0 + dt.timedelta(minutes=minutes)).isoformat()


def make_run(tmp_path, services=("keenable", "exa"), minutes=120, failures=None, queries=None):
    """A finished run folder with t0 = T0."""
    path = tmp_path / "run"
    path.mkdir()
    queries = queries or [{"query_id": "q1", "query": "acme acquires", "width": "entity", "use_case": "u1"}]
    (path / "queries.jsonl").write_text("".join(json.dumps(q) + "\n" for q in queries))
    (path / "config.json").write_text(json.dumps({"minutes": minutes, "services": list(services)}))
    (path / "monitors.json").write_text(json.dumps({"ids": {}, "start": iso(-1), "end": iso(minutes),
                                                    "finished_at": iso(200), "failures": failures or {}}))
    return path


def write_jsonl(p, recs):
    with open(p, "a") as f:
        f.writelines(json.dumps(r) + "\n" for r in recs)


# ---------- basics ----------

def test_canonical_url_drops_scheme_www_slash_and_tracking():
    assert judge.canon("https://www.Example.com/a/?utm_source=x&id=2#top") == "example.com/a?id=2"


def test_a_time_needs_an_hour_and_a_zone():
    assert dates.hour("2026-11-24T08:41:02") is None
    assert dates.hour("2026-11-24") is None
    assert dates.hour("2026-11-24T08:41:02+01:00") == dt.datetime(2026, 11, 24, 7, 41, 2, tzinfo=dt.timezone.utc)


def test_weight_drops_a_step_each_time_hours_plus_one_double():
    assert stats.weight(0) == 1
    assert [round(stats.weight(60 * h), 3) for h in (1, 3, 7, 15)] == [0.5, 0.333, 0.25, 0.2]
    assert 0.17 < stats.weight(1440) < 0.18 and stats.weight(10080) > 0


def test_exa_cost_is_a_range_from_10_to_100_results():
    e = costs.estimate(1, 60, ["exa"])
    assert e["exa"] == pytest.approx((0.004, 0.184))


def test_light_draws_the_same_mix_from_every_use_case():
    path = cli.ROOT / "data" / "queries" / "full.jsonl"
    qs = cli.read_queries(path, None, 7, light=True)
    mix = {}
    for q in qs:
        mix.setdefault(q["use_case"], []).append(q["width"])
    assert len(qs) == 64 and len(mix) == 16
    assert all(sorted(w) == ["broad", "entity", "entity", "topic"] for w in mix.values())
    assert qs == cli.read_queries(path, None, 7, light=True)   # the seed repeats it
    assert qs != cli.read_queries(path, None, 8, light=True)


# ---------- arrival: our own clock ----------

def test_a_vendor_field_never_replaces_our_read_time():
    assert vendors.stamp([{"id": "1", "seen_at": "2000-01-01T00:00:00+00:00"}])[0]["seen_at"] > "2026"


def test_a_page_arrives_when_its_url_is_in_our_hands(tmp_path):
    path = make_run(tmp_path, services=("keenable", "parallel"))
    write_jsonl(path / "keenable.jsonl", [{"id": 1, "query_id": "q1", "seen_at": iso(10),
                                           "matches": [{"url": "https://a.com/x"}]}])
    write_jsonl(path / "parallel_events.jsonl", [
        {"id": "e1", "event_id": "e1", "event_group_id": "g1", "query_id": "q1", "seen_at": iso(10),
         "output": {"basis": [{"citations": [{"url": "https://a.com/y"}]}]}}])
    write_jsonl(path / hooks.FILE, [
        {"service": "keenable", "query_id": "q1", "received_at": iso(4), "body": {"data": {"delivery": {"id": 1, "matches": [{"url": "https://a.com/x"}]}}}},
        {"service": "parallel", "query_id": "q1", "received_at": iso(4), "body": {"data": {"event": {"event_group_id": "g1"}}}}])
    d = judge.deliveries(judge.Run(str(path)))
    assert d[("keenable", "q1", "a.com/x")]["arrived_at"] == iso(4)    # the webhook carried the page
    assert d[("parallel", "q1", "a.com/y")]["arrived_at"] == iso(10)   # a notice only: the read that got the page


def test_a_webhook_notice_without_pages_makes_that_monitor_read_next(tmp_path, monkeypatch):
    pinged = []
    r = receiver(tmp_path, monkeypatch)
    r.on_ping = lambda svc, qid: pinged.append((svc, qid))
    try:
        urllib.request.urlopen(urllib.request.Request(r.url("parallel", "q7"), method="POST",
                                                      data=b'{"data": {"event": {"event_group_id": "g"}}}'))
        urllib.request.urlopen(urllib.request.Request(r.url("keenable", "q8"), method="POST",
                                                      data=b'{"data": {"delivery": {"id": 1, "matches": [{"url": "https://a.com"}]}}}'))
    finally:
        r.stop()
    assert pinged == [("parallel", "q7")]


def test_keenable_reads_every_page_of_deliveries(monkeypatch):
    pages = {"0": {"data": [{"id": 1, "matches": []}], "has_more": True}, "1": {"data": [{"id": 2}], "has_more": False}}
    monkeypatch.setattr(vendors, "call", lambda m, url, h, body=None: pages[url.split("after=")[1]])
    monkeypatch.setenv("KEENABLE_API_KEY", "k")
    new, err = vendors.Keenable().read("m", set())
    assert [r["id"] for r in new] == [1, 2] and err is None


def test_keenable_continuation_is_timed_on_arrival_and_retried_on_the_next_read(monkeypatch):
    calls = {"n": 0}
    def fake(m, url, h, body=None):
        if "cursor=c1" in url:
            calls["n"] += 1
            return {"_error": 503} if calls["n"] <= 4 else {"results": [{"url": "https://b.com"}]}
        return {"data": [{"id": 1, "results": [{"url": "https://a.com"}], "next_cursor": "c1"}], "has_more": False} \
            if url.endswith("after=0") else {"data": [], "has_more": False}
    monkeypatch.setattr(vendors, "call", fake)
    monkeypatch.setattr(vendors.time, "sleep", lambda s: None)
    monkeypatch.setenv("KEENABLE_API_KEY", "k")
    k = vendors.Keenable()
    new, err = k.read("m", set())
    assert [r["id"] for r in new] == [1] and err == 503       # the continuation failed: only it waits
    new, err = k.read("m", {1})
    assert [r["id"] for r in new] == ["1#1"] and err is None   # fetched on the next read, as a record of its own
    assert vendors.Keenable.pages(new[0]) == ["https://b.com"] and "seen_at" in new[0]


# ---------- webhook receiver ----------

def receiver(tmp_path, monkeypatch, on_gap=lambda r: None):
    import socket
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    monkeypatch.setenv("NEEDLE_WEBHOOK_BASE", f"http://127.0.0.1:{port}")
    monkeypatch.setenv("NEEDLE_WEBHOOK_PORT", str(port))
    return hooks.Receiver(str(tmp_path), on_gap)


def test_receiver_logs_our_receipt_time_and_rejects_a_wrong_secret(tmp_path, monkeypatch):
    r = receiver(tmp_path, monkeypatch)
    try:
        urllib.request.urlopen(urllib.request.Request(r.url("exa", "q1"), data=b'{"a": "b"}', method="POST"))
        with pytest.raises(urllib.error.HTTPError):
            urllib.request.urlopen(urllib.request.Request(r.base + "/hook/exa/q1/wrong", data=b"{}", method="POST"))
        chunked = urllib.request.Request(r.url("exa", "q2"), data=iter([b'{"c": ', b'"d"}']), method="POST")
        chunked.add_header("Transfer-Encoding", "chunked")
        urllib.request.urlopen(chunked)
    finally:
        r.stop()
    logged = judge.read_jsonl(str(tmp_path / hooks.FILE))
    assert [x["body"] for x in logged] == [{"a": "b"}, {"c": "d"}] and logged[0]["received_at"] > "2026"


def test_a_lost_heartbeat_reports_a_gap(tmp_path, monkeypatch):
    monkeypatch.setattr(hooks, "BEAT_S", 0.2)
    monkeypatch.setattr(hooks, "BEAT_WAIT_S", 0.3)
    gaps = []
    r = receiver(tmp_path, monkeypatch, gaps.append)
    monkeypatch.setattr(hooks, "post", lambda url: True)   # beats never reach the receiver
    try:
        for _ in range(50):
            if gaps:
                break
            threading.Event().wait(0.1)
    finally:
        r.stop()
    assert gaps and "heartbeat" in gaps[0]


def test_your_own_webhook_url_needs_its_port(tmp_path, monkeypatch):
    monkeypatch.setenv("NEEDLE_WEBHOOK_BASE", "https://example.org")
    monkeypatch.delenv("NEEDLE_WEBHOOK_PORT", raising=False)
    with pytest.raises(SystemExit, match="NEEDLE_WEBHOOK_PORT"):
        hooks.Receiver(str(tmp_path), lambda r: None)


# ---------- scoring rules ----------

def score_rows(tmp_path, deliveries, pages, verdicts, news_of, minutes=120):
    """Rows for hand-made deliveries {(svc, qid, canonical): arrival minute}."""
    path = make_run(tmp_path, services=sorted({k[0] for k in deliveries}), minutes=minutes)
    r = judge.Run(str(path))
    dels = {k: {"url": "https://" + k[2], "arrived_at": iso(m)} for k, m in deliveries.items()}
    judged = {(k[1], k[2]): v for k, v in verdicts.items()}
    return r, stats.rows(r, dels, judged, pages, news_of)


def page(pub_minute=None):
    return {"html_published_at": iso(pub_minute) if pub_minute is not None else None, "text": "t"}


def test_the_fastest_service_gets_the_credit_from_the_earliest_page_time(tmp_path):
    d = {("keenable", "q1", "a.com/1"): 5, ("exa", "q1", "b.com/1"): 35}
    pages = {"a.com/1": page(None), "b.com/1": page(0)}   # a.com has no time: the news item's time comes from b.com
    v = {k: {"relevant": True} for k in d}
    r, rows = score_rows(tmp_path, d, pages, v, {("q1", "a.com/1"): "s", ("q1", "b.com/1"): "s"})
    delay = {x["service"]: x["delay_min"] for x in rows}
    assert delay == {"keenable": 5.0, "exa": 35.0}


def test_a_news_item_received_before_its_publication_time_is_undated_for_everyone(tmp_path):
    d = {("keenable", "q1", "a.com/1"): 0, ("exa", "q1", "b.com/1"): 20}
    pages = {"a.com/1": page(None), "b.com/1": page(10)}   # b.com says 10, but the news item arrived at 0
    v = {k: {"relevant": True} for k in d}
    r, rows = score_rows(tmp_path, d, pages, v, {("q1", "a.com/1"): "s", ("q1", "b.com/1"): "s"})
    assert all(x["delay_min"] is None for x in rows)
    st = stats.per_query(r, rows)
    assert st[("keenable", "q1")]["hits"] == 1 and st[("exa", "q1")]["hits"] == 1   # still in precision


def test_a_repeat_of_a_news_item_is_a_precision_miss_and_unreadable_pages_are_left_out(tmp_path):
    d = {("keenable", "q1", "a.com/1"): 1, ("keenable", "q1", "a.com/2"): 2, ("keenable", "q1", "a.com/3"): 3}
    pages = {k[2]: page(0) for k in d}
    v = {("keenable", "q1", "a.com/1"): {"relevant": True}, ("keenable", "q1", "a.com/2"): {"relevant": True},
         ("keenable", "q1", "a.com/3"): {"unreadable": True}}
    r, rows = score_rows(tmp_path, d, pages, v, {("q1", "a.com/1"): "s", ("q1", "a.com/2"): "s"})
    st = stats.per_query(r, rows)[("keenable", "q1")]
    assert (st["N"], st["hits"]) == (2, 1)


def test_page_time_rules():
    first = T0
    assert stats.page_time({"html_published_at": "2026-12-01"}, {}, first)[1] in (None, "published_after_arrival")
    assert stats.page_time(page(5), {}, first)[1] == "published_after_arrival"
    assert stats.page_time(page(1), {}, first)[0] == T0 + dt.timedelta(minutes=1)   # within the 2-minute skew
    assert stats.page_time(page(0), {"earliest_date": "2026-11-20"}, first)[1] == "older_date_on_page"


def test_a_failed_vendor_is_left_out_of_the_scores(tmp_path):
    path = make_run(tmp_path, failures={"exa": "no credits for q1"})
    o = stats.scores(judge.Run(str(path)), [], reps=10)
    assert list(o["services"]) == ["keenable"] and "exa" in o["excluded"]


# ---------- a live run with fake vendors ----------

class Fake(vendors.Monitor):
    raw_file = "keenable.jsonl"
    h = {"key": "k"}
    listed = {}

    def create(self, label, query, hook):
        mid = f"m{len(self.listed)}"
        self.listed[mid] = label
        return mid, {}

    def read(self, mid, seen):
        rec = {"id": f"d-{mid}", "matches": [{"url": "https://news.com/acme"}]}
        return ([] if rec["id"] in seen else vendors.stamp([rec])), None

    def monitors(self):
        return [{"id": k, "name": v} for k, v in self.listed.items()]

    def delete(self, mid):
        self.listed.pop(mid, None)
        return {}

    pages = staticmethod(vendors.Keenable.pages)


class FakeReceiver:
    base, gap = "https://hooks.example", None

    def __init__(self, path, on_gap, on_ping=None):
        FakeReceiver.gap = on_gap

    def url(self, svc, qid):
        return f"{self.base}/hook/{svc}/{qid}/s"

    def check(self):
        return True

    def stop(self):
        pass


def fake_live(tmp_path, monkeypatch, gap=False):
    Fake.listed = {"other": "someone else's monitor"}
    monkeypatch.setattr(hooks, "Receiver", FakeReceiver)
    monkeypatch.setattr(run, "READ_RPS", 1000)
    monkeypatch.setattr(judge, "page_facts", lambda url: {"canonical": judge.canon(url), "url": url, "title": "Acme buys",
                                                         "text": "Acme buys Beta", "html_published_at": None, "error": None})
    monkeypatch.setattr(judge, "judge_page", lambda q, p: {"relevant": True, "rating": 4, "cost_usd": 0.001})
    monkeypatch.setattr(judge, "ask", lambda prompt, schema=None: ({"same": []}, 0.0, None))
    monkeypatch.setattr(judge, "embed", lambda texts: [np.ones(4) / 2 for _ in texts])
    if gap:
        monkeypatch.setattr(run, "read", lambda *a, **k: FakeReceiver.gap("heartbeat 1 did not come back") or True)
    return run.prepare("light", [{"query_id": "q1", "query": "acme", "width": "entity", "use_case": "u"}],
                       ["keenable"], 0.02, runs_dir=str(tmp_path))


def test_a_live_run_creates_records_deletes_and_scores(tmp_path, monkeypatch, capsys):
    path = fake_live(tmp_path, monkeypatch)
    run.live(path, {"keenable": Fake()}, 0.02)
    out = capsys.readouterr().out
    assert all(f"[{i}/3]" in out for i in range(1, 4))
    assert Fake.listed == {"other": "someone else's monitor"}   # only this run's monitors are deleted
    s = json.load(open(os.path.join(path, "stats.json")))
    assert s["services"]["keenable"]["pages"]["relevant"] == 1
    # key fingerprints stay in keys.json, which a published run leaves out
    assert "key_fp" not in json.load(open(os.path.join(path, "monitors.json")))
    assert "keys.json" in os.listdir(path)


def test_offline_rescore_repeats_the_scores_exactly(tmp_path, monkeypatch):
    path = fake_live(tmp_path, monkeypatch)
    run.live(path, {"keenable": Fake()}, 0.02)
    before = open(os.path.join(path, "stats.json")).read()
    monkeypatch.setattr(judge, "judge_page", lambda q, p: pytest.fail("judged again"))
    run.score(path, offline=True)
    assert open(os.path.join(path, "stats.json")).read() == before


def test_a_webhook_gap_stops_the_run_deletes_its_monitors_and_makes_it_invalid(tmp_path, monkeypatch):
    path = fake_live(tmp_path, monkeypatch, gap=True)
    with pytest.raises(SystemExit, match="RUN INVALID"):
        run.live(path, {"keenable": Fake()}, 0.02)
    assert Fake.listed == {"other": "someone else's monitor"}
    with pytest.raises(SystemExit, match="RUN INVALID"):
        run.score(path, offline=True)


def test_cleanup_refuses_another_accounts_key_and_finds_lost_creates(tmp_path):
    path = run.prepare("light", [], ["keenable"], 1, runs_dir=str(tmp_path))
    Fake.listed = {"m1": run.label(path, "q1"), "lost": run.label(path, "q2"), "x": "other"}
    json.dump({"ids": {"keenable": {"q1": "m1"}}, "failures": {}}, open(os.path.join(path, "monitors.json"), "w"))
    json.dump({"keenable": run.key_fp(Fake())}, open(os.path.join(path, "keys.json"), "w"))
    other = type("Other", (Fake,), {"h": {"key": "another"}})()
    with pytest.raises(SystemExit, match="not the key"):
        run.delete_all(path, {"keenable": other})
    run.delete_all(path, {"keenable": Fake()})
    assert Fake.listed == {"x": "other"}


def test_engines_flag_picks_services(monkeypatch, capsys):
    monkeypatch.setattr(cli, "check", lambda q, e, lim: {} if e == ["exa"] else pytest.fail("wrong engines"))
    monkeypatch.setattr(cli.hooks, "Receiver", FakeReceiver)
    assert cli.main(["light", "--engines", "exa", "--dry-run"]) == 0
    assert "x exa," in capsys.readouterr().out


# ---------- fixes from review ----------

def test_sources_of_one_news_item_in_one_event_all_hit_and_wrong_sources_miss(tmp_path):
    path = make_run(tmp_path, services=("parallel",))
    r = judge.Run(str(path))
    events = {"a.com/1": ("e1", 0), "a.com/2": ("e1", 1), "a.com/3": ("e1", 2), "a.com/5": ("e1", 3), "a.com/4": ("e2", 0)}
    dels = {("parallel", "q1", cn): {"url": "https://" + cn, "arrived_at": iso(1 if e == "e1" else 5), "record": e,
                                     "pos": p} for cn, (e, p) in events.items()}
    judged = {("q1", cn): {"relevant": cn != "a.com/3"} for cn in events}
    news_of = {("q1", "a.com/1"): "s", ("q1", "a.com/2"): "s", ("q1", "a.com/4"): "s", ("q1", "a.com/5"): "other"}
    rows = stats.rows(r, dels, judged, {cn: page(0) for cn in events}, news_of)
    st = stats.per_query(r, rows)[("parallel", "q1")]
    # e1: two sources of its news item hit; a wrong page and a source of another news item miss; e2 repeats the news item
    assert (st["N"], st["hits"]) == (5, 2)


def test_in_one_delivery_the_first_listed_page_of_a_news_item_is_the_hit(tmp_path):
    path = make_run(tmp_path, services=("keenable",))
    r = judge.Run(str(path))
    dels = {("keenable", "q1", cn): {"url": "https://" + cn, "arrived_at": iso(1), "record": 1, "pos": p}
            for cn, p in (("b.com/1", 1), ("a.com/1", 0))}
    rows = stats.rows(r, dels, {("q1", c): {"relevant": True} for c in ("a.com/1", "b.com/1")},
                      {c: page(0) for c in ("a.com/1", "b.com/1")}, {("q1", "a.com/1"): "s", ("q1", "b.com/1"): "s"})
    assert [(x["canonical"], x["hit"]) for x in rows] == [("a.com/1", True), ("b.com/1", False)]


def test_services_run_on_their_own_and_a_rate_limit_only_waits(tmp_path, monkeypatch):
    path = fake_live(tmp_path, monkeypatch)
    calls = []

    class Limited(Fake):
        raw_file = "exa_runs.jsonl"

        def create(self, label, query, hook):
            calls.append(1)
            return (None, {"_error": 429}) if len(calls) < 4 else super().create(label, query, hook)
    monkeypatch.setattr(run, "wait", lambda stop, s: time.sleep(0.02))
    run.live(path, {"keenable": Fake(), "exa": Limited()}, 0.02)
    m = json.load(open(os.path.join(path, "monitors.json")))
    assert m["failures"] == {} and m["ids"]["exa"] and len(calls) == 4
    assert m["ids"]["exa"] and m["start"] and m["end"]   # exa waited out its limit inside the common window


def test_refused_creates_in_a_row_leave_out_only_that_service(tmp_path, monkeypatch):
    path = fake_live(tmp_path, monkeypatch)
    monkeypatch.setattr(run, "REFUSALS", 1)   # one query here; a run needs 10 refusals in a row

    class Refused(Fake):
        raw_file = "exa_runs.jsonl"

        def create(self, label, query, hook):
            return None, {"_error": 402, "_body": "no credits"}
    run.live(path, {"keenable": Fake(), "exa": Refused()}, 0.02)
    s = json.load(open(os.path.join(path, "stats.json")))
    assert "exa" in s["excluded"] and "keenable" in s["services"]


def test_pages_without_a_verdict_stop_the_scores(tmp_path, monkeypatch):
    path = fake_live(tmp_path, monkeypatch)
    monkeypatch.setattr(judge, "judge_page", lambda q, p: {"error": "timeout"})
    with pytest.raises(SystemExit, match="no verdict"):
        run.live(path, {"keenable": Fake()}, 0.02)


def test_a_sample_of_zero_is_refused():
    with pytest.raises(ValueError, match="--sample"):
        cli.read_queries(cli.ROOT / "data" / "queries" / "full.jsonl", 0, 1)


def test_an_unfinished_run_waits_and_never_blocks_newer_ones(monkeypatch):
    monkeypatch.setenv("PERPLEXITY_API_KEY", "k")
    p = vendors.Perplexity()
    state = {"r1": {"id": "r1", "status": "running"}, "r2": {"id": "r2", "status": "succeeded", "changes": []}}
    monkeypatch.setattr(vendors, "call", lambda m, url, h, body=None:
                        {"data": [state["r2"], state["r1"]], "has_more": False} if url.endswith("limit=100")
                        else state[url.rsplit("/", 1)[1]])
    out, _ = p.read("m", set())
    assert [x["id"] for x in out] == ["r2"]
    state["r1"] = {"id": "r1", "status": "succeeded", "changes": []}
    out, _ = p.read("m", {"r2"})
    assert [x["id"] for x in out] == ["r1"]


def test_a_failed_last_heartbeat_makes_the_run_invalid(tmp_path, monkeypatch):
    path = fake_live(tmp_path, monkeypatch)
    monkeypatch.setattr(FakeReceiver, "check", lambda self: False)
    with pytest.raises(SystemExit, match="RUN INVALID"):
        run.live(path, {"keenable": Fake()}, 0.02)
    assert Fake.listed == {"other": "someone else's monitor"}


def test_a_run_with_no_pages_is_logged_in_short(tmp_path, monkeypatch):
    path = fake_live(tmp_path, monkeypatch)

    class Quiet(Fake):
        def read(self, mid, seen):
            rec = {"id": f"r-{mid}", "status": "completed", "matches": []}
            return ([] if rec["id"] in seen else vendors.stamp([rec])), None
    run.live(path, {"keenable": Quiet()}, 0.02)
    empty = judge.read_jsonl(os.path.join(path, run.EMPTY))
    assert empty and set(empty[0]) == {"service", "query_id", "monitor_id", "id", "status", "seen_at"}
    assert not judge.read_jsonl(os.path.join(path, "keenable.jsonl"))


def test_sigterm_stops_every_service_at_once_and_cleans_up(tmp_path, monkeypatch):
    import signal
    path = fake_live(tmp_path, monkeypatch)
    threading.Timer(0.5, lambda: os.kill(os.getpid(), signal.SIGTERM)).start()
    started = time.time()
    with pytest.raises(KeyboardInterrupt):
        run.live(path, {"keenable": Fake()}, 1)   # a one-minute run
    assert time.time() - started < 10 and Fake.listed == {"other": "someone else's monitor"}


def test_an_unbounded_ratio_interval_stays_unbounded():
    assert stats.ci([1.0] * 10 + [float("inf")] * 90)[1] == float("inf")


def test_each_delivery_says_which_clock_timed_it(tmp_path):
    path = make_run(tmp_path, services=("keenable",))
    write_jsonl(path / "keenable.jsonl", [
        {"id": 1, "query_id": "q1", "seen_at": iso(9), "matches": [{"url": "https://a.com/1"}]},
        {"id": 2, "query_id": "q1", "seen_at": iso(9), "matches": [{"url": "https://a.com/2"}]}])
    write_jsonl(path / hooks.FILE, [{"service": "keenable", "query_id": "q1", "received_at": iso(3),
                                     "body": {"data": {"delivery": {"id": 1, "matches": [{"url": "https://www.a.com/1/"}]}}}},
                                    {"service": "keenable", "query_id": "q1", "received_at": iso(5),
                                     "body": {"data": {"delivery": {"id": 9, "matches": [{"url": "https://b.com/z"}]}}}}])
    d = judge.deliveries(judge.Run(str(path)))
    assert (d[("keenable", "q1", "a.com/1")]["clock"], d[("keenable", "q1", "a.com/2")]["clock"]) == ("webhook", "read")
    assert d[("keenable", "q1", "b.com/z")]["arrived_at"] == iso(5)   # a page only a webhook carried


def test_a_broken_monitor_is_logged_and_the_service_stays_in(tmp_path, monkeypatch):
    path = fake_live(tmp_path, monkeypatch)

    class Broken(Fake):
        def read(self, mid, seen):
            return [], 404
    monkeypatch.setattr(run, "wait", lambda stop, s: None)
    run.live(path, {"keenable": Broken()}, 0.02)
    assert json.load(open(os.path.join(path, "monitors.json")))["failures"] == {}
    assert "read error keenable q1: 404" in open(os.path.join(path, "run.log")).read()


def test_fresh_news_at_t_sums_the_weighted_curve_up_to_t(tmp_path):
    d = {("keenable", "q1", "a.com/1"): 10, ("keenable", "q1", "b.com/1"): 90}
    pages = {"a.com/1": page(0), "b.com/1": page(0)}
    v = {k: {"relevant": True} for k in d}
    r, rows = score_rows(tmp_path, d, pages, v, {("q1", "a.com/1"): "s1", ("q1", "b.com/1"): "s2"})
    lf = stats.per_query(r, rows)[("keenable", "q1")]["lf"]
    assert lf[1] == pytest.approx(math.log2(1 + stats.weight(10)))                       # 90 minutes is past @1h
    assert lf[4] == pytest.approx(math.log2(1 + stats.weight(10) + stats.weight(90)))  # and inside @4h


def test_webhook_bodies_as_each_vendor_sends_them(tmp_path):
    bodies = {"keenable": {"data": {"monitor_id": "m", "delivery": {"id": 1, "matches": [{"url": "https://a.com/k"}]}}},
              "perplexity": {"data": {"monitor": {"id": "m"}, "run": {"id": "r", "changes": [{"url": "https://a.com/p"}]}}},
              "exa": {"data": {"id": "r", "status": "completed", "output": {"results": [{"url": "https://a.com/e"}]}}},
              "parallel": {"data": {"event": {"event_group_id": "g"}, "monitor_id": "m"}},
              "firecrawl": {"success": True, "type": "monitor.page", "id": "chk_1", "data": [
                  {"monitorId": "m", "checkId": "chk_1", "url": "https://a.com/f", "status": "new"},
                  {"monitorId": "m", "checkId": "chk_1", "url": "https://a.com/old", "status": "same"},
              ]}}
    got = {s: hooks.page_urls(s, b) for s, b in bodies.items()}
    assert got == {"keenable": ["https://a.com/k"], "perplexity": ["https://a.com/p"], "exa": ["https://a.com/e"],
                   "parallel": [], "firecrawl": ["https://a.com/f"]}


def test_firecrawl_contract_create_body_checks_and_no_credits(monkeypatch):
    sent = {}
    def fake(m, url, h, body=None):
        if m == "POST" and url.endswith("/v2/monitor"):
            sent.update(body)
            return {"success": True, "data": {"id": "mon_1"}}
        if m == "POST" and url.endswith("/v2/monitor/mon_1/run"):
            return {"success": True, "id": "chk_0", "data": {"id": "chk_0", "status": "queued"}}
        if m == "GET" and url.endswith("/v2/monitor?limit=100"):
            return {"success": True, "data": [{"id": "mon_1", "name": "label", "status": "active"},
                                              {"id": "mon_del", "name": "old", "status": "deleted"}]}
        if m == "GET" and "/checks?" in url:
            return {"success": True, "data": [
                {"id": "chk_3", "status": "completed", "summary": {"new": 2}},
                {"id": "chk_2", "status": "completed", "summary": {"new": 0}},
                {"id": "chk_1", "status": "running"},
            ]}
        if m == "GET" and "/checks/chk_3?" in url and "skip=1" not in url:
            return {"success": True, "data": {
                "id": "chk_3", "status": "completed",
                "pages": [{"url": "https://a.com/1", "status": "new"}, {"url": "https://a.com/dup", "status": "same"}],
                "next": "https://api.firecrawl.dev/v2/monitor/mon_1/checks/chk_3?status=new&limit=100&skip=1",
            }}
        if m == "GET" and "skip=1" in url:
            return {"success": True, "data": {
                "id": "chk_3", "status": "completed",
                "pages": [{"url": "https://a.com/2", "status": "new"}],
                "next": None,
            }}
        if m == "GET" and "/checks/chk_1?" in url:
            return {"success": True, "data": {"id": "chk_1", "status": "running", "pages": []}}
        raise AssertionError(f"unexpected {m} {url}")
    monkeypatch.setattr(vendors, "call", fake)
    monkeypatch.setenv("FIRECRAWL_API_KEY", "k")
    c = vendors.Firecrawl()
    assert c.create("label", "ai news", "https://hook")[0] == "mon_1"
    assert sent["schedule"] == {"cron": "*/5 * * * *", "timezone": "UTC"}
    assert sent["goal"] == "ai news" and sent["judgeEnabled"] is True
    assert sent["targets"] == [{"type": "search", "queries": ["ai news"], "searchWindow": "24h", "maxResults": 50}]
    assert sent["webhook"] == {"url": "https://hook", "events": ["monitor.page"]}
    assert c.trigger("mon_1")["id"] == "chk_0"
    assert c.active() == 1 and [m["id"] for m in c.monitors()] == ["mon_1"]
    new, err = c.read("mon_1", set())
    assert err is None and [r["id"] for r in new] == ["chk_2", "chk_3"]
    assert c.pending["mon_1"] == {"chk_1"}
    assert [u for r in new for u in c.pages(r)] == ["https://a.com/1", "https://a.com/2"]
    assert vendors.Firecrawl.no_credits({"status": "skipped_no_credits"})
    assert not vendors.Firecrawl.no_credits({"status": "completed"})


def test_a_broken_page_is_a_precision_miss_and_a_refused_one_is_left_out(tmp_path):
    d = {("keenable", "q1", "a.com/1"): 1, ("keenable", "q1", "a.com/2"): 2, ("keenable", "q1", "a.com/3"): 3}
    v = {("keenable", "q1", "a.com/1"): {"relevant": True}, ("keenable", "q1", "a.com/2"): {"broken": True},
         ("keenable", "q1", "a.com/3"): {"unreadable": True}}
    r, rows = score_rows(tmp_path, d, {k[2]: page(0) for k in d}, v, {("q1", "a.com/1"): "s"})
    st = stats.per_query(r, rows)[("keenable", "q1")]
    assert (st["N"], st["hits"]) == (2, 1)
    assert judge.broken("HTTP Error 404: Not Found") and not judge.broken("HTTP Error 403: Forbidden")


def test_no_credits_is_read_as_each_vendor_reports_it():
    assert vendors.Exa.no_credits({"status": "failed", "failReason": "insufficient_credits"})
    assert vendors.Perplexity.no_credits({"status": "skipped", "error": {"skip_reason": "insufficient_credits"}})
    assert not vendors.Perplexity.no_credits({"status": "succeeded"})


def test_page_text_reads_the_article_first_and_keeps_thin_pages_whole():
    nav = "<nav>" + "Home News Sport Login " * 40 + "</nav>"
    article = "<article><h1>Port closed</h1><p>" + "The port shut after a strike. " * 30 + "</p></article>"
    assert judge.page_text(f"<html><body>{nav}{article}<footer>About us</footer></body></html>").startswith("Port closed")
    assert judge.page_text("<html><body><header>Only a header with the news line</header></body></html>") != ""


def test_usage_cost_counts_byok_upstream_charge():
    from needle_live_monitors.judge import usage_cost
    assert usage_cost({"cost": 0.002}) == 0.002
    assert usage_cost({"cost": 0, "is_byok": True, "cost_details": {"upstream_inference_cost": 1.77e-05}}) == 1.77e-05
    assert usage_cost({}) == 0


def test_a_news_item_published_before_the_start_is_credited_and_marked_backfill(tmp_path):
    d = {("keenable", "q1", "a.com/1"): 2, ("keenable", "q1", "b.com/1"): 20}
    pages = {"a.com/1": page(-600), "b.com/1": page(10)}   # the run starts at minute -1
    v = {k: {"relevant": True} for k in d}
    r, rows = score_rows(tmp_path, d, pages, v, {("q1", "a.com/1"): "old", ("q1", "b.com/1"): "new"})
    got = {x["news_item"]: (x["backfill"], x["delay_min"]) for x in rows}
    assert got == {"old": (True, 602.0), "new": (False, 10.0)}


def test_headline_is_the_plain_mean_over_all_queries():
    st = {("k", "a"): {"N": 2, "hits": 1, "rel": 2, "lf": {h: 1.0 for h in stats.WITHIN_H}},
          ("k", "b"): {"N": 2, "hits": 2, "rel": 2, "lf": {h: 0.0 for h in stats.WITHIN_H}},
          ("k", "c"): {"N": 0, "hits": 0, "rel": 0, "lf": {h: 2.0 for h in stats.WITHIN_H}}}
    lf, prec, page_prec = stats.headline(st, "k", {"entity": ["a", "b"], "broad": ["c"]})
    assert lf[1] == pytest.approx(1.0) and prec == pytest.approx(0.75)



def test_a_setting_refused_as_a_bad_request_makes_the_whole_run_invalid(tmp_path, monkeypatch):
    path = fake_live(tmp_path, monkeypatch)

    class Rejects(Fake):
        raw_file = "exa_runs.jsonl"

        def create(self, label, query, hook):
            return None, {"_error": 400, "_body": "monitor_option_not_supported"}
    with pytest.raises(SystemExit, match="RUN INVALID"):
        run.live(path, {"keenable": Fake(), "exa": Rejects()}, 0.02)
    assert not os.path.exists(os.path.join(path, "stats.json"))


def test_a_vague_time_is_read_as_its_earliest_possible_moment():
    utc = dt.timezone.utc
    assert dates.earliest("2026-12-01") == dt.datetime(2026, 11, 30, 10, 0, tzinfo=utc)            # 00:00 in UTC+14
    assert dates.earliest("2026-12-01T09:00:00") == dt.datetime(2026, 11, 30, 19, 0, tzinfo=utc)   # no zone: UTC+14
    assert dates.earliest("2026-12-01T09:00:00+01:00") == dt.datetime(2026, 12, 1, 8, 0, tzinfo=utc)
    assert dates.earliest("Tue, 01 Dec 2026 09:00:00 -0000") == dt.datetime(2026, 11, 30, 19, 0, tzinfo=utc)
    assert dates.earliest("2026-12-01T00:00:00Z") == dt.datetime(2026, 11, 30, 10, 0, tzinfo=utc)  # midnight = date only
    assert dates.earliest("20261201T090000Z") == dt.datetime(2026, 12, 1, 9, 0, tzinfo=utc)          # compact ISO keeps its zone


def test_the_stale_check_compares_calendar_dates_as_written():
    first = dt.datetime(2026, 12, 9, tzinfo=dt.timezone.utc)
    page = {"html_published_at": "2026-12-08"}
    assert stats.page_time(page, {"earliest_date": "2026-12-06"}, first)[1] == "older_date_on_page"   # two days older
    assert stats.page_time(page, {"earliest_date": "2026-12-07"}, first)[1] is None


def test_an_event_page_has_no_publication_time_of_its_own():
    rec = {"event_id": "e1", "event_date": "2026-12-08", "output": {"content": "a claim", "basis": []}}
    assert judge.event_page("parallel", rec)["html_published_at"] is None



def test_a_page_refused_to_our_fetch_is_read_through_firecrawl(monkeypatch):
    monkeypatch.setattr(judge, "fetch", lambda url: (None, "HTTP Error 403: Forbidden"))
    monkeypatch.setattr(judge, "firecrawl_fetch", lambda url: ("T", "the text", '<meta property="article:published_time" content="2026-12-01T09:00:00Z">', None))
    p = judge.page_facts("https://a.com/x")
    assert (p["text"], p["title"], p["error"], p["via"], p["html_published_at"]) == ("the text", "T", None, "firecrawl", "2026-12-01T09:00:00Z")
    monkeypatch.setattr(judge, "fetch", lambda url: (None, "HTTP Error 404: Not Found"))
    assert judge.page_facts("https://a.com/x")["error"].startswith("HTTP Error 404")   # gone: no fallback
    monkeypatch.setattr(judge, "fetch", lambda url: (None, "DNS: the host does not resolve"))
    assert judge.page_facts("https://a.com/x")["via"] == "firecrawl"   # maybe our network: fallback



def test_a_thin_or_walled_page_is_read_again_and_a_wall_for_both_is_left_out(monkeypatch):
    monkeypatch.setattr(judge, "fetch", lambda url: ("<html><body>Cookies and analytics only</body></html>", None))
    monkeypatch.setattr(judge, "firecrawl_fetch", lambda url: ("T", "the full article " * 50, None, None))
    assert judge.page_facts("https://a.com/x")["via"] == "firecrawl"
    monkeypatch.setattr(judge, "fetch", lambda url: ("<html><body>Prove your humanity. Complete the check.</body></html>", None))
    monkeypatch.setattr(judge, "firecrawl_fetch", lambda url: (None, "Prove your humanity", None, None))
    p = judge.page_facts("https://a.com/x")
    assert p["text"] == "" and p["error"].startswith("walled")


def test_scoring_shows_progress(tmp_path, monkeypatch):
    path = make_run(tmp_path)
    done = threading.Event()
    monkeypatch.setitem(judge.PROGRESS, "phase", "news")
    monkeypatch.setitem(judge.PROGRESS, "queries", 4)
    monkeypatch.setitem(judge.PROGRESS, "grouped", 1)
    t = threading.Thread(target=run.scoring_progress, args=(run.Log(str(path)), done, 0.01))
    t.start()
    time.sleep(0.05)
    done.set()
    t.join()
    assert "updates: 1 of 4 queries grouped" in open(os.path.join(path, "run.log")).read()


def test_an_event_whose_sources_an_earlier_event_brought_is_delivered_as_its_own_claim(tmp_path):
    path = make_run(tmp_path, services=("parallel",))
    cite = {"url": "https://tracker.com/ps5", "excerpts": ["PS5 back in stock"]}
    ev = lambda i, claim, t: {"event_id": f"e{i}", "id": f"e{i}", "query_id": "q1", "seen_at": iso(t), "event_date": "2026-12-08",
                              "output": {"content": claim, "basis": [{"citations": [cite]}]}}
    write_jsonl(path / "parallel_events.jsonl", [ev(1, "PS5 restocked at Tracker", 1), ev(2, "Headset price drops at Tracker", 5)])
    dels = judge.deliveries(judge.Run(str(path)))
    assert ("parallel", "q1", "tracker.com/ps5") in dels and dels[("parallel", "q1", "tracker.com/ps5")]["record"] == "e1"
    second = dels[("parallel", "q1", "parallel-event/e2")]
    assert second["record"] == "e2" and second["event_page"]["title"] == "Headset price drops at Tracker"


def test_parallel_monitors_ask_for_backfill(monkeypatch):
    sent = {}
    monkeypatch.setattr(vendors, "call", lambda method, url, h, body=None: sent.update(body or {}) or {"monitor_id": "m1"})
    p = object.__new__(vendors.Parallel)
    p.h = {}
    p.create("label", "query", "https://hook")
    assert sent["settings"]["include_backfill"] is True


def test_dates_from_the_article_object_in_json_ld_and_from_the_url():
    raw = """<script type="application/ld+json">{"@graph": [{"@type": "NewsArticle", "datePublished": "2026-12-07T10:00:00Z"},
             {"@type": "ItemList", "itemListElement": [{"@type": "NewsArticle", "datePublished": "2026-11-01T10:00:00Z"}]}]}</script>
             <a>"datePublished": "2026-11-01T10:00:00Z"</a>"""
    assert dates.html_date(raw) == "2026-12-07T10:00:00Z"
    assert dates.url_date("https://cisa.gov/news/2026/12/07/kev") == "2026-12-07"
    assert dates.url_date("https://x.com/a-2026-13-40-b") is None
    assert judge.published_at("<html></html>", "https://site.com/2026/12/07/story") == "2026-12-07"


def test_a_single_time_tag_or_the_article_date_created_dates_a_page_and_several_time_tags_do_not():
    assert dates.html_date('<p><time datetime="2026-12-07T23:02:55Z">Dec 7</time></p>') == "2026-12-07T23:02:55Z"
    assert dates.html_date('<time datetime="2026-12-07T10:00:00Z"></time><time datetime="2026-11-01T10:00:00Z"></time>') is None
    ld = '<script type="application/ld+json">{"@type": "NewsArticle", "dateCreated": "2026-12-07T08:00:00Z"}</script>'
    assert dates.html_date(ld) == "2026-12-07T08:00:00Z"



def unit(*xs):
    v = np.array(xs, dtype=np.float32)
    return v / np.linalg.norm(v)


def news_with(monkeypatch, vectors, says_same=()):
    """Group pages whose embeddings are given by title; the judge calls the pairs in says_same one news item."""
    asked = []
    monkeypatch.setattr(judge, "embed", lambda texts: [vectors[t.split("\n")[0]] for t in texts])

    def ask(prompt, schema=None):
        pairs = re.findall(r"^(\d+)\. A: (\S+) .*\n   B: (\S+) ", prompt, re.M)
        asked.extend((a, b) for _, a, b in pairs)
        return {"same": [int(i) for i, a, b in pairs if {a, b} in [set(p) for p in says_same]]}, 0.0, None
    monkeypatch.setattr(judge, "ask", ask)
    return asked


def test_close_pages_are_one_news_item_far_ones_two_and_the_judge_decides_between(tmp_path, monkeypatch):
    path = make_run(tmp_path)
    vectors = {"a": unit(1, 0, 0), "a2": unit(1, 0.05, 0), "b": unit(0.8, 0.6, 0), "c": unit(0, 0, 1)}
    asked = news_with(monkeypatch, vectors, says_same=[("a", "b")])
    pages = {t: {"title": t, "text": ""} for t in vectors}
    got = judge.group_news(judge.Run(str(path)), {("q1", t): {"relevant": True} for t in pages}, pages)
    assert got[("q1", "a")] == got[("q1", "a2")] == got[("q1", "b")] != got[("q1", "c")]
    assert all("c" not in p for p in asked)   # far pages are never asked


def test_the_judge_saying_two_keeps_two(tmp_path, monkeypatch):
    path = make_run(tmp_path)
    vectors = {"a": unit(1, 0, 0), "b": unit(0.8, 0.6, 0)}
    news_with(monkeypatch, vectors, says_same=[])
    pages = {t: {"title": t, "text": ""} for t in vectors}
    got = judge.group_news(judge.Run(str(path)), {("q1", t): {"relevant": True} for t in pages}, pages)
    assert got[("q1", "a")] != got[("q1", "b")]


def test_how_many_pages_a_service_sends_does_not_change_which_pairs_are_compared(tmp_path, monkeypatch):
    vectors = {"a": unit(1, 0, 0, 0), "b": unit(0.8, 0.6, 0, 0)}
    vectors.update({f"x{i}": unit(0, 0, 1, i / 100) for i in range(300)})   # many pages of other news
    (tmp_path / "s").mkdir()
    (tmp_path / "b").mkdir()
    asked_small = news_with(monkeypatch, vectors)
    small = {t: {"title": t, "text": ""} for t in ("a", "b")}
    judge.group_news(judge.Run(str(make_run(tmp_path / "s"))), {("q1", t): {"relevant": True} for t in small}, small)
    asked_big = news_with(monkeypatch, vectors)
    big = {t: {"title": t, "text": ""} for t in vectors}
    judge.group_news(judge.Run(str(make_run(tmp_path / "b"))), {("q1", t): {"relevant": True} for t in big}, big)
    assert ("a", "b") in asked_small and ("a", "b") in asked_big


def test_offline_rescore_needs_cached_news_groups(tmp_path, monkeypatch):
    path = make_run(tmp_path)
    news_with(monkeypatch, {"a": unit(1, 0), "b": unit(0, 1)})
    pages = {t: {"title": t, "text": ""} for t in ("a", "b")}
    judged = {("q1", t): {"relevant": True} for t in pages}
    with pytest.raises(SystemExit, match="offline"):
        judge.group_news(judge.Run(str(path)), judged, pages, offline=True)
    first = judge.group_news(judge.Run(str(path)), judged, pages)
    assert judge.group_news(judge.Run(str(path)), judged, pages, offline=True) == first


def test_a_malformed_judge_reply_is_asked_again(tmp_path, monkeypatch):
    path = make_run(tmp_path)
    news_with(monkeypatch, {"a": unit(1, 0, 0), "b": unit(0.8, 0.6, 0)})
    replies = iter([({"same": [False]}, 0.0, None), ({"same": [99]}, 0.0, None), ({"same": [0]}, 0.0, None)])
    monkeypatch.setattr(judge, "ask", lambda prompt, schema=None: next(replies))
    pages = {t: {"title": t, "text": ""} for t in ("a", "b")}
    got = judge.group_news(judge.Run(str(path)), {("q1", t): {"relevant": True} for t in pages}, pages)
    assert got[("q1", "a")] == got[("q1", "b")]


def test_embeddings_are_matched_to_inputs_by_index(monkeypatch):
    rows = [{"index": 1, "embedding": [0.0] * 767 + [1.0]}, {"index": 0, "embedding": [1.0] + [0.0] * 767}]

    class R(io.BytesIO):
        pass
    monkeypatch.setenv("OPENROUTER_API_KEY", "k")
    monkeypatch.setattr(judge.urllib.request, "urlopen", lambda req, timeout=None: R(json.dumps({"data": rows}).encode()))
    first, second = judge.embed(["x", "y"])
    assert first[0] == 1.0 and second[-1] == 1.0


def test_firecrawl_out_of_credits_stops_the_rescore(monkeypatch):
    import io, urllib.error
    monkeypatch.setenv("FIRECRAWL_API_KEY", "k")
    def refuse(req, timeout=None):
        raise urllib.error.HTTPError(req.full_url, 402, "Payment Required", {}, io.BytesIO(b""))
    monkeypatch.setattr(judge.urllib.request, "urlopen", refuse)
    with pytest.raises(SystemExit, match="billing"):
        judge.firecrawl_fetch("https://a.com/x")


def test_firecrawl_rate_limit_is_waited_out(monkeypatch):
    monkeypatch.setenv("FIRECRAWL_API_KEY", "k")
    monkeypatch.setattr(judge.time, "sleep", lambda s: None)
    calls = []
    def flaky(req, timeout=None):
        calls.append(1)
        if len(calls) == 1:
            raise urllib.error.HTTPError(req.full_url, 429, "Too Many Requests", {}, io.BytesIO(b""))
        return io.BytesIO(json.dumps({"data": {"markdown": "the text", "rawHtml": ""}}).encode())
    monkeypatch.setattr(judge.urllib.request, "urlopen", flaky)
    assert judge.firecrawl_fetch("https://a.com/x")[1] == "the text" and len(calls) == 2


def test_keenable_v2_contract_create_body_and_results(monkeypatch):
    sent = {}
    def fake(m, url, h, body=None):
        if m == "POST":
            sent.update(body)
            return {"id": "mon_1"}
        if "cursor=c1" in url:
            return {"results": [{"url": "https://b.com"}]}
        return {"data": [{"id": 1, "results": [{"url": "https://a.com"}], "next_cursor": "c1"}], "has_more": False}
    monkeypatch.setattr(vendors, "call", fake)
    monkeypatch.setenv("KEENABLE_API_KEY", "k")
    k = vendors.Keenable()
    k.create("label", "ai news", "https://hook")
    assert sent["search"] == {"query": "ai news"} and sent["max_results"] is None and sent["deduplicate"] is True
    assert not {"query", "max_matches", "deduplicate_stories"} & set(sent)
    new, _ = k.read("m", set())
    assert [u for r in new for u in k.pages(r)] == ["https://a.com", "https://b.com"]
    assert k.pages({"matches": [{"url": "https://old.com"}]}) == ["https://old.com"]   # records from before the rename


def test_a_webhook_with_results_counts_its_pages(tmp_path):
    path = make_run(tmp_path, services=("keenable", "exa"))
    write_jsonl(path / hooks.FILE, [
        {"service": "keenable", "query_id": "q1", "received_at": iso(4),
         "body": {"data": {"delivery": {"id": 1, "results": [{"url": "https://a.com/x"}]}}}}])
    d = judge.deliveries(judge.Run(str(path)))
    assert d[("keenable", "q1", "a.com/x")]["clock"] == "webhook"


def test_a_list_the_judge_cannot_answer_is_split_and_a_pair_it_never_answers_stays_two(tmp_path, monkeypatch):
    path = make_run(tmp_path)
    vectors = {"a": unit(1, 0, 0), "b": unit(0.8, 0.6, 0), "d": unit(0.9, 0.3, 0.3)}
    monkeypatch.setattr(judge, "embed", lambda texts: [vectors[t.split("\n")[0]] for t in texts])

    def ask(prompt, schema=None):   # garbage for any list of 2+ pairs; one pair: (a, b) is one news item, (b, d) never answered
        pairs = re.findall(r"^(\d+)\. A: (\S+) .*\n   B: (\S+) ", prompt, re.M)
        if len(pairs) > 1 or {pairs[0][1], pairs[0][2]} == {"b", "d"}:
            return {"same": [99]}, 0.0, None
        return {"same": [0] if {pairs[0][1], pairs[0][2]} == {"a", "b"} else []}, 0.0, None
    monkeypatch.setattr(judge, "ask", ask)
    pages = {t: {"title": t, "text": ""} for t in vectors}
    got = judge.group_news(judge.Run(str(path)), {("q1", t): {"relevant": True} for t in pages}, pages)
    assert got[("q1", "a")] == got[("q1", "b")] != got[("q1", "d")]
    assert judge.PROGRESS["unsure"] == 1


X = {"fresh_news": {f"{h}h": {"score": 1.5, "ci95": [1.2, 1.8]} for h in stats.WITHIN_H},
     "precision": 0.4, "precision_ci95": [0.35, 0.45], "page_precision": 0.8, "page_precision_ci95": [0.7, 0.9], "recall": 0.5, "news": 1200,
     "pages": {"relevant": 80, "irrelevant": 15, "broken": 5, "unreadable": 2, "judge_failed": 0},
     "delay_quantiles_min": {"p10": 30.0, "p50": 120.0, "p90": 3000.0},
     "page_delay_quantiles_min": {"p10": 20.0, "p50": 90.0, "p90": 4000.0}}


def test_results_table_has_a_column_per_service_best_first_and_grouped_metric_rows():
    t = stats.table({"services": {"a": X, "b": {**X, "fresh_news": {**X["fresh_news"], "72h": {"score": 2.0}}}}})
    rows = [re.sub(r"\|+", "|", re.sub("<[^>]+>", "|", r).replace("&nbsp;", " ").replace("*", "")) for r in t.split("\n")[1:-2]]
    assert rows == ["|B|A|", "|Fresh Updates@T|72 h|2.00|1.50|[1.20, 1.80]|", "|24 h|1.50|[1.20, 1.80]|1.50|[1.20, 1.80]|",
                    "|1 h|1.50|[1.20, 1.80]|1.50|[1.20, 1.80]|", "|Relevant updates|1,200|1,200|",
                    "|Delivered pages|all|102|102|", "|relevant|80|80|", "|irrelevant|15|15|", "|broken|5|5|",
                    "|unreadable|2|2|", "|Precision|updates|40.0%|[35.0%, 45.0%]|40.0%|[35.0%, 45.0%]|",
                    "|pages|80.0%|[70.0%, 90.0%]|80.0%|[70.0%, 90.0%]|", "|Recall (of all found)|50.0%|50.0%|",
                    "|Freshness|updates|p10|30 min|30 min|", "|p50|2.0 h|2.0 h|", "|p90|2 d|2 d|",
                    "|pages|p10|20 min|20 min|", "|p50|1.5 h|1.5 h|", "|p90|3 d|3 d|"]


def test_the_best_of_each_row_is_bold_and_verdict_counts_are_not():
    t = stats.table({"services": {"a": X, "b": {**X, "fresh_news": {**X["fresh_news"], "72h": {"score": 2.0}},
                                               "delay_quantiles_min": {"p10": 10.0, "p50": 120.0, "p90": 3000.0}}}})
    row = lambda label: next(r for r in t.split("\n") if f">{label}<" in r)
    assert row("72 h").count("<b>") == 1 and "<b>2.00*</b>" in row("72 h")
    assert "<b>10&nbsp;min*</b>" in row("p10") and row("p10").count("<b>") == 1
    assert row("p50").count("<b>") == 2 and "<b>" not in row("irrelevant")


# ---------- a 24-hour run survives one bad moment ----------

def test_one_lost_last_heartbeat_leaves_the_run_valid(tmp_path, monkeypatch):
    path = fake_live(tmp_path, monkeypatch)
    beats = iter([False])
    monkeypatch.setattr(FakeReceiver, "check", lambda self: next(beats, True))
    run.live(path, {"keenable": Fake()}, 0.02)
    assert os.path.exists(os.path.join(path, "stats.json"))


def live_in_thread(path, clients, minutes, monkeypatch, timeout=30):
    """run.live off the main thread, so a run that never ends fails the test; its exception is raised here."""
    monkeypatch.setattr(run.signal, "signal", lambda s, h: None)   # signals need the main thread
    raised = []

    def go():
        try:
            run.live(path, clients, minutes)
        except BaseException as e:
            raised.append(e)
    t = threading.Thread(target=go, daemon=True)
    t.start()
    t.join(timeout)
    assert not t.is_alive(), "the run never ended"
    if raised:
        raise raised[0]


def test_rate_limited_creates_and_manual_runs_stop_waiting_at_the_end(tmp_path, monkeypatch, capsys):
    path = fake_live(tmp_path, monkeypatch)
    monkeypatch.setattr(run, "REFUSALS", 1)   # one query here; a run needs 10 queries never created

    class NeverCreated(Fake):
        def create(self, label, query, hook):
            return None, {"_error": 429}

    class NeverTriggered(Fake):
        raw_file = "exa_runs.jsonl"

        def trigger(self, mid):
            return {"_error": 429}
    monkeypatch.setattr(run, "wait", lambda stop, s: stop.wait(min(s, 0.02)))
    live_in_thread(path, {"keenable": NeverCreated(), "exa": NeverTriggered()}, 0.02, monkeypatch)
    log = open(os.path.join(path, "run.log")).read()
    assert "keenable q1: not created by the end, query skipped" in log
    out = capsys.readouterr().out   # the rate limit is said on the terminal, once per LIMIT_EVERY
    assert out.count("keenable: create rate-limited (429)") == 1 and out.count("exa: manual run rate-limited (429)") == 1
    failures = json.load(open(os.path.join(path, "monitors.json")))["failures"]
    assert failures == {"keenable": "1 of 1 queries not created by the end (429)"}
    assert "keenable" in json.load(open(os.path.join(path, "stats.json")))["excluded"]
    assert Fake.listed == {"other": "someone else's monitor"}


def test_rate_limited_manual_runs_do_not_hold_up_the_other_creates(tmp_path, monkeypatch):
    Fake.listed = {}
    fake_live(tmp_path, monkeypatch)
    queries = [{"query_id": f"q{i}", "query": f"acme {i}", "width": "entity", "use_case": "u"} for i in range(25)]
    path = run.prepare("light", queries, ["exa"], 0.03, runs_dir=str(tmp_path))
    monkeypatch.setattr(run, "TRIGGER_S", 0.05, raising=False)
    monkeypatch.setattr(run, "wait", lambda stop, s: stop.wait(min(s, 0.01)))
    created = []

    class NeverTriggered(Fake):
        raw_file = "exa_runs.jsonl"

        def create(self, label, query, hook):
            created.append(query)
            return super().create(label, query, hook)

        def trigger(self, mid):
            return {"_error": 429}
    live_in_thread(path, {"exa": NeverTriggered()}, 0.03, monkeypatch)
    assert len(created) == 25   # before: ten workers held by their triggers, ten creates in all


def test_an_answer_the_client_cannot_handle_is_a_read_error_and_the_service_stays_in(tmp_path, monkeypatch):
    path = fake_live(tmp_path, monkeypatch)
    calls = []

    class Odd(Fake):
        def read(self, mid, seen):
            calls.append(1)
            if len(calls) == 1:
                return [].get("data")   # a 200 with a list body
            return super().read(mid, seen)
    run.live(path, {"keenable": Odd()}, 0.02)
    assert json.load(open(os.path.join(path, "monitors.json")))["failures"] == {}
    assert "read error keenable q1: AttributeError" in open(os.path.join(path, "run.log")).read()


def test_answers_the_client_cannot_handle_in_a_row_leave_the_service_out(tmp_path, monkeypatch):
    path = fake_live(tmp_path, monkeypatch)

    class Odd(Fake):
        raw_file = "exa_runs.jsonl"

        def read(self, mid, seen):
            raise KeyError("id")
    monkeypatch.setattr(run, "wait", lambda stop, s: None)
    run.live(path, {"keenable": Fake(), "exa": Odd()}, 0.02)
    failures = json.load(open(os.path.join(path, "monitors.json")))["failures"]
    assert list(failures) == ["exa"] and failures["exa"].startswith(f"{run.REFUSALS} reads failed in a row: KeyError")


def test_a_service_left_out_is_announced_on_the_terminal(tmp_path, monkeypatch, capsys):
    path = fake_live(tmp_path, monkeypatch)
    monkeypatch.setattr(run, "REFUSALS", 1)

    class Refused(Fake):
        raw_file = "exa_runs.jsonl"

        def create(self, label, query, hook):
            return None, {"_error": 402, "_body": "no credits"}
    run.live(path, {"keenable": Fake(), "exa": Refused()}, 0.02)
    assert capsys.readouterr().out.count("SERVICE OUT: exa: 1 creates refused in a row") == 1


def test_a_keenable_continuation_that_keeps_failing_is_dropped_once_and_a_refusal_is_not_retried(monkeypatch):
    calls, sleeps = [], []
    def fake(m, url, h, body=None):
        if "cursor=" in url:
            calls.append(url)
            return {"_error": 400, "_body": "cursor: invalid delivery result cursor"}
        return {"data": [{"id": 1, "results": [], "next_cursor": "1.50"}], "has_more": False} \
            if url.endswith("after=0") else {"data": [], "has_more": False}
    monkeypatch.setattr(vendors, "call", fake)
    monkeypatch.setattr(vendors.time, "sleep", sleeps.append)
    monkeypatch.setenv("KEENABLE_API_KEY", "k")
    k = vendors.Keenable()
    for i in range(12):
        k.read("m", {1} if i else set())
    assert len(calls) == k.MORE_TRIES and not sleeps and not k.pending.get("m")
    assert k.alerts == ["delivery 1 page 1 dropped after 10 failed reads (400)"]


def test_a_client_alert_goes_to_the_terminal(tmp_path, monkeypatch, capsys):
    path = fake_live(tmp_path, monkeypatch)

    class Alerting(Fake):
        alerts = ["delivery 1 page 1 dropped after 10 failed reads (503)"]
    run.live(path, {"keenable": Alerting()}, 0.02)
    assert "keenable q1: delivery 1 page 1 dropped after 10 failed reads (503)" in capsys.readouterr().out


def test_reads_failing_for_long_are_reported_on_the_terminal(tmp_path, monkeypatch, capsys):
    path = fake_live(tmp_path, monkeypatch)
    monkeypatch.setattr(run, "STUCK_S", 0.2)
    monkeypatch.setattr(run, "STUCK_EVERY", 0.3)

    class Broken(Fake):
        def read(self, mid, seen):
            return [], 503
    monkeypatch.setattr(run, "wait", lambda stop, s: time.sleep(0.01))
    run.live(path, {"keenable": Broken()}, 0.02)
    assert re.search(r"keenable: reads of 1 monitors failing for over [\d.]+ min, the oldest for 0:00:0\d",
                     capsys.readouterr().out)


# ---------- nothing read is lost, nothing loops forever ----------

def test_a_record_not_written_comes_back_on_the_next_read(tmp_path, monkeypatch):
    path = fake_live(tmp_path, monkeypatch)
    real, failed = judge.append, []

    def flaky(p, rec):
        if p.endswith("keenable.jsonl") and not failed:
            failed.append(1)
            raise OSError("disk full")
        real(p, rec)
    monkeypatch.setattr(judge, "append", flaky)
    run.live(path, {"keenable": Fake()}, 0.02)
    assert failed and len(judge.read_jsonl(os.path.join(path, "keenable.jsonl"))) == 1


def keenable_with(monkeypatch, fake):
    monkeypatch.setattr(vendors, "call", fake)
    monkeypatch.setattr(vendors.time, "sleep", lambda s: None)
    monkeypatch.setenv("KEENABLE_API_KEY", "k")
    return vendors.Keenable()


def test_a_keenable_delivery_not_written_keeps_the_read_position_before_it(tmp_path, monkeypatch):
    deliveries = [{"id": i, "results": [{"url": f"https://a.com/{i}"}]} for i in (1, 2, 3)]
    k = keenable_with(monkeypatch, lambda m, url, h, body=None: {
        "data": [d for d in deliveries if d["id"] > int(url.split("after=")[1])], "has_more": False})
    run.save(os.path.join(tmp_path, "monitors.json"), {"ids": {"keenable": {"q1": "m"}}, "failures": {}})
    real, failed = judge.append, []

    def flaky(p, rec):
        if rec["id"] == 2 and not failed:
            failed.append(1)
            raise OSError("disk full")
        real(p, rec)
    monkeypatch.setattr(judge, "append", flaky)
    monkeypatch.setattr(run, "READ_RPS", 1000)
    monkeypatch.setattr(run, "wait", lambda stop, s: None)
    assert run.read(str(tmp_path), "keenable", k, {"q1": "m"}, None, threading.Event(), run.Log(str(tmp_path)), [],
                    once=True)
    assert sorted(r["id"] for r in judge.read_jsonl(os.path.join(tmp_path, "keenable.jsonl"))) == [1, 2, 3]


def test_an_exception_in_a_keenable_read_keeps_its_unread_pages(monkeypatch):
    state = {"list": [{"id": 1, "results": [], "next_cursor": "1.50"}], "more": {"_error": 503}}
    k = keenable_with(monkeypatch, lambda m, url, h, body=None:
                      state["more"] if "cursor=" in url else {"data": state["list"], "has_more": False})
    k.read("m", set())
    assert k.pending["m"]   # the continuation failed: it waits
    state["list"] = [{"results": []}]   # a delivery without an id
    with pytest.raises(KeyError):
        k.read("m", {1})
    state["list"], state["more"] = [], {"results": [{"url": "https://b.com"}]}
    new, err = k.read("m", {1})
    assert [r["id"] for r in new] == ["1#1"] and err is None


def test_a_url_that_is_not_a_string_is_dropped_everywhere(tmp_path):
    assert vendors.Keenable.pages({"results": [{"url": 5}, {"url": "https://a.com/x"}, "oops"]}) == ["https://a.com/x"]
    assert vendors.Keenable.pages({"results": {"url": "https://a.com"}}) == []
    assert vendors.Parallel.pages({"output": {"basis": [{"citations": [{"url": 7}]}, 3]}}) == []
    assert vendors.Exa.pages({"status": "completed", "output": [1]}) == []
    path = make_run(tmp_path, services=("keenable",))
    write_jsonl(path / "keenable.jsonl", [{"id": 1, "query_id": "q1", "seen_at": iso(9),
                                            "results": [{"url": 12345}, {"url": "https://a.com/1"}]}])
    write_jsonl(path / hooks.FILE, [{"service": "keenable", "query_id": "q1", "received_at": iso(3),
                                     "body": {"data": {"delivery": {"id": 1, "results": [{"url": 99}]}}}},
                                    {"service": "keenable", "query_id": "q1", "received_at": iso(4),
                                     "body": {"data": {"delivery": [1]}}}])
    assert list(judge.deliveries(judge.Run(str(path)))) == [("keenable", "q1", "a.com/1")]


def test_a_cursor_that_repeats_stops_the_read_with_one_alert(monkeypatch):
    calls = []

    def fake(m, url, h, body=None):
        calls.append(url)
        if len(calls) > 50:
            raise RuntimeError("looping")
        if "cursor=" in url:
            return {"results": [{"url": "https://b.com"}], "next_cursor": "1.50"}   # the same cursor again
        return {"data": [{"id": 1, "results": [], "next_cursor": "1.50"}], "has_more": False}
    k = keenable_with(monkeypatch, fake)
    new, _ = k.read("m", set())
    assert [r["id"] for r in new] == [1, "1#1"] and len(k.alerts) == 1 and "repeats cursor" in k.alerts[0]

    calls.clear()
    k = keenable_with(monkeypatch, lambda m, url, h, body=None: fake(m, "", h) and
                      {"data": [{"id": 5, "results": []}], "has_more": True})   # the same page, has_more forever
    new, _ = k.read("m", set())
    assert [r["id"] for r in new] == [5] and len(k.alerts) == 1 and "repeats" in k.alerts[0]

    calls.clear()
    monkeypatch.setattr(vendors, "call", lambda m, url, h, body=None: fake(m, "", h) and
                        {"data": [{"id": "x"}], "has_more": True, "next_cursor": "c"})
    with pytest.raises(RuntimeError, match="repeats its cursor"):
        vendors.Keenable().monitors()

    calls.clear()
    new, err = vendors.history(lambda token: fake("", "", {}) and ([{"id": len(calls)}], "t", None), set())
    assert new == [] and "repeats" in err   # nothing kept: the next read starts again


def test_a_create_error_leaves_the_service_out_loudly(tmp_path, monkeypatch, capsys):
    path = fake_live(tmp_path, monkeypatch)

    class Odd(Fake):
        raw_file = "exa_runs.jsonl"

        def create(self, label, query, hook):
            return [].get("id"), {}   # a create answer the client cannot read
    run.live(path, {"keenable": Fake(), "exa": Odd()}, 0.02)
    failures = json.load(open(os.path.join(path, "monitors.json")))["failures"]
    assert list(failures) == ["exa"] and failures["exa"].startswith("create error: AttributeError")
    assert "SERVICE OUT: exa: create error" in capsys.readouterr().out


def test_a_service_deletes_only_after_its_creation_ended(tmp_path, monkeypatch):
    Fake.listed = {}

    class Slow(Fake):
        def create(self, label, query, hook):
            time.sleep(0.5)
            return super().create(label, query, hook)
    c, path = Slow(), str(tmp_path)
    run.save(os.path.join(path, "monitors.json"), {"ids": {"keenable": {}}, "failures": {}})
    run.save(os.path.join(path, "keys.json"), {"keenable": run.key_fp(c)})
    monkeypatch.setattr(run, "read", lambda *a, **k: [].pop())   # the reader breaks at once
    queries = [{"query_id": "q1", "query": "acme"}]
    end = run.now() + dt.timedelta(minutes=1)
    run.service(path, "keenable", c, queries, end, lambda s, q: "u", run.Log(path), threading.Event(), [])
    time.sleep(0.8)   # before: the create landed after the deletion and its monitor stayed
    assert Fake.listed == {} and "keenable" in json.load(open(os.path.join(path, "monitors.json")))["failures"]


def test_a_webhook_gap_during_cleanup_does_not_invalidate_the_window(tmp_path, monkeypatch):
    path = fake_live(tmp_path, monkeypatch)

    class GapOnDelete(Fake):
        def delete(self, mid):
            FakeReceiver.gap("the tunnel went down during cleanup")
            return super().delete(mid)
    run.live(path, {"keenable": GapOnDelete()}, 0.02)
    m = json.load(open(os.path.join(path, "monitors.json")))
    assert "invalid" not in m and os.path.exists(os.path.join(path, "stats.json"))


def test_the_last_heartbeat_is_checked_at_the_end_before_cleanup(tmp_path, monkeypatch):
    path = fake_live(tmp_path, monkeypatch)

    def check(self):   # the URL answers until half a second after the end; cleanup takes longer
        end = json.load(open(os.path.join(path, "monitors.json")))["end"]
        return run.now() < dt.datetime.fromisoformat(end) + dt.timedelta(seconds=0.5)

    class SlowDelete(Fake):
        def delete(self, mid):
            time.sleep(1)
            return super().delete(mid)
    monkeypatch.setattr(FakeReceiver, "check", check)
    run.live(path, {"keenable": SlowDelete()}, 0.02)
    assert os.path.exists(os.path.join(path, "stats.json"))


def test_pages_never_fetched_are_counted_before_deletion(tmp_path, monkeypatch, capsys):
    path = fake_live(tmp_path, monkeypatch)

    class Behind(Fake):
        def unfetched(self):
            return {"m0": [(1, "1.50", 1, 3)]}
    run.live(path, {"keenable": Behind()}, 0.02)
    assert "keenable: 1 delivery pages never fetched, on 1 monitors" in capsys.readouterr().out
    assert "keenable m0: never fetched: [(1, '1.50', 1, 3)]" in open(os.path.join(path, "run.log")).read()


def test_a_listing_that_ends_without_a_cursor_returns_its_monitors(monkeypatch):
    pages = iter([{"data": [{"id": "a"}], "next": None}])
    monkeypatch.setattr(vendors, "call", lambda *a, **k: next(pages))
    out = vendors.listing(lambda t: "u", {}, lambda r: r["data"], lambda r, out: r["next"])
    assert [m["id"] for m in out] == ["a"]


def test_a_failed_last_listing_still_scores_the_run(tmp_path, monkeypatch):
    """before: one 429 on the last listing raised before finished_at, so a finished run could not be scored"""
    path = fake_live(tmp_path, monkeypatch)
    n = []

    class Blip(Fake):
        def monitors(self):
            n.append(1)
            if len(n) == 3:   # the first listing of the final delete_all
                raise RuntimeError("listing monitors failed: 429")
            return super().monitors()
    with pytest.raises(SystemExit):
        run.live(path, {"keenable": Blip()}, 0.02)
    assert "finished_at" in json.load(open(os.path.join(path, "monitors.json")))
    assert os.path.exists(os.path.join(path, "stats.json"))


def test_a_heartbeat_that_fails_oddly_is_a_lost_beat(monkeypatch):
    import http.client
    from needle_live_monitors import hooks

    def boom(*a, **k):
        raise http.client.BadStatusLine("x")
    monkeypatch.setattr(hooks.urllib.request, "urlopen", boom)
    hooks.post("http://127.0.0.1:9/")   # before: BadStatusLine escaped and killed the heartbeat thread


def test_an_answer_that_is_not_an_object_is_an_error(monkeypatch):
    from needle_live_monitors import net

    class R(io.BytesIO):
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False
    monkeypatch.setattr(net.urllib.request, "urlopen", lambda *a, **k: R(b"[1, 2]"))
    assert net.call("GET", "http://x/", {})["_error"] == "malformed"


def test_a_skipped_run_with_a_text_error_is_not_a_crash():
    assert vendors.Perplexity.no_credits({"status": "skipped", "error": "boom"}) is False
    assert vendors.Perplexity.no_credits({"status": "skipped", "error": {"skip_reason": "insufficient_credits"}})


def test_an_event_with_malformed_sources_is_still_a_page():
    rec = {"event_id": "e", "output": {"content": "c", "basis": ["x", {"citations": [7, {"url": "https://a.com", "excerpts": [1, "t"]}]}]}}
    p = judge.event_page("parallel", rec)
    assert p["url"] == "https://a.com" and "t" in p["text"]


