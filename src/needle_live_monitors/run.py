"""A live run, in three steps: open the webhook URL; run every service; judge and score.

Every service runs on its own, in parallel with the others: it creates its monitors in the run's shuffled order, reads them for
the run's length from its own last creation, reads them once more and deletes them. Judging runs alongside.

Monitors are deleted however a service or the run ends: normally, on a vendor failure, an error, Ctrl-C, SIGTERM,
SIGHUP or a webhook gap. After a hard kill, `needle-live-monitors delete <run>` does it."""
from concurrent.futures import ThreadPoolExecutor
import datetime as dt
import hashlib
import json
import os
import random
import signal
import subprocess
import threading
import time

from . import hooks, judge, stats

READ_RPS = 0.9       # monitor reads per second per service (Perplexity allows 1 at tier 0)
CREATE_WORKERS = 10  # monitors created at once per service; a vendor that rate-limits creation just waits
TRIES = 6            # tries per create or delete on a rate limit, a server error or a network error
REFUSALS = 10        # refused creates or reads in a row that leave a service out; fewer are logged and skipped
REFUSED_SHARE = 0.10   # a service with this share of its creates refused as a bad request makes the run invalid
STUCK_S = 15 * 60     # a monitor whose reads keep failing this long is reported on the terminal
STUCK_EVERY = 10 * 60   # how often each service reports its stuck monitors
LIMIT_EVERY = 10 * 60   # how often a service waiting out a rate limit says so on the terminal
TRIGGER_S = 5 * 60    # how long a manual run is retried on a rate limit before the create worker moves on
WRITTEN = ("failed", "cancelled", "partial", "skipped", "skipped_overlap", "skipped_no_credits")   # runs logged in full even with no pages
EMPTY = "empty_runs.jsonl"   # every other vendor run with no new pages, one short line each
STEPS = ("open the webhook URL", "run every service: create, record, read once more, delete", "judge and score")
LOCK = threading.RLock()


def now():
    return dt.datetime.now(dt.timezone.utc)


class Log:
    """Step lines and progress to the terminal and <run>/run.log, with the time since the run started."""

    def __init__(self, path):
        self.path, self.started = path, time.time()
        self.pages, self.seen = {}, {}   # distinct URLs per service, for progress; record ids per monitor

    def say(self, line, quiet=False):
        with LOCK, open(os.path.join(self.path, "run.log"), "a") as f:
            f.write(f"{now().isoformat()} {line}\n")
        if not quiet:
            try:
                print(line, flush=True)
            except OSError:   # the terminal closed: cleanup must go on
                pass

    def step(self, n, note=""):
        self.say(f"[{n}/{len(STEPS)}] {STEPS[n - 1]}" + (f": {note}" if note else "")
                 + f"   ({clock(time.time() - self.started)} since start)")


def clock(seconds):
    s = int(max(0, seconds))
    return f"{s // 3600}:{s // 60 % 60:02d}:{s % 60:02d}"


def save(path, obj):
    with LOCK:
        with open(path + ".tmp", "w") as f:
            json.dump(obj, f, indent=1)
        os.replace(path + ".tmp", path)


def update(path, change):
    """Read monitors.json, change(m), write it back: the one way every thread writes it."""
    mp = os.path.join(path, "monitors.json")
    with LOCK:
        m = json.load(open(mp))
        change(m)
        save(mp, m)
        return m


LIGHT = {"entity": 2, "topic": 1, "broad": 1}   # queries per use case in `light`


def light(queries, seed):
    """From every use case, LIGHT queries of each width, picked at random."""
    rng = random.Random(seed)
    cells = {}
    for q in sorted(queries, key=lambda q: q["query_id"]):
        cells.setdefault((q["use_case"], q["width"]), []).append(q)
    return [q for (u, w), qs in sorted(cells.items()) for q in rng.sample(qs, LIGHT[w])]


def sample(queries, n, seed):
    """A seeded random sample of n queries, in proportion by width (largest remainder), at random within each width."""
    by_w = {}
    for q in sorted(queries, key=lambda q: q["query_id"]):
        by_w.setdefault(q["width"], []).append(q)
    quota = {w: n * len(qs) / len(queries) for w, qs in by_w.items()}
    take = {w: int(v) for w, v in quota.items()}
    for w in sorted(quota, key=lambda w: (-(quota[w] - take[w]), w))[:n - sum(take.values())]:
        take[w] += 1
    rng = random.Random(seed)
    return [q for w in sorted(by_w) for q in rng.sample(by_w[w], take[w])]


def prepare(name, queries, services, minutes, runs_dir="runs", seed=None):
    """The run folder with its frozen queries, shuffled once: every service creates its monitors in this order."""
    path = os.path.join(runs_dir, now().strftime("%Y-%m-%dT%H%M%S") + f"-{name}-{minutes:g}min-{os.urandom(2).hex()}")
    os.makedirs(path)
    with open(os.path.join(path, "queries.jsonl"), "w") as f:
        f.writelines(json.dumps(q) + "\n" for q in random.sample(queries, len(queries)))
    try:
        revision = subprocess.run(["git", "-C", os.path.dirname(__file__), "rev-parse", "HEAD"], capture_output=True,
                                  text=True).stdout.strip() or None
    except OSError:
        revision = None
    save(os.path.join(path, "config.json"), {"set": name, "minutes": minutes, "services": services, "seed": seed,
                                             "revision": revision,
                                             "judge_model": judge.model(), "created_at": now().isoformat()})
    return path


def label(path, qid=""):
    """A monitor's name: unique to this run, so cleanup finds every monitor the run made and nothing else."""
    return f"needle-live-monitors {os.path.basename(os.path.normpath(path))} {qid}"


def key_fp(client):
    """A short fingerprint of a client's key: cleanup refuses another account's key. Kept in keys.json, a file the
    published run leaves out, never in monitors.json."""
    return hashlib.sha256(json.dumps(client.h, sort_keys=True).encode()).hexdigest()[:12]


def retry(fn):
    """fn() -> vendor answer; tried again on a rate limit, a server error or a network error."""
    for i in range(TRIES):
        r = fn() or {}
        e = r.get("_error")
        if e is None or not (e in (429, "net") or str(e).startswith("5")):
            return r
        time.sleep(min(2 ** i, 30))
    return r


# ---------- one service ----------

def wait(stop, seconds):
    """Sleep that a stop (Ctrl-C, a webhook gap) cuts short."""
    stop.wait(seconds)


def create(path, svc, c, queries, url, stop, log, end):
    """The service's monitors in the run's shuffled query order, the same for every service, CREATE_WORKERS at a time.
    A rate limit only waits, said every LIMIT_EVERY at most, and never past the run's end (`end`, a timestamp): a query
    not created by then is logged as skipped, and REFUSALS such queries leave the service out. A manual run is retried
    for TRIGGER_S at most, so creation goes on. A refused create skips that query and is logged; REFUSALS in a row
    leave the service out.
    REFUSED_SHARE of the queries refused as a bad request (400, 422), as when a setting is not accepted, stops the
    whole run as invalid: our configuration is wrong, and a comparison without the service would mean nothing. Ids go to monitors.json as they come."""
    refused, limit = [0, 0], max(1, -(-int(REFUSED_SHARE * 1000) * len(queries) // 1000))
    limited, late = [-LIMIT_EVERY], []   # when a rate limit of this service was last told; queries not created

    def going():
        return not stop.is_set() and time.time() < end and svc not in failures(path)

    def pause(seconds, limit_of=None):
        """Wait, never past the end; a rate limit of `limit_of` (create, manual run) is told every LIMIT_EVERY."""
        if limit_of and time.time() - limited[0] >= LIMIT_EVERY:
            limited[0] = time.time()
            log.say(f"    {svc}: {limit_of} rate-limited (429), waiting")
        wait(stop, max(0.0, min(seconds, end - time.time())))

    def make(q):
        name, tries = label(path, q["query_id"]), 0
        while going():
            mid, r = c.create(name, q["query"], url(svc, q["query_id"]))
            e = r.get("_error")
            if not mid and (e == "net" or str(e).startswith("5")):   # the create may have happened: look for it
                wait(stop, 5)
                mid = next((m for n, m in map(c.label_of, safe_list(c)) if n == name), None)
            if mid:
                refused[0] = 0
                update(path, lambda m: m["ids"][svc].__setitem__(q["query_id"], mid))
                t, give_up = {}, time.time() + TRIGGER_S
                while going():   # a manual run, for vendors with one; a rate limit waits TRIGGER_S at most
                    t = c.trigger(mid) or {}
                    if t.get("_error") != 429 or time.time() >= give_up:
                        break
                    pause(min(30, max(0.0, give_up - time.time())), "manual run")
                if t.get("_error"):
                    log.say(f"    {svc} {q['query_id']}: manual run refused ({t['_error']})")
                return
            tries += e != 429   # a rate limit is waited out, however long
            if e != 429 and (tries >= TRIES or not (e == "net" or str(e).startswith("5"))):
                log.say(f"    {svc} {q['query_id']}: create refused, query skipped: {str(r)[:160]}")
                refused[0] += 1
                refused[1] += e in (400, 422)   # our request was not accepted, such as an unknown setting
                if refused[1] >= limit:
                    reason = f"{svc}: {refused[1]} of {len(queries)} creates refused: {str(r)[:160]}"
                    update(path, lambda m: m.setdefault("invalid", reason))
                    log.say(f"RUN INVALID: {reason}; stopping the run")
                    stop.set()
                elif refused[0] >= REFUSALS:
                    fail(path, svc, f"{REFUSALS} creates refused in a row: {str(r)[:160]}", log)
                return
            if e == 429:
                pause(30, "create")
            else:
                pause(min(2 ** tries, 30))
        if time.time() >= end:
            late.append(q["query_id"])
            log.say(f"    {svc} {q['query_id']}: not created by the end, query skipped")

    with ThreadPoolExecutor(CREATE_WORKERS) as pool:
        list(pool.map(make, queries))
    if len(late) >= REFUSALS:
        fail(path, svc, f"{len(late)} of {len(queries)} queries not created by the end (429)", log)


def read(path, svc, c, ids, until, stop, log, urgent, once=False):
    """Read the service's monitors in turn at READ_RPS until `until`; first of all any monitor whose webhook said
    something new without its pages (`urgent`). New records go to the raw file with their query and monitor ids;
    runs with no pages go to EMPTY in short. once: one pass, failed reads tried again up to TRIES passes. A broken
    monitor, or an answer the client cannot handle, is logged and skipped. REFUSALS of our key or payment in a row,
    REFUSALS such answers in a row, or no credits, leave the service out. Every STUCK_EVERY, monitors whose reads have
    failed for over STUCK_S go to the terminal."""
    refused, crashed, todo, bad = 0, 0, dict(ids), {}   # bad: (monitor, record id) -> failed writes
    failing, told = {}, time.time()   # query id -> when its reads began to fail; when stuck monitors were last told
    for _ in range(TRIES if once else 10 ** 9):
        if not once:   # monitors still being created join the next pass
            ids = todo = dict(json.load(open(os.path.join(path, "monitors.json")))["ids"][svc])
            if not todo:
                wait(stop, 0.1)
        if stop.is_set() or svc in failures(path) or (not once and time.time() >= until) or (once and not todo):
            break
        failed, order = {}, list(todo.items())
        while order:
            if urgent and urgent[0] in ids:
                qid = urgent.pop(0)
                mid = ids[qid]
            else:
                if urgent:
                    urgent.pop(0)
                    continue
                qid, mid = order.pop(0)
            t = time.time()
            seen = log.seen.setdefault((svc, mid), set())
            try:
                new, err = c.read(mid, seen)
                crashed = 0
            except Exception as e:   # a malformed answer: a read error of this monitor
                new, err, crashed = [], repr(e)[:120], crashed + 1
                if crashed >= REFUSALS:
                    fail(path, svc, f"{REFUSALS} reads failed in a row: {err}", log)
            for rec in new:   # each on its own: one that cannot be written comes back on the next read
                ok = isinstance(rec, dict)
                rid = str(rec.get("id"))[:40] if ok else repr(rec)[:40]
                try:
                    urls = record(path, svc, c, qid, mid, rec)
                except Exception as e:   # a malformed record or a disk error
                    bad[(mid, rid)] = n = bad.get((mid, rid), 0) + 1
                    err = err or f"record {rid} not written: {repr(e)[:120]}"
                    if n < REFUSALS:
                        if ok:
                            c.written(mid, rec, False)
                        continue
                    log.say(f"    {svc} {qid}: record {rid} dropped after {n} failed writes")
                    urls = []
                if ok and "id" in rec:
                    seen.add(rec["id"])
                if ok:
                    c.written(mid, rec, True)
                log.pages.setdefault(svc, set()).update(urls)
                if ok and c.no_credits(rec):
                    fail(path, svc, f"no credits for {qid}", log)
            while getattr(c, "alerts", None):
                log.say(f"    {svc} {qid}: {c.alerts.pop(0)}")
            refused = refused + 1 if err in (401, 402, 403) else 0
            if refused >= REFUSALS:
                fail(path, svc, f"{REFUSALS} reads refused in a row ({err}): key, quota or payment", log)
            if err:
                failed[qid] = mid
                failing.setdefault(qid, t)
                log.say(f"    read error {svc} {qid}: {err}", quiet=True)
            else:
                failing.pop(qid, None)
            if time.time() - told >= STUCK_EVERY:
                told = time.time()
                stuck = [since for since in failing.values() if told - since > STUCK_S]
                if stuck:
                    log.say(f"    {svc}: reads of {len(stuck)} monitors failing for over {STUCK_S // 60} min, "
                            f"the oldest for {clock(told - min(stuck))}")
            if svc in failures(path):
                return False
            wait(stop, max(0.0, 1 / READ_RPS - (time.time() - t)))
            if stop.is_set() or (not once and time.time() >= until):
                break
        if once:
            todo = failed
            if todo:
                wait(stop, 10)
    return not todo


def record(path, svc, c, qid, mid, rec):
    """Write one record to the raw file, or in short to EMPTY when it has no new pages. Returns its page URLs."""
    urls = c.pages(rec)
    if urls or rec.get("status") in WRITTEN or str(rec["id"]).startswith("error"):
        judge.append(os.path.join(path, c.raw_file), {**rec, "query_id": qid, "monitor_id": mid})
    else:   # a run with no new pages: one short line, so the log of runs stays complete and small
        judge.append(os.path.join(path, EMPTY), {"service": svc, "query_id": qid, "monitor_id": mid,
                                                 "id": rec["id"], "status": rec.get("status"),
                                                 "seen_at": rec["seen_at"]})
    return urls


def service(path, svc, c, queries, end, url, log, stop, urgent):
    """One service from the common start to cleanup: create; read until the common end; read once more; delete.
    A slow creation only costs this service its own time. An error of this service, in creating or reading, leaves it
    out; the others go on. Creation has always ended before the service deletes its monitors."""
    maker = None
    try:
        start = time.time()

        def make_all():
            try:
                create(path, svc, c, queries, url, stop, log, end.timestamp())
            except Exception as e:   # a bug or an odd create answer
                return fail(path, svc, f"create error: {repr(e)[:200]}", log)
            n = len(json.load(open(os.path.join(path, "monitors.json")))["ids"][svc])
            log.say(f"    {svc}: {n} monitors in {clock(time.time() - start)}; recording until {end:%H:%M:%S} UTC")
        maker = threading.Thread(target=make_all, daemon=True)
        maker.start()   # each monitor is read from the moment it exists
        read(path, svc, c, {}, end.timestamp(), stop, log, urgent)
        maker.join()
        ids = json.load(open(os.path.join(path, "monitors.json")))["ids"][svc]
        if not stop.is_set() and svc not in failures(path):
            if not read(path, svc, c, ids, None, stop, log, [], once=True):
                log.say(f"    {svc}: some monitors could not be read after the end")
    except Exception as e:   # a bug or an odd answer in one service's client
        fail(path, svc, f"error: {repr(e)[:200]}", log)
    finally:
        if maker:
            maker.join()   # the service is out or the run stops, so creation ends: no id may land after deletion
        unfetched(svc, c, log)
        try:
            delete_all(path, {svc: c}, log)
        except SystemExit as e:
            log.say(f"    {svc}: CLEANUP INCOMPLETE: {e}")
            raise


def unfetched(svc, c, log):
    """Pages a client still had to fetch when its monitors go: counted on the terminal, listed in run.log."""
    left = c.unfetched()
    if left:
        log.say(f"    {svc}: {sum(map(len, left.values()))} delivery pages never fetched, on {len(left)} monitors")
        for mid, todo in left.items():
            log.say(f"    {svc} {mid}: never fetched: {todo}", quiet=True)


def failures(path):
    with LOCK:
        return json.load(open(os.path.join(path, "monitors.json")))["failures"]


def fail(path, svc, reason, log):
    """A vendor-side failure: the service is left out of this run's scores, and its monitors go at once. The first
    reason goes to the terminal."""
    first = []

    def change(m):
        if svc not in m["failures"]:
            m["failures"][svc] = reason
            first.append(reason)
    update(path, change)
    if first:
        log.say(f"SERVICE OUT: {svc}: {reason}")


def safe_list(client):
    try:
        return client.monitors()
    except RuntimeError:
        return []


def progress(path, clients, minutes, done, log, every=60):
    """Once a minute: time since start against the run's length, distinct pages read per service, webhooks."""
    while not done.wait(every):
        pages = ", ".join(f"{svc} {len(log.pages.get(svc, ()))}" for svc in clients)
        p = os.path.join(path, hooks.FILE)
        hooks_n = sum(1 for _ in open(p)) if os.path.exists(p) else 0
        share = max(0.0, min(1.0, (time.time() - log.started) / (minutes * 60)))
        log.say(f"    [{'#' * round(share * 20)}{'.' * (20 - round(share * 20))}] {clock(time.time() - log.started)} "
                f"of about {clock(minutes * 60)} | pages: {pages} | webhooks {hooks_n}")


def grouping_inputs(run, judged):
    """The judged pages that take part in the updates, and when each first arrived."""
    dels = judge.deliveries(run)
    eligible = {(qid, cn) for _, qid, cn in dels}   # a left-out service's pages take no part in the updates
    judged = {k: j for k, j in judged.items() if k in eligible}
    arrived = {}
    for (_, qid, cn), d in dels.items():
        arrived[(qid, cn)] = min(d["arrived_at"], arrived.get((qid, cn), d["arrived_at"]))
    return dels, judged, arrived


def judging(path, stop):
    """Judge pages as they arrive, so each page is fetched close to its delivery."""
    while not stop.wait(60):
        try:
            judge.judge_all(judge.Run(path), stop=stop)
        except BaseException as e:   # SystemExit included: logged, tried again next minute
            Log(path).say(f"    judging error, retrying in a minute: {repr(e)[:200]}", quiet=True)


def delete_all(path, clients, log=None):
    """Delete every monitor of this run: the recorded ids, then any listed monitor named for this run (a create whose
    answer was lost). Then list again: none may be left. Only with the keys that created them."""
    mons = json.load(open(os.path.join(path, "monitors.json")))
    fps = json.load(open(os.path.join(path, "keys.json")))
    left = []
    for svc, c in clients.items():
        if fps.get(svc) != key_fp(c):
            left.append(f"{svc}: not the key that created the monitors")
            continue
        ids = set(mons["ids"][svc].values())
        try:
            ids |= {mid for name, mid in map(c.label_of, c.monitors()) if (name or "").startswith(label(path))}
        except RuntimeError as e:
            left.append(f"{svc}: {e}")
        for mid in sorted(ids):
            r = retry(lambda: c.delete(mid))
            if r.get("_error") not in (None, 404):
                left.append(f"{svc} {mid}: delete failed ({r.get('_error')})")
        try:
            left += [f"{svc} {mid}: still listed" for name, mid in map(c.label_of, c.monitors())
                     if (name or "").startswith(label(path))]
        except RuntimeError as e:
            left.append(f"{svc}: {e}")
    if log and not left:
        log.say(f"    {', '.join(clients)}: {sum(len(mons['ids'].get(s, {})) for s in clients)} monitors deleted, none listed")
    if left:
        raise SystemExit(f"monitors not deleted: {left[:5]}; run `needle-live-monitors delete {path}` again")


def live(path, clients, minutes):
    log = Log(path)
    stop, gap, done = threading.Event(), [], threading.Event()
    queries = judge.read_jsonl(os.path.join(path, "queries.jsonl"))
    save(os.path.join(path, "keys.json"), {s: key_fp(c) for s, c in clients.items()})
    save(os.path.join(path, "monitors.json"), {"ids": {s: {} for s in clients}, "failures": {}})
    urgent = {s: [] for s in clients}   # monitors whose webhook said something new without its pages

    def on_ping(svc, qid):
        if svc in urgent and qid not in urgent[svc]:
            urgent[svc].append(qid)

    closed, end = threading.Event(), None   # the window has ended: a webhook gap after it no longer matters

    def on_gap(reason):
        if closed.is_set() or (end and now() >= end):
            return log.say(f"    webhook gap after the window, not counted: {reason}", quiet=True)
        invalidate(reason)

    def invalidate(reason):
        gap.append(reason)
        stop.set()
        update(path, lambda m: m.update(invalid=reason))   # at once: a run killed in cleanup stays invalid
        log.say(f"WEBHOOK GAP: {reason}; stopping the run")

    signals = (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)
    previous = {s: signal.signal(s, signal.default_int_handler) for s in signals}
    errors = []
    try:
        log.step(1, "webhooks: NEEDLE_WEBHOOK_BASE if set, else a Cloudflare Quick Tunnel (1-2 minutes to answer)")
        receiver = hooks.Receiver(path, on_gap, on_ping)
        log.say(f"    webhooks at {receiver.base}/hook/<service>/<query_id>/<secret>")
        start = now()
        end = start + dt.timedelta(minutes=minutes)
        update(path, lambda m: m.update(start=start.isoformat(), end=end.isoformat()))
        log.step(2, f"{len(queries)} queries x {len(clients)} services, each on its own, from {start:%H:%M:%S} to "
                    f"{end:%H:%M:%S} UTC for all; judging runs alongside")
        def close_window():
            """At the end: a last heartbeat proves the URL worked to the end; later gaps no longer count."""
            if not gap and not stop.is_set() and not any(receiver.check() for _ in range(hooks.LOST_BEATS)):
                invalidate("the last heartbeat did not come back")
            closed.set()
        closer = threading.Timer(max(0.0, (end - now()).total_seconds()), close_window)
        closer.daemon = True
        closer.start()
        judge_thread = threading.Thread(target=judging, args=(path, stop), daemon=True)
        judge_thread.start()
        threading.Thread(target=progress, args=(path, clients, minutes, done, log), daemon=True).start()
        pool = ThreadPoolExecutor(len(clients))
        futures = [pool.submit(service, path, svc, c, queries, end, receiver.url, log, stop, urgent[svc])
                   for svc, c in clients.items()]
        try:
            for f in futures:
                try:
                    f.result()
                except (Exception, SystemExit) as e:   # a cleanup that did not finish
                    errors.append(e)
        except BaseException:   # Ctrl-C or a signal: every service stops now, then cleans up
            stop.set()
            raise
        finally:
            pool.shutdown(wait=True)
        done.set()
        closer.cancel()
        closer.join()   # every service left before the end: the window closes now
        if not closed.is_set():
            close_window()
    finally:
        stop.set()
        if "closer" in locals():
            closer.cancel()
        for s in signals:   # a second Ctrl-C must not cut the cleanup short
            signal.signal(s, signal.SIG_IGN)
        try:
            if "receiver" in locals():
                receiver.stop()
            if "judge_thread" in locals():
                judge_thread.join()   # one judging pass at a time
            try:
                delete_all(path, clients, log)   # every service once more: nothing of this run may stay
            except SystemExit as e:   # a failed last listing must not cost the scores: reported last
                errors.append(e)
        finally:
            for s, h in previous.items():
                signal.signal(s, h)
    if gap:
        raise SystemExit(f"RUN INVALID: webhook gap ({gap[0]}). Start a new run.")
    invalid = json.load(open(os.path.join(path, "monitors.json"))).get("invalid")
    if invalid:
        raise SystemExit(f"RUN INVALID: {invalid}. Start a new run.")
    update(path, lambda m: m.update(finished_at=now().isoformat()))
    log.step(3, "the pages left to judge, then the updates and the scores")
    score(path)
    if errors:
        raise errors[0]   # a cleanup left monitors behind: scored anyway, reported last


def scoring_progress(log, done, every=30):
    """Every 30 s while scoring: the pages left to judge, then the queries whose updates are grouped."""
    while not done.wait(every):
        p = judge.PROGRESS
        if p["phase"] == "judging":
            share, text = p["judged"] / max(1, p["pages"]), f"judging: {p['judged']} of {p['pages']} pages"
        elif p["phase"] == "news":
            share = p["grouped"] / max(1, p["queries"])
            text = f"updates: {p['grouped']} of {p['queries']} queries grouped, {p['calls']} judge calls"
        else:
            continue
        log.say(f"    [{'#' * round(share * 20)}{'.' * (20 - round(share * 20))}] {text}")


def score(path, offline=False, reps=10000):
    run = judge.Run(path)
    if not run.finished:
        raise SystemExit(f"{path}: the run did not finish; it cannot be scored")
    done = threading.Event()
    judge.PROGRESS.update(phase="")
    threading.Thread(target=scoring_progress, args=(Log(path), done), daemon=True).start()
    try:
        return scored(path, run, offline, reps)
    finally:
        done.set()


def scored(path, run, offline, reps):
    pages, judged = judge.judge_all(run, offline=offline, retry_failed=not offline)
    dels, judged, arrived = grouping_inputs(run, judged)
    news_of = judge.group_news(run, judged, pages, offline, arrived)
    rows = stats.rows(run, dels, judged, pages, news_of)
    failed = sum(r["status"] == "judge_failed" for r in rows)
    if failed:
        raise SystemExit(f"{failed} pages have no verdict (judge errors in judged.jsonl); run rescore again")
    stats.write(run, rows, reps)
    cost = sum(j.get("cost_usd") or 0 for j in judged.values())
    print(f"judge spend for prompt {judge.prompt_hash()}: ${cost:.2f}")
