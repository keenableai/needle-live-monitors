"""One client per service: create a monitor (with our webhook), trigger, read its new records, list, delete.
Each monitor runs with the most results and the shortest schedule its public API allows. Records are logged as the
vendor returns them, plus our own `seen_at`; vendor timestamps in them are never used as arrival times."""
import datetime as dt
import hashlib
import json
import time
import urllib.parse

from .net import call, key


def canon(url):
    """The URL without scheme, leading www., fragment, trailing slash and tracking parameters; lower-case host."""
    try:
        p = urllib.parse.urlsplit(url.strip())
    except ValueError:   # a malformed URL stays as it is
        return url.strip()
    q = "&".join(x for x in p.query.split("&")
                 if x and not x.lower().startswith("utm_") and x.split("=")[0].lower() not in ("fbclid", "gclid"))
    return f"{p.netloc.lower().removeprefix('www.')}{p.path.rstrip('/')}" + (f"?{q}" if q else "")


def now():
    return dt.datetime.now(dt.timezone.utc).isoformat()


def stamp(records):
    """Our read time on each record; it overrides any vendor field of the same name."""
    at = now()
    return [{**r, "seen_at": at} for r in records]


def obj(x):
    """x if it is a JSON object, else an empty one: a malformed vendor answer reads as empty."""
    return x if isinstance(x, dict) else {}


def urls(items, field="url"):
    """The non-empty string `field` of every object in a list; anything else is a malformed answer and is dropped."""
    if not isinstance(items, list):
        return []
    return [x[field] for x in items if isinstance(x, dict) and isinstance(x.get(field), str) and x[field].strip()]


def history(page_at, seen, field="id"):
    """Read a newest-first history back to the first known record. page_at(token) -> (records, next token, error).
    Returns (new records oldest first, error); on an error nothing is returned and the next read starts again.
    A next token already used ends the read with what it has and an error."""
    new, token, used = [], None, set()
    while True:
        for wait in (2, 4, 8, 0):   # rate limited between pages: wait and ask again
            recs, nxt, err = page_at(token)
            if err != 429 or not wait:
                break
            time.sleep(wait)
        if err:
            return [], err
        new += stamp([x for x in recs if x.get(field) not in seen])   # our time: when this page of history arrived
        if not recs or not nxt or any(x.get(field) in seen for x in recs):
            return list(reversed(new)), None
        if nxt in used or nxt == token:   # nothing returned: the next read starts again from the newest page
            return [], f"history repeats its cursor {str(nxt)[:40]}"
        used.add(token)
        token = nxt


def listing(url_of, h, items, nxt):
    """Every monitor of a paged list endpoint. url_of(token), items(response), nxt(response, items so far)."""
    out, token, used = [], None, set()
    while True:
        r = call("GET", url_of(token), h)
        if r.get("_error"):
            raise RuntimeError(f"listing monitors failed: {r.get('_error')}")
        out += items(r)
        used.add(token)
        token = nxt(r, out)
        if not token:
            return out
        if token in used:
            raise RuntimeError(f"listing monitors repeats its cursor {str(token)[:40]}")


def read_runs(client, mid, seen, page):
    """Finished runs not seen yet, each with our time of the response that first showed it finished. An unfinished
    run waits in client.pending and is fetched by id on later reads, so it never blocks newer runs."""
    pending = client.pending.setdefault(mid, set())
    runs, err = history(page, seen | pending)
    listed = {x["id"]: x for x in runs}
    out = []
    for rid in sorted(pending) + list(listed):
        x = listed.get(rid)
        if x is None or not client.done(x) or client.list_omits_output:
            x = call("GET", f"{client.BASE}/{mid}/runs/{rid}", client.h)
            if x.get("_error"):
                err = err or f"run read {x['_error']}"
                pending.add(rid)
                continue
            x = stamp([x])[0]
        if client.done(x):
            pending.discard(rid)
            out.append(x)
        else:
            pending.add(rid)
    return out, err


class Monitor:
    max_active = None   # documented active-monitor limit per account, if any
    event_sources = False   # True: a record is one event citing its pages as sources

    def trigger(self, mid):
        return None   # no manual run

    def written(self, mid, rec, ok):
        """The runner wrote this record to disk (ok) or could not: a client that keeps a read position holds it."""

    def unfetched(self):
        """{monitor id: [what is still to fetch]} at shutdown; nothing for most clients."""
        return {}

    @staticmethod
    def label_of(m):
        """(name, id) of a listed monitor."""
        return m.get("name"), m.get("id")

    @staticmethod
    def from_hook(data):
        """The record a webhook's `data` carries, in the shape a read returns."""
        return data

    @staticmethod
    def no_credits(rec):
        """The record says the account cannot run: no credits or a refused key."""
        return False

    def active(self):
        return len(self.monitors())


class Keenable(Monitor):
    """Keenable API v2: one monitor per query, `max_results: null` (every result), updates deduplicated; each delivery
    carries its results (`matches` in records from before the 8 Dec rename)."""
    name, raw_file, max_active = "keenable", "keenable.jsonl", 100
    BASE = "https://api.keenable.ai/v2/monitors"
    MORE_TRIES = 10   # failed reads of one delivery continuation before it is dropped

    def __init__(self):
        self.h = {"X-API-Key": key("KEENABLE_API_KEY")}
        self.after, self.pending = {}, {}   # pending: monitor -> continuations of deliveries still to fetch
        self.held, self.cursors = {}, {}   # a delivery of this read not written; (monitor, delivery) -> cursors read
        self.alerts = []   # lines the run log must show loudly, once each

    def create(self, label, query, hook):
        r = call("POST", self.BASE, self.h, {"name": label, "search": {"query": query}, "max_results": None,
                                             "deduplicate": True, "webhook": {"url": hook}})
        return r.get("id"), r

    def monitors(self):
        return listing(lambda c: f"{self.BASE}?limit=100" + (f"&cursor={c}" if c else ""), self.h,
                       lambda r: r.get("data") or [], lambda r, _: r.get("has_more") and r.get("next_cursor"))

    def delete(self, mid):
        return call("DELETE", f"{self.BASE}/{mid}", self.h)

    @staticmethod
    def pages(rec):
        rec = obj(rec)
        return urls(rec.get("results") or rec.get("matches"))

    @staticmethod
    def from_hook(data):
        return obj(data.get("delivery"))

    def more(self, mid, did, cursor, part):
        """One continuation page of a delivery, tried with short backoff on a rate limit, a server or a network error;
        any other refusal (a bad cursor, a gone delivery) at once. It becomes a record of its own, timed when it
        arrived: its URLs reach us only then. Its body is `results`, as on a delivery. (record, next cursor, error)."""
        for wait in (1, 2, 4, 0):
            r = call("GET", f"{self.BASE}/{mid}/deliveries/{did}?cursor={cursor}", self.h)
            e = r.get("_error")
            if not e:
                return stamp([{"id": f"{did}#{part}", "delivery": did, "part": part, "cursor": cursor,
                               "results": r.get("results") or []}])[0], r.get("next_cursor"), None
            if not (e in (429, "net") or str(e).startswith("5")):
                break
            time.sleep(wait)
        return None, cursor, r["_error"]

    def read(self, mid, seen):
        """New deliveries, oldest first: ids ascend, so each read resumes after the last delivery written to disk
        (see written). A delivery shows its first results; the rest come page by page, each page timed on arrival.
        A continuation that keeps failing waits for the next read; nothing else waits for it. After MORE_TRIES failed
        reads, or when a page repeats a cursor, it is dropped, with a line in `alerts` for the run log. An exception
        leaves the read position and the continuations as they were."""
        new, err, keep, read_now = [], None, [], {}
        todo = list(self.pending.get(mid, []))
        self.held[mid], after, fresh = False, self.after.get(mid, "0"), False
        used = {after}
        while True:
            r = call("GET", f"{self.BASE}/{mid}/deliveries?limit=100&after={after}", self.h)
            if r.get("_error"):
                err = r["_error"]
                break
            page = stamp(r.get("data") or [])
            if page and page[-1]["id"] in used:   # no progress: the list repeats itself
                self.alerts.append(f"the delivery list repeats after={after}; this read stopped there")
                break
            for d in page:
                if d["id"] in seen:   # written on an earlier read
                    if not fresh:
                        self.after[mid] = d["id"]
                    continue
                fresh = True
                new.append(d)
                if d.get("next_cursor"):
                    todo.append((d["id"], d["next_cursor"], 1, 0))
            if not page or not r.get("has_more"):
                break
            after = page[-1]["id"]
            used.add(after)
        while todo:
            did, cursor, part, fails = todo.pop(0)
            rec, nxt, e = self.more(mid, did, cursor, part)
            if e:
                err = err or e
                if fails + 1 >= self.MORE_TRIES:
                    self.alerts.append(f"delivery {did} page {part} dropped after {self.MORE_TRIES} failed reads ({e})")
                else:
                    keep.append((did, cursor, part, fails + 1))
                continue
            done = read_now.setdefault(did, set(self.cursors.get((mid, did), ())))
            done.add(cursor)
            if rec["id"] not in seen:
                new.append(rec)
            if nxt in done:
                self.alerts.append(f"delivery {did} page {part} repeats cursor {str(nxt)[:40]}; later pages dropped")
            elif nxt:
                todo.append((did, nxt, part + 1, 0))
        for did, done in read_now.items():
            self.cursors[(mid, did)] = done
        self.pending[mid] = keep
        return new, err

    def written(self, mid, rec, ok):
        """A delivery written moves the read position past it, unless one before it in this read was not written.
        A continuation page not written is fetched again on the next read."""
        if "part" in rec:
            if not ok:
                self.cursors.pop((mid, rec["delivery"]), None)
                self.pending.setdefault(mid, []).append((rec["delivery"], rec["cursor"], rec["part"], 0))
        elif not ok:
            self.held[mid] = True
        elif not self.held.get(mid):
            self.after[mid] = rec["id"]

    def unfetched(self):
        return {mid: todo for mid, todo in self.pending.items() if todo}


class Exa(Monitor):
    """Search monitor: numResults 100, every hour (the shortest), one manual run at the start. A completed run's
    `output.results` are its new pages."""
    name, raw_file = "exa", "exa_runs.jsonl"
    BASE = "https://api.exa.ai/monitors"

    def __init__(self):
        self.h = {"x-api-key": key("EXA_API_KEY")}
        self.pending = {}

    def create(self, label, query, hook):
        r = call("POST", self.BASE, self.h, {
            "name": label, "search": {"query": query, "numResults": 100}, "trigger": {"type": "interval", "period": "1h"},
            "webhook": {"url": hook, "events": ["monitor.run.completed"]}})
        return r.get("id"), r

    def trigger(self, mid):
        return call("POST", f"{self.BASE}/{mid}/trigger", self.h)

    def monitors(self):
        return listing(lambda c: f"{self.BASE}?limit=100" + (f"&cursor={c}" if c else ""), self.h,
                       lambda r: r.get("data") or [], lambda r, _: r.get("hasMore") and r.get("nextCursor"))

    def delete(self, mid):
        return call("DELETE", f"{self.BASE}/{mid}", self.h)

    @staticmethod
    def pages(rec):
        if obj(rec).get("status") != "completed":
            return []
        return urls(obj(rec.get("output")).get("results"))

    def read(self, mid, seen):
        def page(cursor):
            r = call("GET", f"{self.BASE}/{mid}/runs?limit=100" + (f"&cursor={cursor}" if cursor else ""), self.h)
            return r.get("data") or [], r.get("hasMore") and r.get("nextCursor"), r.get("_error")
        return read_runs(self, mid, seen, page)

    list_omits_output = False

    @staticmethod
    def done(x):
        return x.get("status") in ("completed", "failed", "cancelled")

    @staticmethod
    def no_credits(rec):
        return rec.get("failReason") in ("insufficient_credits", "api_key_invalid")


class Perplexity(Monitor):
    """Search monitor: max_results 20 (the maximum), every minute (the shortest), goal = the query (its relevance
    check). A finished run's `changes` are its new pages."""
    name, raw_file, max_active = "perplexity", "perplexity_runs.jsonl", 100
    BASE = "https://api.perplexity.ai/v1/monitors"

    def __init__(self):
        self.h = {"Authorization": f"Bearer {key('PERPLEXITY_API_KEY')}"}
        self.pending = {}

    def create(self, label, query, hook):
        r = call("POST", self.BASE, self.h, {
            "name": label[:256], "goal": query, "schedule": {"type": "interval", "interval": "1m"},
            "targets": [{"type": "search", "query": query, "max_results": 20}],
            "webhook": {"url": hook, "events": ["monitor.changes.detected"]}})
        return r.get("id"), r

    def monitors(self):
        return listing(lambda a: f"{self.BASE}?limit=100" + (f"&after={a}" if a else ""), self.h,
                       lambda r: r.get("data") or [], lambda r, out: r.get("has_more") and out and out[-1]["id"])

    def delete(self, mid):
        return call("DELETE", f"{self.BASE}/{mid}", self.h)

    @staticmethod
    def pages(rec):
        return urls(obj(rec).get("changes"))

    @staticmethod
    def from_hook(data):
        return obj(data.get("run"))

    def read(self, mid, seen):
        def page(after):
            r = call("GET", f"{self.BASE}/{mid}/runs?limit=100" + (f"&after={after}" if after else ""), self.h)
            d = r.get("data") or []
            return d, r.get("has_more") and d and d[-1]["id"], r.get("_error")
        return read_runs(self, mid, seen, page)

    list_omits_output = False

    @staticmethod
    def done(x):
        return x.get("status") in ("succeeded", "failed", "skipped")

    @staticmethod
    def no_credits(rec):
        return rec.get("status") == "skipped" and obj(rec.get("error")).get("skip_reason") == "insufficient_credits"


class Parallel(Monitor):
    """Event-stream monitor: processor core, every hour (the shortest). Each event's cited sources are its pages;
    its webhook carries only the event group id."""
    name, raw_file = "parallel", "parallel_events.jsonl"
    event_sources = True
    BASE = "https://api.parallel.ai/v1/monitors"

    def __init__(self):
        self.h = {"x-api-key": key("PARALLEL_API_KEY")}

    def create(self, label, query, hook):
        r = call("POST", self.BASE, self.h, {"type": "event_stream", "frequency": "1h", "processor": "core",
                                              "settings": {"query": query, "include_backfill": True},
                                              "webhook": {"url": hook, "event_types": ["monitor.event.detected"]},
                                              "metadata": {"name": label[-512:]}})
        return r.get("monitor_id"), r

    def monitors(self):
        return listing(lambda c: f"{self.BASE}?limit=1000&status=active" + (f"&cursor={c}" if c else ""), self.h,
                       lambda r: r.get("monitors") or r.get("data") or [], lambda r, _: r.get("next_cursor"))

    @staticmethod
    def label_of(m):
        return (m.get("metadata") or {}).get("name"), m.get("monitor_id")

    def delete(self, mid):
        return call("POST", f"{self.BASE}/{mid}/cancel", self.h)   # the API has no DELETE; cancel is final

    @staticmethod
    def pages(rec):
        out, basis = [], obj(obj(rec).get("output")).get("basis")
        for b in basis if isinstance(basis, list) else []:
            for u in urls(obj(b).get("citations")):
                if u not in out:
                    out.append(u)
        return out

    def read(self, mid, seen):
        def page(cursor):
            r = call("GET", f"{self.BASE}/{mid}/events?limit=100" + (f"&cursor={cursor}" if cursor else ""), self.h)
            return r.get("events") or [], r.get("next_cursor"), r.get("_error")
        new, err = history(page, seen, field="event_id")
        # quota, payment or run errors have no event id and no pages: keyed by their content, logged once
        out = [{**e, "id": e.get("event_id") or "error " + hashlib.sha1(json.dumps(
            {k: v for k, v in e.items() if k != "seen_at"}, sort_keys=True).encode()).hexdigest()[:12]} for e in new]
        out = [e for e in out if e["id"] not in seen]
        failed = [e for e in out if not e.get("event_id")]
        return out, err or (f"vendor error event: {str(failed[0])[:100]}" if failed else None)


class Firecrawl(Monitor):
    """Web-scale search monitor: maxResults 50 (the maximum), every 5 minutes (the shortest), goal = the query with AI
    judging enabled and one manual run at the start. A check's `pages` with `status == "new"` are its new pages."""
    name, raw_file = "firecrawl", "firecrawl_checks.jsonl"
    BASE = "https://api.firecrawl.dev/v2/monitor"

    def __init__(self):
        self.h = {"Authorization": f"Bearer {key('FIRECRAWL_API_KEY')}"}
        self.pending = {}

    def create(self, label, query, hook):
        r = call("POST", self.BASE, self.h, {
            "name": label[:256],
            "schedule": {"cron": "*/5 * * * *", "timezone": "UTC"},
            "goal": query[:2000],
            "judgeEnabled": True,
            "targets": [{"type": "search", "queries": [query[:256]], "searchWindow": "24h", "maxResults": 50}],
            "webhook": {"url": hook, "events": ["monitor.page"]},
        })
        return obj(r.get("data")).get("id"), r

    def trigger(self, mid):
        return call("POST", f"{self.BASE}/{mid}/run", self.h)

    def monitors(self):
        out = listing(
            lambda off: f"{self.BASE}?limit=100" + (f"&offset={off}" if off else ""),
            self.h,
            lambda r: r.get("data") or [],
            lambda r, items: len(items) if len(r.get("data") or []) == 100 else None,
        )
        return [m for m in out if isinstance(m, dict) and m.get("status") != "deleted"]

    def active(self):
        return sum(1 for m in self.monitors() if m.get("status") == "active")

    def delete(self, mid):
        return call("DELETE", f"{self.BASE}/{mid}", self.h)

    @staticmethod
    def pages(rec):
        items = obj(rec).get("pages")
        if not isinstance(items, list):
            return []
        return urls([p for p in items if isinstance(p, dict) and p.get("status") == "new"])

    @staticmethod
    def from_hook(data):
        if isinstance(data, list):
            cid = next((p.get("checkId") for p in data if isinstance(p, dict) and p.get("checkId")), None)
            return {"id": cid, "pages": data}
        return {}

    def _fetch_check(self, mid, cid):
        url = f"{self.BASE}/{mid}/checks/{cid}?status=new&limit=100"
        check, pages, used = None, [], set()
        while url:
            if url in used:
                return None, f"check pages repeat url {url[:60]}"
            used.add(url)
            r = None
            for wait in (2, 4, 8, 0):
                r = call("GET", url, self.h)
                if r.get("_error") != 429 or not wait:
                    break
                time.sleep(wait)
            if r.get("_error"):
                return None, f"check read {r['_error']}"
            data = obj(r.get("data"))
            if not data:
                return None, "check read malformed"
            if check is None:
                check = {k: v for k, v in data.items() if k not in ("pages", "next")}
            pages += [p for p in (data.get("pages") or []) if isinstance(p, dict)]
            url = data.get("next") or r.get("next")
        check["pages"] = pages
        return stamp([check])[0], None

    def read(self, mid, seen):
        def page(off):
            offset = off or 0
            r = call("GET", f"{self.BASE}/{mid}/checks?limit=100&offset={offset}", self.h)
            recs = r.get("data") or []
            nxt = (offset + len(recs)) if len(recs) == 100 else None
            return recs, nxt, r.get("_error")

        pending = self.pending.setdefault(mid, set())
        checks, err = history(page, seen | pending)
        listed = {x["id"]: x for x in checks if x.get("id")}
        out = []
        for cid in sorted(pending) + list(listed):
            x = listed.get(cid)
            if x is None or not self.done(x):
                x, cerr = self._fetch_check(mid, cid)
                if cerr:
                    err = err or cerr
                    pending.add(cid)
                    continue
            elif x.get("status") in ("completed", "partial") and obj(x.get("summary")).get("new", 1) > 0:
                x, cerr = self._fetch_check(mid, cid)
                if cerr:
                    err = err or cerr
                    pending.add(cid)
                    continue
            if self.done(x):
                pending.discard(cid)
                out.append(x)
            else:
                pending.add(cid)
        return out, err

    @staticmethod
    def done(x):
        return x.get("status") in ("completed", "failed", "partial", "skipped_overlap", "skipped_no_credits")

    @staticmethod
    def no_credits(rec):
        return rec.get("status") == "skipped_no_credits"


SERVICES = {"keenable": Keenable, "exa": Exa, "perplexity": Perplexity, "parallel": Parallel, "firecrawl": Firecrawl}
