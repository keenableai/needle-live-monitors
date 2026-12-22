"""Deliveries, page facts, relevance judgements and updates of a run. Everything is cached in the run folder, so a
rescore repeats nothing that is done.

<run>/pages.jsonl    one line per canonical URL: title, text and publication time from our own fetch of the page
<run>/judged.jsonl   one line per (query, canonical URL) and prompt hash: the judge's verdict, blind to the service
<run>/stories.jsonl  one line per query and set of relevant pages: the judge's grouping of them into updates
<run>/embeddings.jsonl  one line per relevant page: its embedding, for update grouping"""
import base64
import gzip
import hashlib
import html
import ipaddress
import json
import os
import re
import socket
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor

import numpy as np

from . import dates, hooks
from .net import key
from .vendors import SERVICES, canon

TEXT_CHARS = 6000    # page text the judge reads, the same cap for every service
EFFORT = "medium"    # judge reasoning effort
TRIES = 3            # tries of a page fetch or a judge call before it counts as failed
ACCOUNT_ERRORS = ("HTTP Error 401", "HTTP Error 402")   # a key or billing problem: stop, fix, rescore
BUSY_WAITS = 12      # waits on a rate limit or a busy server, up to 60 s each, before a call counts as failed


def busy(e):
    """A rate limit or a busy server: the call is waited out, never counted as a failed try."""
    return isinstance(e, urllib.error.HTTPError) and e.code in (429, 500, 502, 503, 504, 529)


def pause(tries, waits, e):
    """After a failed call: (tries, waits) to go on with, or None when the call has failed. Sleeps before the next try."""
    if busy(e) and waits < BUSY_WAITS:
        time.sleep(min(60, 2 ** (waits + 1)))
        return tries, waits + 1
    if tries + 1 >= TRIES:
        return None
    time.sleep(2 ** tries)
    return tries + 1, waits
HEADERS = {   # what a desktop browser sends: some sites refuse a request without them
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) "
                  "Chrome/131.0.0.0 Safari/537.36",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9", "Upgrade-Insecure-Requests": "1", "Sec-Fetch-Dest": "document",
    "Sec-Fetch-Mode": "navigate", "Sec-Fetch-Site": "none", "Sec-Fetch-User": "?1"}
LOCK = threading.Lock()
PROGRESS = {"phase": "", "pages": 0, "judged": 0, "queries": 0, "grouped": 0, "calls": 0, "unsure": 0}   # read by the scoring progress line


def tick(field, n=1):
    with LOCK:
        PROGRESS[field] += n

RULE = """A document is RIGHT only if both of these hold:
1. Topic: its main subject is what the monitor query asks for. The main subject is what the
   headline and lead are about; a qualifying detail mentioned as context, background or in passing does not make the
   page right. It must report the kind of news the query names (the outcome, impact or action they ask for), about the
   entity, place or actor the query names, not related news about the same subject or a neighbouring one. Commentary,
   speculation, analysis or a preview is not a report of the event.
   When the query names alternative events, any one qualifies if it meets the query's stated conditions.
   Read the query as the person who set it would: a page that reports the kind of event asked for qualifies even if
   it uses other words. Qualifiers of size, importance or reach describe the kind of news wanted; the page need not
   prove them, but reject it if it shows the event is plainly below that level. Reject an event of a different kind,
   or one outside a scope the query states. A follow-up counts when its headline or lead reports where the event
   stands now or a new fact about it, such as still halted, reopened or a revised toll; reactions and recaps do not.
2. Page: it is a news item, post or announcement in its own right. Not: evergreen or reference pages; indexes,
   dashboards and trackers kept up over time (a single dated incident or advisory post on its own page is a news
   item); listing, tag or category pages, unless their newest entry is itself a new item that passes rule 1; roundups
   or digests that gather several separate stories; re-posted old articles or videos. A page about one development is
   not a roundup, even when it reports several facts of it or cites other outlets' coverage."""

PROMPT = """You judge one document found by a live news monitor. Rate how well it meets the monitor's need on the Google
"Needs Met" scale: 4 fully meets, 3 highly meets, 2 moderately, 1 slightly, 0 fails to meet.
{rule}
The verdict follows from the rules: RIGHT exactly when rules 1 and 2 both hold. Decide each rule from your own reason,
then rate: 3 or 4 when both hold, 0 to 2 when either fails. Judge relevance only; the page's publish time is used
separately.

Monitor query: {query}
Title: {title}
URL: {url}
Publish time in the page metadata: {meta_time}
Page text:
{text}

Also report earliest_date: the earliest date the page gives for its own first publication or recording (not dates of
earlier events it mentions), YYYY-MM-DD, or null.
Reply with JSON only, with the fields in this order:
{{"reason": "what the page is about and whether it is what the query asks for",
  "topic_ok": true or false (rule 1), "page_ok": true or false (rule 2),
  "rating": 0-4, "earliest_date": "YYYY-MM-DD" or null}}"""

RECHECK = """

Check before you answer: topic_ok and page_ok must say what your reason says, and the rating must be 3 or 4 exactly
when both are true."""

NEWS_PROMPT = """Below are pairs of web pages a live news monitor found relevant to one standing query. For each pair,
say whether both pages report the same news item. One news item is one specific development: the same announcement,
decision, incident, statement or data release. Pages about it from different outlets, rewritten in other words, or adding
background, quotes or context to it are the same news item. A new development is a new news item: a later action or
decision, a new statement or reaction that is itself news, a consequence, a new figure such as a higher death toll. An
ongoing saga is several news items. A later step is its own news item even when the pages share the subject: an arrest
after an attack, a case opened after a discovery, a reply after a backlash, the next day's market move. Pages that report
the same decision or event with different figures, details, or another name for the same party are one news item.

Monitor query: {query}

Pairs (number, then page A and page B: title | start of text):
{pairs}

Reply with JSON only: {{"same": [<numbers of the pairs whose two pages are the same news item>]}}"""


def model():
    return os.environ.get("NEEDLE_JUDGE_MODEL") or "openai/gpt-6-luna"


def prompt_hash():
    """The cache key of judgements: the prompts, the model and its settings."""
    return hashlib.sha256(f"{RULE}{PROMPT}{RECHECK}{model()}{EFFORT}{TEXT_CHARS}".encode()).hexdigest()[:12]


# ---------- run files ----------

def read_jsonl(path):
    """Records of a JSONL file; a last line cut by a crash is skipped."""
    out = []
    for line in open(path) if os.path.exists(path) else []:
        try:
            out.append(json.loads(line))
        except json.JSONDecodeError:
            pass
    return out


def append(path, rec):
    with LOCK, open(path, "a") as f:
        f.write(json.dumps(rec) + "\n")


class Run:
    """A finished run folder: its queries, services and time window."""

    def __init__(self, path):
        self.path = path
        cfg = json.load(open(os.path.join(path, "config.json")))
        mons = json.load(open(os.path.join(path, "monitors.json")))
        if mons.get("invalid"):
            raise SystemExit(f"{path}: RUN INVALID ({mons['invalid']}); start a new run")
        if not mons.get("start"):
            raise SystemExit(f"{path}: the run never started")
        self.start, self.end = dates.parse(mons["start"]), dates.parse(mons["end"])   # the same for every service
        self.days = cfg["minutes"] / 1440
        self.finished = bool(mons.get("finished_at"))
        self.failures = mons.get("failures") or {}
        self.services = cfg["services"]
        if cfg.get("judge_model"):   # a rescore judges with the run's model
            os.environ["NEEDLE_JUDGE_MODEL"] = cfg["judge_model"]
        self.queries = read_jsonl(os.path.join(path, "queries.jsonl"))
        self.by_id = {q["query_id"]: q for q in self.queries}

    def file(self, name):
        return os.path.join(self.path, name)


def deliveries(run):
    """{(service, query_id, canonical): {url, arrived_at, record}}: the earliest arrival of each page per service and
    query, the id of the record (delivery, run or event) it came in, and its position in that record.
    Arrival is our own clock, the moment the page itself was in our hands: a webhook that carried it, or the read that
    got it. Only arrivals between the run's common start and end count."""
    out = {}
    hook = hooks.receipts(run.path)

    def add(svc, qid, url, arrived, clock, record=None, pos=0):
        k = (svc, qid, canon(url))
        if run.start <= dates.parse(arrived) <= run.end and (
                k not in out or dates.parse(arrived) < dates.parse(out[k]["arrived_at"])):
            out[k] = {"url": url, "arrived_at": arrived, "clock": clock, "record": record, "pos": pos}

    # a service left out does not date updates either
    scored = [s for s in run.services if s not in run.failures]
    for svc in scored:
        pages = SERVICES[svc].pages
        for rec in read_jsonl(run.file(SERVICES[svc].raw_file)):
            qid = rec["query_id"]
            for pos, url in enumerate(pages(rec)):
                hooked = hook.get((svc, qid, canon(url)))
                if hooked and dates.parse(hooked) <= dates.parse(rec["seen_at"]):
                    add(svc, qid, url, hooked, "webhook", rec.get("id"), pos)
                else:
                    add(svc, qid, url, rec["seen_at"], "read", rec.get("id"), pos)
    for h in read_jsonl(run.file(hooks.FILE)):   # a page a webhook carried that no read saw
        data = h["body"].get("data") if isinstance(h["body"], dict) else None
        if h["service"] in scored and isinstance(data, (dict, list)):
            rec = SERVICES[h["service"]].from_hook(data)
            for pos, url in enumerate(SERVICES[h["service"]].pages(rec)):
                add(h["service"], h["query_id"], url, h["received_at"], "webhook", rec.get("id"), pos)
    for svc in scored:   # an event all of whose sources an earlier event already brought: the event itself is delivered
        if not SERVICES[svc].event_sources:
            continue
        owners = {d["record"] for (s, _, _), d in out.items() if s == svc}
        for rec in read_jsonl(run.file(SERVICES[svc].raw_file)):
            if rec.get("event_id") and rec["id"] not in owners and run.start <= dates.parse(rec["seen_at"]) <= run.end:
                page = event_page(svc, rec)
                out[(svc, rec["query_id"], page["canonical"])] = {"url": page["url"], "arrived_at": rec["seen_at"],
                                                                  "clock": "read", "record": rec["id"], "pos": 0,
                                                                  "event_page": page}
    return out


def event_page(svc, rec):
    """An event as a page of its own: its claim and its sources' excerpts, with no publication time (the vendor's own
    event date is not an independent date; a source page of the same update can still date it). Judged and grouped
    like any page, so a claim that repeats an update is a miss and a new one is a hit."""
    out = rec.get("output") if isinstance(rec.get("output"), dict) else {}
    basis = out.get("basis") if isinstance(out.get("basis"), list) else []
    cites = [c for b in basis if isinstance(b, dict) and isinstance(b.get("citations"), list)
             for c in b["citations"] if isinstance(c, dict) and isinstance(c.get("url"), str)]
    claim = out.get("content") if isinstance(out.get("content"), str) else json.dumps(out.get("content"))
    excerpts = "\n".join(e for c in cites if isinstance(c.get("excerpts"), list) for e in c["excerpts"] if isinstance(e, str))
    return {"canonical": f"{svc}-event/{rec['event_id']}", "url": cites[0]["url"] if cites else f"{svc}-event/{rec['event_id']}",
            "title": (claim or "")[:200], "text": f"{claim}\n\n{excerpts}".strip(), "html_published_at": None,
            "error": None, "via": "event"}


# ---------- page facts: our own plain fetch, the same for every service ----------

def public_url(url):
    """An http(s) URL whose host resolves only to public addresses."""
    p = urllib.parse.urlsplit(url)
    if p.scheme not in ("http", "https") or not p.hostname:
        return False
    try:
        addrs = {a[4][0] for a in socket.getaddrinfo(p.hostname, p.port or (443 if p.scheme == "https" else 80))}
    except OSError:
        return None   # the host does not resolve
    return all(ipaddress.ip_address(a.split("%")[0]).is_global for a in addrs)


class PublicRedirects(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        if not public_url(newurl):
            raise urllib.error.URLError(f"redirect to a non-public address: {newurl[:80]}")
        return super().redirect_request(req, fp, code, msg, headers, newurl)


def fetch(url):
    """(raw HTML, error). Up to TRIES tries, with exponential backoff, for passing failures: DNS, timeouts,
    connection errors, 429 and 5xx. Pages are fetched in parallel, so one slow page holds up no other."""
    err = None
    for i in range(TRIES):
        public = public_url(url)
        if not public:
            err = "DNS: the host does not resolve" if public is None else "not a public http(s) address"
            if public is False:
                return None, err
            time.sleep(5 * 2 ** i)   # a DNS failure may pass: tried again, waiting twice as long each time
            continue
        try:
            req = urllib.request.Request(url, headers=HEADERS)
            with urllib.request.build_opener(PublicRedirects).open(req, timeout=10) as r:
                ctype = r.headers.get_content_type() or ""
                if ctype not in ("text/html", "application/xhtml+xml", "text/plain"):
                    return None, f"not html: {ctype}"
                data = r.read(2_000_000)
                if r.headers.get("Content-Encoding") == "gzip" or data[:2] == b"\x1f\x8b":   # sent compressed unasked
                    data = gzip.decompress(data)
                return data.decode(r.headers.get_content_charset() or "utf-8", "replace"), None
        except urllib.error.HTTPError as e:
            err = str(e)
            if e.code != 429 and e.code < 500:
                return None, err
        except Exception as e:
            err = str(e)[:120]
        time.sleep(5 * 2 ** i)   # exponential backoff
    return None, err


def broken(err):
    """The site itself failed, not our access: the page is gone, the server fails, the host does not exist, or its
    certificate is invalid. Such a delivery is a miss; a page that only refuses us is left out."""
    return bool(err) and any(s in err for s in ("HTTP Error 404", "HTTP Error 410", "HTTP Error 5", "DNS:",
                                                 "CERTIFICATE_VERIFY_FAILED"))


def gone(err):
    """The page itself no longer exists: 404 or 410. Every other failure may be ours or passing, so it gets the
    Firecrawl fallback before it counts."""
    return bool(err) and any(s in err for s in ("HTTP Error 404", "HTTP Error 410"))


def transient(err):
    """A fetch failure that may pass: a timeout, a lost connection, a rate limit, a server error."""
    return bool(err) and any(s in err for s in ("timed out", "urlopen error", "Connection", "429", "HTTP Error 5",
                                                 "DNS:"))


def page_text(raw):
    """The readable text of a page: its <article>, else its <main>, else the whole body, with menus, headers, footers,
    sidebars and forms dropped, so the judge reads the article first. If that leaves almost nothing, the whole page."""
    def flat(h):
        return re.sub(r"\s+", " ", html.unescape(re.sub(r"(?s)<[^>]+>", " ", h))).strip()
    full = re.sub(r"(?is)<(script|style|noscript|svg|head)\b[^>]*>.*?</\1>", " ", raw or "")
    body = re.sub(r"(?is)<(nav|header|footer|aside|form)\b[^>]*>.*?</\1>", " ", full)
    for tag in ("article", "main"):
        parts = re.findall(rf"(?is)<{tag}\b[^>]*>(.*?)</{tag}>", body)
        if len(flat(" ".join(parts))) > 500:   # a real container, not an empty shell
            body = " ".join(parts)
            break
    text = flat(body)
    return (text if len(text) > 300 else flat(full))[:20000]


def firecrawl_fetch(url):
    """A fallback reader for a page our plain fetch could not read: Firecrawl's scrape API, read live from the site
    (maxAge 0). An outside reader no tested service runs, used the same way for every service's pages: it only lets
    more pages be judged. Title and publication time come from its raw HTML by our own rules. (title, text, raw HTML,
    error)."""
    k = os.environ.get("FIRECRAWL_API_KEY")
    if not k:
        return None, None, None, "no FIRECRAWL_API_KEY for the fallback"
    req = urllib.request.Request("https://api.firecrawl.dev/v2/scrape",
                                 data=json.dumps({"url": url, "formats": ["markdown", "rawHtml"], "onlyMainContent": True,
                                                  "maxAge": 0}).encode(),
                                 headers={"Authorization": f"Bearer {k}", "content-type": "application/json"})
    for i in range(TRIES):
        try:
            out = json.load(urllib.request.urlopen(req, timeout=90))
            break
        except urllib.error.HTTPError as e:
            if e.code in (401, 402):   # our key or credits, not the page: every later page would be lost the same way
                raise SystemExit(f"Firecrawl key or billing error ({e}); fix it and run rescore")
            if e.code != 429 and e.code < 500 or i == TRIES - 1:   # our rate limit or their outage: wait and try again
                return None, None, None, f"firecrawl: {str(e)[:100]}"
        except Exception as e:
            return None, None, None, f"firecrawl: {str(e)[:100]}"
        time.sleep(5 * 2 ** i)
    d = out.get("data") or {}
    raw = d.get("rawHtml") or ""
    text = re.sub(r"\s+", " ", d.get("markdown") or "").strip()[:20000]
    title = (dates.html_title(raw) if raw else None) or (d.get("metadata") or {}).get("title")
    return title, text, raw, None if text else f"firecrawl: {out.get('error') or 'no text'}"


THIN_CHARS = 500   # a page text shorter than this is likely a shell: a cookie banner, a redirect, a script-only page
WALL = re.compile(r"prove your humanity|are you a robot|captcha|checking your browser|just a moment|access denied|"
                  r"enable javascript|javascript is (disabled|required)|continue shopping|verify you are human", re.I)


def walled(text):
    """A page that shows a wall instead of its content: a bot check, a denial, a script-only shell."""
    return bool(text) and len(text) < 3000 and bool(WALL.search(text[:1500]))


def page_facts(url):
    raw, err = fetch(url)
    text = page_text(raw)
    thin = bool(text) and (len(text) < THIN_CHARS or walled(text))
    if (not text and not gone(err)) or thin:   # failed but not gone, or a shell: try a live Firecrawl read
        title, text2, raw2, err2 = firecrawl_fetch(url)
        if text2 and not walled(text2) and len(text2) > len(text or ""):
            return {"canonical": canon(url), "url": url, "title": title, "text": text2,
                    "html_published_at": published_at(raw2, url) or published_at(raw, url), "error": None,
                    "via": "firecrawl"}
        if walled(text):   # a wall for both readers: unreadable, left out of precision
            text, err = "", "walled: " + WALL.search(text[:1500]).group(0)
    return {"canonical": canon(url), "url": url, "title": dates.html_title(raw) if raw else None, "text": text,
            "html_published_at": published_at(raw, url), "error": err}


def published_at(raw, url):
    """The page's own HTML date, else a date in its URL (/2026/12/07/)."""
    return (dates.html_date(raw) if raw else None) or dates.url_date(url)


# ---------- the judge ----------

def usage_cost(u):
    """USD of one call; with your own provider key (BYOK) OpenRouter puts the provider's charge in cost_details."""
    return float(u.get("cost") or (u.get("cost_details") or {}).get("upstream_inference_cost") or 0)


def ask(prompt):
    """One JSON answer from the judge via OpenRouter -> (answer, cost in USD, error)."""
    body = {"model": model(), "messages": [{"role": "user", "content": prompt}], "response_format": {"type": "json_object"},
            "reasoning": {"effort": EFFORT}, "usage": {"include": True}}
    err, cost, state = None, 0.0, (0, 0)
    while state:
        try:
            req = urllib.request.Request("https://openrouter.ai/api/v1/chat/completions", data=json.dumps(body).encode(),
                                         headers={"Authorization": f"Bearer {key('OPENROUTER_API_KEY')}",
                                                  "content-type": "application/json"})
            out = json.load(urllib.request.urlopen(req, timeout=180))
            cost += usage_cost(out.get("usage") or {})
            txt = out["choices"][0]["message"]["content"]
            return json.loads(txt[txt.find("{"): txt.rfind("}") + 1]), cost, None
        except Exception as e:
            err = str(e)[:200]
            if err.startswith(ACCOUNT_ERRORS):
                raise SystemExit(f"judge key or billing error ({err}); fix it and run rescore")
            state = pause(*state, e)
    return None, cost, err


def well_formed(a):
    return (isinstance(a, dict) and isinstance(a.get("topic_ok"), bool) and isinstance(a.get("page_ok"), bool)
            and isinstance(a.get("rating"), int) and not isinstance(a.get("rating"), bool) and 0 <= a["rating"] <= 4)


def judge_page(query, page):
    """Relevant exactly when both rule checks hold. A rating that disagrees with the checks is asked once more; if it
    still disagrees, the checks decide."""
    prompt = PROMPT.format(rule=RULE, query=query, title=page.get("title") or "(none)", url="https://" + page["canonical"],
                           meta_time=page.get("html_published_at") or "(none)", text=page["text"][:TEXT_CHARS])
    a, cost, err = ask(prompt)
    if well_formed(a) and (a["rating"] >= 3) != (a["topic_ok"] and a["page_ok"]):
        b, cost2, _ = ask(prompt + RECHECK)
        cost += cost2
        a = b if well_formed(b) else a
    if not well_formed(a):
        return {"error": err or f"malformed answer: {str(a)[:80]}", "cost_usd": cost}
    return {"relevant": a["topic_ok"] and a["page_ok"], "rating": a["rating"], "reason": a.get("reason"),
            "earliest_date": a.get("earliest_date"), "cost_usd": cost}


def cached(run):
    """The pages fetched and the verdicts of the current prompt, as saved so far."""
    h = prompt_hash()
    pages = {p["canonical"]: p for p in read_jsonl(run.file("pages.jsonl"))}
    judged = {(j["query_id"], j["canonical"]): j for j in read_jsonl(run.file("judged.jsonl")) if j["prompt_hash"] == h}
    return pages, judged


def judge_all(run, offline=False, retry_failed=False, stop=None, workers=128):
    """Fetch and judge every delivered (query, page) not judged yet. offline: cached results only, or fail.
    A failed judgement is tried again only with retry_failed (the final pass)."""
    h = prompt_hash()
    pages, judged = cached(run)
    first = {}
    for (svc, qid, cn), d in sorted(deliveries(run).items(), key=lambda kv: kv[1]["arrived_at"]):
        first.setdefault((qid, cn), d)
    if retry_failed:   # a page lost to a passing failure is fetched again, and judged again
        for cn in {cn for _, cn in first}:
            if cn in pages and not pages[cn]["text"] and transient(pages[cn]["error"]):
                del pages[cn]
                judged = {k: j for k, j in judged.items() if k[1] != cn}
    todo = [k for k in first if k not in judged or (retry_failed and judged[k].get("error"))]
    PROGRESS.update(phase="judging", pages=len(todo), judged=0)
    if offline and todo:
        raise SystemExit(f"offline rescore: {len(todo)} pages have no cached judgement; run rescore online once")
    fetching = {}

    def one(k):
        if stop is not None and stop.is_set():
            return
        qid, cn = k
        with LOCK:
            lock = fetching.setdefault(cn, threading.Lock())
        with lock:   # one fetch per page, even when several queries delivered it
            if cn not in pages:
                pages[cn] = first[k].get("event_page") or page_facts(first[k]["url"])
                append(run.file("pages.jsonl"), pages[cn])
        page = pages[cn]
        if page["text"]:
            j = judge_page(run.by_id[qid]["query"], page)
        else:
            j = {"broken": True} if broken(page["error"]) else {"unreadable": True}
        judged[k] = {"prompt_hash": h, "query_id": qid, "canonical": cn, **j}
        append(run.file("judged.jsonl"), judged[k])
        tick("judged")

    with ThreadPoolExecutor(workers) as pool:
        list(pool.map(one, todo))
    return pages, judged


# ---------- updates ----------

EMBED_MODEL, EMBED_DIMS = "google/gemini-embedding-2", 768   # multilingual; via OpenRouter, the judge's key
SAME_SIM = 0.96   # two pages this close by embedding are one update, no judge call (best of 0.92-0.97 in a test)
ASK_SIM = 0.74    # below this they are two; between, the judge decides
NEIGHBOURS = 5    # each page is compared with its 5 nearest pages in that band, over the query's whole page set
PAIRS_PER_CALL = 25
TITLE_CHARS, TEXT_CHARS_SHOWN, EMBED_CHARS = 200, 400, 2000
NEWS_VERSION = "pairs-1"   # part of the update cache key: a new method regroups
GROUP_CALLS = threading.BoundedSemaphore(128)   # at most 128 grouping calls at once, under the judge's rate limits


def news_key():
    return hashlib.sha256((NEWS_PROMPT + model() + EFFORT + EMBED_MODEL + NEWS_VERSION + str(
        (EMBED_DIMS, EMBED_CHARS, SAME_SIM, ASK_SIM, NEIGHBOURS, PAIRS_PER_CALL, TITLE_CHARS, TEXT_CHARS_SHOWN))).encode()).hexdigest()[:12]


def embed(texts):
    """Unit vectors of texts from EMBED_MODEL, in order; raises after TRIES failures."""
    body = json.dumps({"model": EMBED_MODEL, "input": texts, "dimensions": EMBED_DIMS}).encode()
    err, state = None, (0, 0)
    while state:
        try:
            req = urllib.request.Request("https://openrouter.ai/api/v1/embeddings", data=body,
                                         headers={"Authorization": f"Bearer {key('OPENROUTER_API_KEY')}",
                                                  "content-type": "application/json"})
            data = sorted(json.load(urllib.request.urlopen(req, timeout=120))["data"], key=lambda d: d["index"])
            out = [np.array(d["embedding"], dtype=np.float32) for d in data]
            if len(out) != len(texts) or any(v.shape != (EMBED_DIMS,) or not np.isfinite(v).all() or not v.any() for v in out):
                raise ValueError("malformed embeddings")
            return [v / np.linalg.norm(v) for v in out]
        except Exception as e:
            err = e
            state = pause(*state, e)
    raise SystemExit(f"embeddings failed: {str(err)[:200]}; run rescore again")


def embeddings(run, cns, pages, offline=False):
    """{canonical: unit vector} of each page's title and text start. Cached in embeddings.jsonl."""
    f = run.file("embeddings.jsonl")
    text = lambda c: (((pages[c].get("title") or "") + "\n" + (pages[c].get("text") or "")[:EMBED_CHARS]).strip() or c)
    fp = lambda c: hashlib.sha256(f"{EMBED_MODEL}|{EMBED_DIMS}|{text(c)}".encode()).hexdigest()[:16]   # the input, not the URL
    saved = {e["fp"]: e["v"] for e in read_jsonl(f) if "fp" in e}
    have = {c: np.frombuffer(base64.b64decode(saved[fp(c)]), dtype=np.float32) for c in set(cns) if fp(c) in saved}
    todo = sorted(c for c in set(cns) if c not in have)
    if offline and todo:
        raise SystemExit(f"offline rescore: {len(todo)} pages have no cached embedding; run rescore online once")

    def batch(cs):
        for c, v in zip(cs, embed([text(c) for c in cs])):
            have[c] = v
            append(f, {"fp": fp(c), "canonical": c, "v": base64.b64encode(v.tobytes()).decode()})
    with ThreadPoolExecutor(16) as pool:
        list(pool.map(batch, [todo[i:i + 64] for i in range(0, len(todo), 64)]))
    return have


def group_news(run, judged, pages, offline=False, arrived=None):
    """{(query_id, canonical): update id} for every relevant page, pooled across services and blind to them.
    Per query, over all its relevant pages at once: pages SAME_SIM close by embedding are one update; each page's
    NEIGHBOURS nearest pages between ASK_SIM and SAME_SIM are asked to the judge in pairs; the updates are the
    connected groups. No page set is cut into parts. Cached in stories.jsonl by the query and its page set."""
    h = news_key()
    cache = {(c["query_id"], c["pages_sha"]): c["groups"] for c in read_jsonl(run.file("stories.jsonl")) if c["key"] == h}
    arrived = arrived or {}
    by_q = {}
    for (qid, cn), j in judged.items():
        if j.get("relevant"):
            by_q.setdefault(qid, []).append(cn)
    shas = {q: hashlib.sha256("\n".join([run.by_id[q]["query"]] + sorted(cs)).encode()).hexdigest()[:16] for q, cs in by_q.items()}
    todo = [q for q in by_q if (q, shas[q]) not in cache]
    if offline and todo:
        raise SystemExit(f"offline rescore: no cached update groups for {todo[0]}; run rescore online once")
    PROGRESS.update(phase="news", queries=len(by_q), grouped=len(by_q) - len(todo), calls=0, unsure=0)
    vec = embeddings(run, [c for q in todo for c in by_q[q]], pages, offline)
    shown = lambda c: f"{(pages[c].get('title') or '(no title)')[:TITLE_CHARS]} | {(pages[c].get('text') or '')[:TEXT_CHARS_SHOWN]}"

    def same(qid, pairs):
        """The pairs the judge calls one update. A list it cannot answer TRIES times is split in two and asked again;
        a single pair it cannot answer counts as two updates (any doubt keeps pages apart) and as unsure. Only an
        account or billing error stops the grouping (ask raises it)."""
        listing = "\n\n".join(f"{i}. A: {shown(a)}\n   B: {shown(b)}" for i, (a, b) in enumerate(pairs))
        for _ in range(TRIES):
            tick("calls")
            with GROUP_CALLS:
                a, _, _ = ask(NEWS_PROMPT.format(query=run.by_id[qid]["query"], pairs=listing))
            same_ = a.get("same") if isinstance(a, dict) else None
            if isinstance(same_, list) and all(type(i) is int and 0 <= i < len(pairs) for i in same_):   # else asked again
                return [pairs[i] for i in same_]
        if len(pairs) == 1:
            tick("unsure")
            return []
        half = len(pairs) // 2
        return same(qid, pairs[:half]) + same(qid, pairs[half:])

    def one(qid):
        cs = sorted(by_q[qid])   # URL order: the groups do not depend on who delivered first
        m = np.array([vec[c] for c in cs]).reshape(len(cs), -1)
        sims = m @ m.T
        np.fill_diagonal(sims, -1.0)
        edges, asked = [], set()
        for i in range(len(cs)):
            edges += [(i, int(j)) for j in np.nonzero(sims[i] >= SAME_SIM)[0]]
            near = [int(j) for j in np.argsort(-sims[i], kind="stable") if ASK_SIM <= sims[i, j] < SAME_SIM][:NEIGHBOURS]
            asked.update(tuple(sorted((i, j))) for j in near)
        asked = sorted(asked)
        pos = {c: i for i, c in enumerate(cs)}
        calls = [asked[k:k + PAIRS_PER_CALL] for k in range(0, len(asked), PAIRS_PER_CALL)]
        with ThreadPoolExecutor(max(1, min(len(calls), 16))) as pool:
            for got in pool.map(lambda c: same(qid, [(cs[i], cs[j]) for i, j in c]), calls):
                edges += [(pos[a], pos[b]) for a, b in got]
        root = list(range(len(cs)))

        def find(x):
            while root[x] != x:
                root[x] = root[root[x]]
                x = root[x]
            return x
        for i, j in edges:
            root[find(i)] = find(j)
        groups = {}
        for i, c in enumerate(cs):
            groups.setdefault(find(i), []).append(c)
        out = list(groups.values())
        append(run.file("stories.jsonl"), {"key": h, "query_id": qid, "pages_sha": shas[qid], "groups": out})
        tick("grouped")
        return out

    out = {}
    biggest_first = sorted(by_q, key=lambda q: (-len(by_q[q]), q))
    with ThreadPoolExecutor(32) as pool:   # 32 queries at once; GROUP_CALLS caps the calls
        for qid, groups in zip(biggest_first, pool.map(lambda q: cache.get((q, shas[q])) or one(q), biggest_first)):
            for i, g in enumerate(groups):
                for cn in g:
                    out[(qid, cn)] = f"{qid}#{i}"
    if PROGRESS["unsure"]:
        print(f"updates: {PROGRESS['unsure']} page pairs the judge could not answer, kept as two updates")
    return out
