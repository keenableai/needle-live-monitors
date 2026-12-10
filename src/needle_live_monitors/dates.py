"""Publish-time parsing: ISO 8601 and RFC 2822 strings, and a page's own HTML metadata."""
import datetime as dt
import html
import json
import re
from email.utils import parsedate_to_datetime


def parse(s):
    """A datetime from ISO 8601 or RFC 2822 (no zone = UTC), or None; never raises."""
    if not isinstance(s, str) or not s.strip():
        return None
    s = s.strip()
    try:
        t = dt.datetime.fromisoformat(s.replace("Z", "+00:00"))
    except ValueError:
        try:
            t = parsedate_to_datetime(s)
        except (TypeError, ValueError, IndexError):
            return None
    return t if t.tzinfo else t.replace(tzinfo=dt.timezone.utc)


ZONE = re.compile(r"(Z|[+-]\d\d(:?\d\d)?|\b(GMT|UTC|UT)|[+-]\d{4})\s*$", re.I)


def zoned(s):
    """The string states its time zone (a time with no zone is never guessed: UTC would be off by hours).
    ISO offsets and Z, GMT/UTC, and RFC 2822 zones such as EST or -0500."""
    if not isinstance(s, str) or s.strip().endswith("-0000"):   # -0000: zone unknown
        return False
    if re.fullmatch(r"\d{8}T\d{4,6}(\.\d+)?(Z|[+-]\d\d:?\d\d)", s.strip(), re.I):   # compact ISO 8601 with a zone
        return True
    if ":" not in s:   # no ":": no time
        return False
    if ZONE.search(s.strip()):
        return True
    try:
        return parsedate_to_datetime(s.strip()).tzinfo is not None and not s.strip().endswith("-0000")
    except (TypeError, ValueError, IndexError):
        return False


def hour(s):
    """A time with an hour and a stated zone, or None (missing, unparsable, no zone, or midnight = date only)."""
    t = parse(s)
    return t if t and zoned(s) and t.time() != dt.time(0, 0) else None


EARLIEST_ZONE = dt.timezone(dt.timedelta(hours=14))   # the first zone on Earth to reach any wall time


def earliest(s):
    """The earliest moment the stated time can mean, or None. With an hour and a zone: that moment. Without a zone:
    the wall time in UTC+14. A date only, or midnight: 00:00 of that date in UTC+14. The delay from it is the longest
    possible, so a vague time never helps a service."""
    t = parse(s)
    if not t:
        return None
    if zoned(s) and t.time() != dt.time(0, 0):
        return t
    if t.time() == dt.time(0, 0):   # midnight: many sites write it for a date with no hour, so a date only
        t = dt.datetime.combine(t.date(), dt.time(0, 0))
    return t.replace(tzinfo=EARLIEST_ZONE).astimezone(dt.timezone.utc)


def day(s):
    """The calendar date as written (local date for a time with a zone), or None."""
    t = parse(s)
    return t.date() if t else None


def html_metas(raw):
    """<meta> name/property/itemprop (lower case) -> content, first occurrence."""
    out = {}
    for tag in re.findall(r"<meta\s[^>]*>", raw, re.I):
        a = {k.lower(): v1 or v2 for k, v1, v2 in re.findall(r"""([\w:.-]+)\s*=\s*(?:"([^"]*)"|'([^']*)')""", tag)}
        name = (a.get("property") or a.get("name") or a.get("itemprop") or "").lower()
        if name and a.get("content"):
            out.setdefault(name, html.unescape(a["content"]).strip())
    return out


ARTICLE_TYPES = ("NewsArticle", "Article", "BlogPosting", "ReportageNewsArticle", "AnalysisNewsArticle", "LiveBlogPosting",
                 "WebPage")


def ld_article_date(raw, field="datePublished"):
    """`field` of the page's own article in its JSON-LD: the first article-type object, top level or in @graph,
    before any object nested inside it (a related article). None if the JSON-LD does not parse."""
    for block in re.findall(r'<script[^>]+application/ld\+json[^>]*>(.*?)</script>', raw, re.I | re.S):
        try:
            data = json.loads(block.strip())
        except ValueError:
            continue
        objs = data if isinstance(data, list) else [data]
        objs = [o for x in objs if isinstance(x, dict) for o in ([x] + [g for g in x.get("@graph") or [] if isinstance(g, dict)])]
        for o in objs:
            types = o.get("@type") if isinstance(o.get("@type"), list) else [o.get("@type")]
            if any(t in ARTICLE_TYPES for t in types) and isinstance(o.get(field), str):
                return o[field]
    return None


def url_date(url):
    """A date written in the URL path, /2026/12/07/ or /2026-12-07, as a date only; or None."""
    m = re.search(r"/(20\d\d)[/-](0[1-9]|1[0-2])[/-](0[1-9]|[12]\d|3[01])(?:/|-|\b)", url or "")
    return f"{m.group(1)}-{m.group(2)}-{m.group(3)}" if m else None


def html_date(raw):
    """article:published_time, then JSON-LD datePublished, then other date metas, then the article's JSON-LD dateCreated,
    then a <time datetime> only if it is the page's one <time>: on pages with several it often dates another item."""
    m = html_metas(raw)
    ld = list(dict.fromkeys(re.findall(r'"datePublished"\s*:\s*"([^"]+)"', raw)))
    # several (related articles on the page): the page's own article object, if the JSON-LD says which
    ld = ld if len(ld) == 1 else [d for d in [ld_article_date(raw)] if d]
    cands = ([m.get("article:published_time")] + ld
             + [m.get(k) for k in ("datepublished", "og:published_time", "pubdate", "publishdate", "publish-date",
                                   "parsely-pub-date", "sailthru.date", "dc.date", "dcterms.created", "date")])
    ok = [c.strip() for c in cands if c and parse(c.strip()) and parse(c.strip()).year >= 1995]
    if not ok:   # last resort, only when unambiguous: the article's JSON-LD dateCreated, the page's one <time datetime>
        times = re.findall(r"""<time\b[^>]*\bdatetime\s*=\s*["']([^"']+)["']""", raw, re.I)
        late = [ld_article_date(raw, "dateCreated"), times[0] if len(times) == 1 else None]
        ok = [c.strip() for c in late if c and parse(c.strip()) and parse(c.strip()).year >= 1995]
    # raw, as the page states it; a full time with a zone wins over an earlier date-only or zone-less candidate
    return next((c for c in ok if hour(c)), ok[0] if ok else None)


def html_title(raw):
    t = html_metas(raw).get("og:title")
    if not t:
        m = re.search(r"<title[^>]*>(.*?)</title>", raw, re.I | re.S)
        t = html.unescape(m.group(1)) if m else ""
    return re.sub(r"\s+", " ", t).strip() or None
