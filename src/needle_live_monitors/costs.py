"""The cost of a run at list prices (checked 7 Dec 2026), as a low-to-high range.

- Keenable Monitors: $2 per 1k deliveries with new pages, +$1 per 1k for each page above 10 in a delivery; an empty
  delivery is free. Range: 1 delivery of 10 pages to 3 deliveries of 30 pages per query-hour.
- Exa Monitors: $2 per 1k runs with up to 10 results, +$1 per 1k runs for each result above 10; we ask for 100.
  Every hour, plus one manual run per monitor. exa.ai/pricing
- Perplexity Monitors: $1 per 1k search runs, every minute. docs.perplexity.ai
- Parallel Monitor: $25 per 1k runs of processor core, every hour. docs.parallel.ai/getting-started/pricing
- Firecrawl Monitor: 2 credits per 10 results (10 credits at maxResults 50), every 5 minutes, plus 1 credit per new
  unseen result judged (0 to 5 judged per check on average) and one manual run at the start. $0.60 per 1k credits on
  Scale ($599/mo for 1M credits). docs.firecrawl.dev/features/monitoring
- Judge: about 10 judged pages per service and query-hour at $0.00043 a page, from the published run. Pages are
  fetched with a plain HTTP request; the Firecrawl fallback is not counted."""
PER_QH = {   # USD per query-hour (low, high), plus a per-monitor cost at the start
    "keenable": (0.002, 3 * (0.002 + 20 * 0.001)),
    "exa": (0.002, 0.092),
    "perplexity": (0.06, 0.06),
    "parallel": (0.025, 0.025),
    "firecrawl": (0.072, 0.108),
}
PER_MONITOR = {"exa": (0.002, 0.092), "firecrawl": (0.006, 0.036)}   # the manual run at the start
PAGES_PER_SERVICE_QH, USD_PER_PAGE = 10, 0.00043


def estimate(n_queries, minutes, services):
    """{line: (low, high) USD}."""
    qh = n_queries * minutes / 60
    out = {s: tuple(qh * PER_QH[s][i] + n_queries * PER_MONITOR.get(s, (0, 0))[i] for i in (0, 1)) for s in services}
    judge = qh * PAGES_PER_SERVICE_QH * len(services) * USD_PER_PAGE
    out["judge"] = (judge, judge)
    return out


def table(n_queries, minutes, services):
    e = estimate(n_queries, minutes, services)
    money = lambda lo, hi: f"${lo:,.0f}" if hi - lo < 1 else f"${lo:,.0f} to ${hi:,.0f}"
    lo, hi = sum(v[0] for v in e.values()), sum(v[1] for v in e.values())
    return "\n".join([f"estimated cost at list prices, {n_queries} queries for {minutes / 60:g} h:"]
                     + [f"  {k}: {money(*v)}" for k, v in e.items()] + [f"  total {money(lo, hi)}"])
