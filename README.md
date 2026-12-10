# NEEDLE Live Monitors

**NEEDLE Live Monitors** is a benchmark in the [NEEDLE](https://github.com/keenableai/needle) suite from
[Keenable.ai](https://keenable.ai). It measures real-time tracking of topics on the web:

- **Freshness:** the time from an update's publication to its delivery to the user.
- **Precision:** the share of judged pages that are relevant, and the share that bring an update not seen before.
- **Recall:** the share of all relevant updates found by any service.

An **update** is one event in the real world, such as an incident, a political decision or a company announcement. One
update can be reported on many web **pages**.

## Results

![Keenable, Perplexity, Parallel and Exa by the time from publication to delivery](assets/results.png)

**Lines:** total score up to each delay. Each relevant update adds to it. Fresher updates add more.

**Bars:** relevant updates with a known publication time, delivered up to each delay.

Measured over 24 hours from 8 Dec 2026, 23:51 UTC, 304 queries.

<table>
<tr><th colspan="3"></th><th>Keenable</th><th>Perplexity</th><th>Parallel</th><th>Exa</th></tr>
<tr><th rowspan="3" align="left">Fresh Updates@T</th><td colspan="2">72 h</td><td><b>3.12*</b><br>[2.64,&nbsp;3.66]</td><td>2.42<br>[2.25,&nbsp;2.62]</td><td>1.54<br>[1.38,&nbsp;1.73]</td><td>0.83<br>[0.76,&nbsp;0.92]</td></tr>
<tr><td colspan="2">24 h</td><td><b>2.97*</b><br>[2.49,&nbsp;3.52]</td><td>2.24<br>[2.06,&nbsp;2.44]</td><td>1.26<br>[1.08,&nbsp;1.46]</td><td>0.56<br>[0.48,&nbsp;0.65]</td></tr>
<tr><td colspan="2">1 h</td><td><b>2.53*</b><br>[2.08,&nbsp;3.04]</td><td>1.46<br>[1.29,&nbsp;1.64]</td><td>0.38<br>[0.29,&nbsp;0.46]</td><td>0.12<br>[0.09,&nbsp;0.17]</td></tr>
<tr><th colspan="3" align="left">Relevant updates</th><td><b>78,845*</b></td><td>18,455</td><td>13,114</td><td>2,594</td></tr>
<tr><th rowspan="5" align="left">Delivered pages</th><td colspan="2">all</td><td>179,211</td><td>88,952</td><td>21,037</td><td>5,932</td></tr>
<tr><td colspan="2">relevant</td><td><b>137,855*</b></td><td>41,083</td><td>15,345</td><td>3,509</td></tr>
<tr><td colspan="2">irrelevant</td><td>39,608</td><td>46,952</td><td>5,229</td><td>2,399</td></tr>
<tr><td colspan="2">broken</td><td>834</td><td>256</td><td>117</td><td>12</td></tr>
<tr><td colspan="2">unreadable</td><td>914</td><td>661</td><td>346</td><td>12</td></tr>
<tr><th rowspan="2" align="left">Precision</th><td colspan="2">updates</td><td>44.2%<br>[36.5%,&nbsp;54.7%]</td><td>20.9%<br>[18.4%,&nbsp;23.5%]</td><td><b>65.5%*</b><br>[60.0%,&nbsp;71.4%]</td><td>43.8%<br>[38.5%,&nbsp;49.6%]</td></tr>
<tr><td colspan="2">pages</td><td><b>77.3%*</b><br>[74.0%,&nbsp;80.5%]</td><td>46.5%<br>[41.6%,&nbsp;51.0%]</td><td>74.2%<br>[68.8%,&nbsp;79.9%]</td><td>59.3%<br>[54.5%,&nbsp;64.5%]</td></tr>
<tr><th colspan="3" align="left">Recall (of&nbsp;all&nbsp;found)</th><td><b>78.2%*</b></td><td>18.3%</td><td>13.0%</td><td>2.6%</td></tr>
<tr><th rowspan="6" align="left">Freshness</th><td rowspan="3">updates</td><td>p10</td><td><b>15&nbsp;min*</b></td><td>36&nbsp;min</td><td>2.0&nbsp;h</td><td>2.9&nbsp;h</td></tr>
<tr><td>p50</td><td><b>2.7&nbsp;h*</b></td><td>21.7&nbsp;h</td><td>33.2&nbsp;h</td><td>31.6&nbsp;h</td></tr>
<tr><td>p90</td><td><b>42.7&nbsp;h*</b></td><td>217&nbsp;d</td><td>485&nbsp;d</td><td>6&nbsp;d</td></tr>
<tr><td rowspan="3">pages</td><td>p10</td><td><b>14&nbsp;min*</b></td><td>19&nbsp;min</td><td>1.4&nbsp;h</td><td>51&nbsp;min</td></tr>
<tr><td>p50</td><td><b>1.5&nbsp;h*</b></td><td>4.5&nbsp;h</td><td>27.3&nbsp;h</td><td>14.9&nbsp;h</td></tr>
<tr><td>p90</td><td><b>23.8&nbsp;h*</b></td><td>21&nbsp;d</td><td>455&nbsp;d</td><td>41.1&nbsp;h</td></tr>
</table>

\* the best value in the row.

[a, b]: the 95% confidence interval, 10,000 bootstrap draws over the 16 use cases.

## Methodology

### Participants

Every service runs at its **fastest** and **fullest** settings:

- The highest **update frequency** its API allows.
- The highest **number of results** per update.
- The highest **quality** options, **deduplication** included.

| Service | Monitor | Settings |
| --- | --- | --- |
| Keenable | [Monitors API v2](https://docs.keenable.ai) | `max_results: null`, every result it finds; `deduplicate: true` |
| Exa | [Monitors](https://docs.exa.ai) | `numResults: 100`, every hour, one manual run at creation |
| Perplexity | [Monitors](https://docs.perplexity.ai/docs/monitors) | search target, `max_results: 20`, every minute |
| Parallel | [Monitor API](https://docs.parallel.ai/monitor-api) | `event_stream`, processor `core`, every hour, `include_backfill`; it runs once at creation by itself |
| Context | [Monitors](https://docs.context.dev/monitors/targets/search) | search target, every 10 minutes, semantic detection (the default); it runs a baseline at creation by itself |

### Queries

All services watch the same [**304 queries**](data/queries/full.jsonl), started at the same moment, for **24 hours**.

They cover **16 use cases**:

- AI news
- Company watch
- Jobs, hiring and executive moves
- World and country news
- Deals, promos and price drops
- Markets, macro, crypto and prediction markets
- Funding, M&A and IPOs
- Competitor launches, pricing and changelogs
- Brand mentions, reputation and social chatter
- Regulation, policy and tenders
- Litigation, enforcement, recalls and ESG
- Cybersecurity incidents and outages
- Physical, geopolitical and supply-chain risk
- Industry, energy and real estate
- Science, health and clinical trials
- Events, sports and entertainment releases

Each use case has **19 queries** of three types:

- **5 broad:** a whole stream, such as "AI news".
- **6 topic:** one kind of event in one domain, such as "open-weights LLM releases".
- **8 entity:** one named company, product, organization or place, such as "Nvidia news".

34 queries are in languages other than English. No query is tied to a current event, so the benchmark stays evergreen.

### Updates

We score **updates**, not **web pages**. An **update** is **one new event** in the world. Pages that report the same
event, even rewritten, are one update.

How a run is scored:

1. **Collect:** every page each service delivers, with the time we received it.
2. **Judge relevance:** an LLM judge reads each page we can open against its query: relevant or irrelevant.
3. **Group into updates:** the relevant pages of a query, from all services together, are grouped by embedding and by
   the judge in pairs. One group is one update.
4. **Date each update:** the earliest publication time stated in any of its pages.
5. **Score:** each update counts once per service, at that service's first page of it. Fresh Updates@T and recall
   are counted over updates; precision and freshness over updates and over pages.

### Score formula

The headline score and update precision:

```math
\text{Fresh Updates@}T = \frac{1}{|Q|} \sum_{q \in Q} \log_2 \Big( 1 + \sum_{s \in S_q,\ h_s \le T} \frac{1}{1 + \log_2(1 + h_s)} \Big), \quad T_{\text{default}} = 72\text{ h}
```

```math
\text{Update precision} = \frac{\#\ \text{pages with new unique updates}}{\#\ \text{judged pages}}
```

- `Q`: all queries.
- `S_q`: the updates the service delivered for query `q`.
- `h_s`: hours from the update's publication to its delivery.

**Fresh Updates@T:**

1. **One credit per update,** for the service's first page of it.
2. **Freshness of an update:** `h` = its delivery time minus its publication time.
   - **Delivery time:** when we first learn, from the service, the URL of any page of the update, by webhook or by
     reading the monitor.
   - **Publication time:** the earliest time stated in the HTML of any page of the update. A vague time counts as its
     earliest possible moment: a date only, or a time with no zone, is read in UTC+14.
3. **Freshness on a log scale:** an update weighs `w = 1 / (1 + log2(1 + h))`.
   - **Newer is worth more:** 1 at once, 0.5 after 1 h, 0.18 after 24 h.
   - **No credit after `T`:** an update delivered more than `T` after publication does not count. The default `T` is
     72 h.
4. **Balance broad and narrow queries.** Broad queries deliver more updates; we do not want them to outweigh narrow
   ones. So a query scores `log2(1 + w₁ + w₂ + …)`. The 1st update adds 1, the 2nd 0.58, the 10th 0.14, the 100th
   0.01.
5. **Every delivery during the run counts,** whenever the update was published. If the run starts at 10:00 and a
   page published at 9:00 arrives at 10:00, it counts with `h` = 1 hour.

**Update precision:**

- **Hits:** pages that bring an update new to the service. An LLM judge decides relevance:
  [judge.py](src/needle_live_monitors/judge.py).
- **Updates:** all relevant pages of a query, from every service at once, are compared by embedding
  (`google/gemini-embedding-2`). Pages at cosine 0.96 or more are one update, under 0.74 two. For each page, its 5
  nearest pages in between go to the judge in pairs. The updates are the connected groups. No page set is cut into
  parts.
  - A service that returns a list of pages promises, with each page, an update it has not sent before.
  - Parallel returns an event with its sources: one update and its evidence. Every relevant source of that update
    is a hit, if the event is the first to bring it; a source of another update is a miss.
  - A Parallel event whose sources all came in earlier events is judged by its own claim and sources' excerpts,
    as a page of its own: a new update is a hit, a repeat a miss.
- **Misses:**
  - off-topic pages;
  - repeats of an update the service already sent;
  - broken pages: the page is gone, or the site fails for both our fetch and a live Firecrawl read.
- **Left out:** pages we cannot read: the site refuses both our plain fetch and a live read through
  [Firecrawl](https://www.firecrawl.dev), times out, has no text, or shows a bot check instead of the page. A thin
  page, under 500 characters, is read again through Firecrawl. Firecrawl is an outside reader no tested service runs.
- **Publication time:** the page's own HTML: `article:published_time`, the article's `datePublished` in JSON-LD, other
  date metas; then, only if nothing else, the article's JSON-LD `dateCreated` or the page's one `<time datetime>`;
  else a date in the URL. Every date then passes the same checks: not after we received the page, no older date in
  the text. Read from the HTML our fetch or Firecrawl returned, never from a tested service.
- **Updates with no known time:** no page states a usable time, or a service delivered the update more than 2 minutes
  before its earliest stated time. They count in relevant updates, precision and recall, not in Fresh Updates@T or
  freshness: 38,052 of the 100,826 updates found.
- **Page freshness:** each relevant page with a usable time of its own, from that time to its delivery.

## Install and run

Python 3.11+ on macOS or Linux, with [uv](https://docs.astral.sh/uv/). Run from the clone, and keep the machine awake,
for example with `caffeinate -i`.

1. **Install:** `uv sync`.
2. **Add the keys:** `cp .env.example .env`, then fill in:

   | Variable | Purpose |
   | --- | --- |
   | `OPENROUTER_API_KEY` | the judge |
   | `KEENABLE_API_KEY`, `EXA_API_KEY`, `PERPLEXITY_API_KEY`, `PARALLEL_API_KEY`, `CONTEXT_API_KEY` | one per service in `--engines` |
   | `FIRECRAWL_API_KEY` | the fallback page reader |
   | `NEEDLE_JUDGE_MODEL` | default `openai/gpt-6-luna` |
   | `NEEDLE_WEBHOOK_BASE`, `NEEDLE_WEBHOOK_PORT` | your own public HTTPS URL and the local port it forwards to |

3. **Top up every API.** A service stops when its balance runs out. Numbers from our full 24 h run:

   | API | Cost per 1,000 relevant updates | Spent in a full run | Keep before the run |
   | --- | --- | --- | --- |
   | Keenable | $1.6 | $124 | $200 |
   | Parallel | $16 | $210 | $300 |
   | Perplexity | $26 | $485 | $650 |
   | Exa | $34 | $88 | $150 |
   | OpenRouter: judge and update grouping | | ~$200 | $300 |
   | Firecrawl | | ~120k credits | 150k credits |

4. **Check:** `uv run needle-live-monitors full --dry-run --monitor-limit keenable=304,perplexity=304`. It asks the judge one question, checks every key and free
   monitor slot, opens the webhook URL and prints the estimated cost. It creates no monitor, so it cannot test
   creation or a vendor's webhook.
5. **Run:** `uv run needle-live-monitors full --monitor-limit keenable=304,perplexity=304`.
   - Raise the monitor limits of Keenable and Perplexity first: 100 by default, 304 needed. Step 4 needs the same flag.
     Context allows 100 monitors on its Developer plan and 1,000 on Pro.
   - Use `NEEDLE_WEBHOOK_BASE` with a stable URL: a temporary tunnel has no uptime promise, and a gap ends the run.
   - The terminal shows each step, per service its monitors and end time, and each minute the pages read.

| Command | Definition |
| --- | --- |
| `full` | 304 queries, 24 hours: the benchmark |
| `light` | 64 random queries, 4 hours: a quick check |
| `rescore <run>` | judges what is left and scores a finished run; `--offline` uses the cache only |
| `delete <run>` | deletes a run's monitors after a hard kill |

| Flag of `full` and `light` | Default | Definition |
| --- | --- | --- |
| `--engines` | all four | comma-separated services |
| `--sample` | off | a random sample of N queries, in proportion by query type |
| `--seed` | new each run | the random draw's seed, saved in the run folder to repeat it |
| `--minutes` | `1440` / `240` | how long the run lasts |
| `--monitor-limit` | each service's documented limit | raised limits, e.g. `keenable=304,perplexity=304` |
| `--dry-run` | off | check, create nothing |

Each run saves a folder `runs/<time>-<set>-<minutes>min-<id>/` with:

- `config.json`, `queries.jsonl`: the settings, seed, code revision and queries;
- `monitors.json`: monitor ids, start and end, failures;
- one raw file per service and `webhooks.jsonl`: every vendor record and webhook as received, with our time;
- `empty_runs.jsonl`: monitor runs that returned no pages;
- `pages.jsonl`, `judged.jsonl`, `stories.jsonl`: the fetched pages, the judge's verdicts and the update groups;
- `embeddings.jsonl`: an embedding of each relevant page, for the update groups;
- `results.json`, `stats.json`, `results.md`: one row per delivered page, the scores, and the results table.

The raw files are the full record: `rescore` recomputes everything else from them.

### The published run

The run behind the results is in [`data/runs/2026-12-08T235004-full-1440min-5d62/`](data/runs/2026-12-08T235004-full-1440min-5d62/):

- **As is:** `config.json`, `queries.jsonl`, `monitors.json`, `run.log`, `stats.json`, `results.md`.
- **In xz:** the raw files of all services, `webhooks.jsonl`, `empty_runs.jsonl`, `judged.jsonl`, `stories.jsonl`,
  `pages.jsonl` and `results.json`.
- **Left out:** page texts in `pages.jsonl` (each line keeps its URL, title, time and `text_chars`) and
  `embeddings.jsonl`. Scoring reads neither: verdicts and update groups are cached.
- **Names:** `news` in data keys and `stories.jsonl` are the updates; the `revision` in `config.json` is from the
  history before this release.

To recompute every number, with no network and no keys:

```bash
cp -r data/runs/2026-12-08T235004-full-1440min-5d62 /tmp/needle-run
xz -d /tmp/needle-run/*.xz
uv run needle-live-monitors rescore /tmp/needle-run --offline
```

`results.json`, `stats.json` and `results.md` come out identical to the published ones.

## Citation and license

Cite [NEEDLE](https://github.com/keenableai/needle#citation) and name the Live Monitors run you used. Code:
[MIT](LICENSE). Results: [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).
