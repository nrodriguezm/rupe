# Plan

## State (2027-01-01)

- ARCE's yearly files of 2022 to 2025 are loaded and joined with the pages: 450,661 outcomes. The file of 2023 lacks 10 to 31 October. [bulk.md](bulk.md) has the comparison and the checks.
- Raw detail pages of publications dated 2024-01-02 to 2026-04-13 are parsed into SQLite (79,841 publications).
- The RUPE register of November 2026 is loaded (118,726 rows).
- The query tools run on spider1, and a chatbot reaches them over the internet with a token: [deploy-spider1.md](deploy-spider1.md).
- Nothing is collected since mid-April 2026. The collector is written and tested against a fake site, and **has never made a request
  to the real one**. The owner decides whether it runs.

## Sources, by period

| Period | Base | What is still needed |
|---|---|---|
| Closed years with a file (2022 to 2025) | the file | nothing. Do not crawl them again: the 9,752 calls without outcome have none in the files either |
| 2026 | pages, only purchases with a call, until 13 April | the 2026 file, due in January or February 2027. It brings every outcome of the year, and those of the calls captured here |
| Current year | the collector | see below |
| Before 2022 | nothing loaded | the same dataset has a file per year since 2002; each takes under a minute and about 230 MB |

**The collector does less than it seemed.** It lists publications with the same address as the old one (`/consultas/rss/tipo-pub/ALL/...`), and the old one only brought purchases with a call, a
quarter of the outcomes. Before relying on it for the current year, look at whether the site has a list of the purchases without a call, or use ARCE's OCDS service
(`/ocds/rss/yyyy/mm` and one request per release, on the same host: about 400 a day), which its policy says includes them. Both need the owner's approval.

**What the collector gives that the files do not:** new days before the yearly file, losing bidders, objects, totals with taxes, and later adjustments of past awards.

## Next

1. Ask ARCE for the outcomes of 10 to 31 October 2023, and whether `i410825` of OSE was loaded twice. Look at the resolutions of `i409906` and `i412640` of UTE.
2. The owner decides: wait for the 2026 file and load it (recommended), and whether the collector runs for 2027 in the meantime.
3. Keep testing the chatbot, which has both tool sets, with [the catalog](catalog/cases.json).
4. Each January and February look for the file of the year before: `rupe bulk --zip FILE --source-url URL --downloaded DATE`.
5. The register is monthly: download the new CSV from its dataset page and run `rupe suppliers --csv FILE --source-url URL --downloaded DATE`, then `rupe export-ruts`.
6. Look at the first further page of lines and at the first extension page that are fetched: their layouts are assumed (below).

## What the sites say about automated access (read on 2027-01-01)

- `catalogodatos.gub.uy/robots.txt`: `Disallow: /api/`, `Crawl-Delay: 10`, and a comment that dataset pages, resources and downloads
  "siguen permitidas". The download links of the dataset page are allowed; the CKAN API is not.
- `www.comprasestatales.gub.uy/robots.txt`: **there is none**. The address answers `301` to ARCE's page on gub.uy, like the home page does. So
  no path is disallowed (`/consultas/rss/`, `/consultas/buscar/`, `/consultas/detalle/id/<id>`, attachments) and no delay is given, but nothing
  is expressly allowed either.
- [ARCE's terms of use](https://www.gub.uy/agencia-reguladora-compras-estatales/terminos-y-condiciones-de-uso), linked from every publication page,
  do not mention robots, scraping or automated downloads. They allow use "directamente o a través de una aplicación informática", state that the
  information is public unless said otherwise, and forbid uses that may "dañar, inutilizar, sobrecargar, deteriorar o impedir la normal
  utilización del Portal". Hence the slow pace.

## What the old collector did

- `run_rss_etl.py`: the RSS feed of recent publications every 30 minutes, into Postgres.
- `run_backfill_month.py YEAR MONTH`: the RSS feed for a date range of one month.
- `run_backfill_month_paginated.py YEAR MONTH`: walked the HTML search results of one month page by page until three pages in a
  row repeated, collected the ids, then fetched the detail page of each id not yet in Postgres.
- `run_capture_raw_details.py`: fetched again, and saved under `raw_storage/detail/<capture date>/<id>-<hash>.html`, the detail of
  ids without a snapshot. These files are what `rupe replay` reads.
- `run_attachment_ingest.py`: downloaded attachments.
- The 24 h / 48 h scripts looped over the twelve months of 2025 and 2024 until no id was missing. They used a browser-like
  User-Agent, no delay between requests inside a job, and never read robots.txt. Do not run them again as they are.
- Captures are one-off: a call captured before its award was never fetched again. 9,752 calls of 2024 and 2025 have no
  outcome here; the yearly files have none for them either.

## The collector: `rupe collect`

Code: `rupe/jobs/collect.py`, `rupe/collector/`, `scripts/collect_loop.sh`. Tests: `tests/local/test_collect.py`.

**Without `--start` it makes no request**: it prints the days, pages, hours and megabytes of what it would do.

| Step | What it fetches |
|---|---|
| `new` | The RSS of each publication day since `--from`, then the pages that are not stored, and the stored ones modified since (a call whose outcome came out). The last 7 days are listed again every day. A list of 1,000 may be cut: it is asked for in halves |
| `open` | Calls without outcome, 30 days after their closing date (`--open-after`) and 45 days after they were last seen (`--open-every`). Each time one is still open the wait doubles (90, 180, 360 days); after 4 times it is left alone |
| `lines` | Publications with more than 100 lines: the first page again and `/consultas/items/id/<id>/page/<n>` |
| `extensions` | Pages of contract extensions and renewals. Not in the default steps: `--steps extensions` |

Manners, all tested:

- one process (lock file), one request at a time, 5 seconds from the end of an answer to the next request, also between runs. `--delay` raises it;
  under 3 it refuses to run. A longer `Crawl-delay` in robots.txt wins.
- robots.txt is read at the start of each run. A disallowed path, or no robots.txt at all, refuses the run; the second can be accepted with
  `--accept-missing-robots`, which is **the owner's decision** and is needed today.
- 401, 403, 429, a challenge page or 5 strange answers in a row stop the run at once. The next one cannot start before 2, 12 or 48 hours
  (or `Retry-After`), even by hand. The loop ends for good after three blocks in a row. Nothing tries to get around a block.
- 5xx and timeouts: four attempts, waiting 1, 5 and 15 minutes, then the run ends.
- User-Agent `Mozilla/5.0 (compatible; generic-collector/1.0)`; no cookies; redirects are not followed.

State is in `~/rupe-data/collector.db`: days listed, queue, last fetch of each page. Stopping at any moment is safe. Pages go to
`~/rupe-data/raw/{detail,items,ampliaciones}/yyyy/mm/dd/`; the OpenClaw directory is mounted read-only. `rupe replay` reads both.

Assumptions to check on the first pages, because these were never seen: that a further page of lines has the same boxes as the first (if not, it is
counted as `unreadable` and the publication keeps its 100 lines), and that the RSS filter by date still works (if not, the run stops). Extension
pages are stored but not parsed: their lines must not be added to the awards without knowing what they repeat.

### How to start it

```bash
cd ~/rupe && git pull --ff-only
C="docker compose -f deploy/spider1/docker-compose.yml"
$C build rupe-job
$C run --rm rupe-job rupe collect --steps new,open,lines          # the plan; this container has no network

# a first look: one day, 20 requests, two minutes
$C run --rm rupe-collect rupe collect --start --steps new --from 2026-04-14 --to 2026-04-14 --max-requests 20 --accept-missing-robots

# the loop, until it is up to date and then once a day
RUPE_COLLECT_OPTIONS=--accept-missing-robots $C --profile collect up -d rupe-collect
$C --profile collect stop rupe-collect                            # log: ~/rupe-data/logs/collect.log
```

Plan computed on 2027-01-01 (5 s between requests, 0.7 s assumed per answer, 17 kB per page):

| Work | Requests | Time | Disk |
|---|---|---|---|
| Gap since 2026-04-13: 264 days listed, about 25,300 pages (96 a day) | 25,600 | 40 h | 430 MB |
| Calls without outcome: 12,710 (2,958 without those of 2024 and 2025) | 12,710 | 20 h | 216 MB |
| Missing lines of 193 publications | 458 | 1 h | 8 MB |
| All of it | 38,700 | 61 h | 0.65 GB |
| Extensions (optional): 7,493 | 7,493 | 12 h | 127 MB |

The second row is the most it can be: outcomes published in the gap are found by the first. Afterwards, some 100 pages a day, 10 minutes.
`--max-gb` (20) stops it if the directory grows out of proportion.
