# Plan

## State (2027-01-01)

- Raw detail pages of publications dated 2024-01-02 to 2026-04-13 are parsed into SQLite (79,841 publications).
- The RUPE register of November 2026 is loaded (118,726 rows).
- The query tools run on spider1, loopback only. No chatbot uses them yet.
- Nothing is collected since mid-April 2026. The collector is written and tested against a fake site, and **has never made a request
  to the real one**. The owner decides whether it runs.

## Read this before crawling: there is an official bulk download

ARCE publishes the same calls and awards as open data, in the OCDS format. Found on 2027-01-01 from public documentation; nothing was
downloaded, so the contents below are what ARCE documents, not something checked here.

| Channel | What | Cost |
|---|---|---|
| [Datos Históricos de Compras](https://catalogodatos.gub.uy/dataset/arce-datos-historicos-de-compras), open-data catalogue | One ZIP per year, 2002 to 2025, with one JSON of calls (`l-mm-yyyy`) and one of awards (`a-mm-yyyy`) per month: "toda la información histórica sobre las compras y contrataciones del Estado que han sido publicadas en el sitio web de ARCE, independientemente de su origen" | one download per year |
| [OCDS service](https://www.gub.uy/agencia-reguladora-compras-estatales/datos-y-estadisticas/datos/open-contracting) on the procurement host | `/ocds/rss/yyyy/mm` lists the releases of a month, each with the address of its JSON, in real time | one request per release, like crawling |

- Awards carry the supplier: ARCE's mapping sheet fills `awards/suppliers/id` and `parties/identifier/id` with the type and number of its
  document (so the RUT, and C.I. numbers too: they need the same care as here), plus lines, quantities, unit prices and currency.
- `ocid` is `ocds-yfs5dr-<id>`, with the id used here: joining needs no guessing.
- The ZIP of a year is published at the start of the next one (2025: 19 January 2026). The one of 2026, due in January 2027, would
  cover the whole gap since April. Those of 2024 and 2025, already there, would tell which of the 9,752 calls without outcome had one.
- Not in the service, according to its publication policy: framework agreements, centralized purchases, extensions and renewals. Whether
  the yearly files have them is not stated.

**Recommendation:** load 2024 and 2025 from the ZIPs, compare them with what is here, wait for 2026, and use the collector only for what
they lack and for the current year, about 100 pages a day.

## Next

1. The owner decides between the bulk files, the collector, or both (above).
2. Load both tool sets in the chatbot.
3. The register is monthly: download the new CSV from its dataset page and run `rupe suppliers --csv FILE --source-url URL --downloaded DATE`.
4. Look at the first further page of lines and at the first extension page that are fetched: their layouts are assumed (below).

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
- Captures are one-off: a call captured before its award was never fetched again. That is why 9,752 calls of 2024 and 2025 have no
  outcome here, which does not mean that they had none.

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
| Calls without outcome: 12,710 | 12,710 | 20 h | 216 MB |
| Missing lines of 193 publications | 458 | 1 h | 8 MB |
| All of it | 38,700 | 61 h | 0.65 GB |
| Extensions (optional): 7,493 | 7,493 | 12 h | 127 MB |

The second row is the most it can be: outcomes published in the gap are found by the first. Afterwards, some 100 pages a day, 10 minutes.
`--max-gb` (20) stops it if the directory grows out of proportion.
