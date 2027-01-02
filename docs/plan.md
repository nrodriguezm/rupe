# Plan

## State (2027-01-01)

- ARCE's yearly files of 2022 to 2025 are loaded and joined with the pages: 450,661 outcomes. The file of 2023 lacks 10 to 31 October. [bulk.md](bulk.md) has the comparison and the checks.
- Raw detail pages of publications dated 2024-01-02 to 2026-04-13 are parsed into SQLite (79,841 publications).
- The RUPE register of November 2026 is loaded (118,726 rows).
- The query tools run on spider1, and a chatbot reaches them over the internet with a token: [deploy-spider1.md](deploy-spider1.md).
- The collector runs since 2027-01-02, with the owner's approval: [deploy-spider1.md](deploy-spider1.md#the-collector). It fills 2026 and then adds each day.

## Sources, by period

| Period | Base | What is still needed |
|---|---|---|
| Closed years with a file (2022 to 2025) | the file | nothing. Do not crawl them again: the 9,752 calls without outcome have none in the files either |
| 2026 | pages: what the collector has read (`recoleccion_tramos`; by month, `cobertura_mensual`) | the 2026 file, due in January or February 2027 (not there on 2027-01-02). It brings the extensions and the lines after number 100 |
| Current year | the collector | see below |
| Before 2022 | nothing loaded | the same dataset has a file per year since 2002; each takes under a minute and about 230 MB |

**Two lists.** Checked on the real site on 2027-01-02. `tipo-pub/ALL`, which the old collector used, lists the purchases with a published call, by the day of the **call**: a quarter of the outcomes.
`tipo-pub/ADJ` lists every outcome by its own day, with or without a call. For 12 November 2025 it gives 413 of the 448 outcomes of the yearly file, and nothing that the file lacks; the others
are mostly extensions, which are not listed. The OCDS service (`/ocds/rss/yyyy/mm`) was not used.

**What the collector gives that the files do not:** new days before the yearly file, losing bidders, objects, totals with taxes, and later adjustments of past awards.

## Next

1. Ask ARCE for the outcomes of 10 to 31 October 2023, and whether `i410825` of OSE was loaded twice. Look at the resolutions of `i409906` and `i412640` of UTE.
2. Look for the 2026 file in January and February 2027, and load it.
3. Keep testing the chatbot, which has both tool sets, with [the catalog](catalog/cases.json).
4. Each January and February look for the file of the year before: `rupe bulk --zip FILE --source-url URL --downloaded DATE`.
5. The register is monthly: download the new CSV from its dataset page and run `rupe suppliers --csv FILE --source-url URL --downloaded DATE`, then `rupe export-ruts`.
6. Extensions: their pages are not asked for, and their lines would need checking against what they repeat.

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
| `new` | The RSS of calls of each day since `--from`, then the pages that are not stored, and the stored ones modified since (a call whose outcome came out). The last 7 days are listed again every day. A list of 1,000 may be cut: it is asked for in halves |
| `outcomes` | The same with the RSS of outcomes: purchases without a call, and outcomes of old calls |
| `open` | Calls without outcome, 30 days after their closing date (`--open-after`) and 45 days after they were last seen (`--open-every`). Each time one is still open the wait doubles (90, 180, 360 days); after 4 times it is left alone. Not in the loop: `outcomes` finds them |
| `lines` | Publications with more than 100 lines, with `--line-pages`: the first page again and `/consultas/items/id/<id>/page/<n>`. **The site answers a redirect to them** outside a browser session, so they are not asked for and those publications keep their first 100 lines (`lineas_faltantes`) |
| `extensions` | Pages of contract extensions and renewals. Not in the default steps: `--steps extensions` |

Manners, all tested:

- one process (lock file), one request at a time, 5 seconds from the end of an answer to the next request, also between runs. `--delay` raises it;
  under 3 it refuses to run. A longer `Crawl-delay` in robots.txt wins.
- robots.txt is read at the start of each run. A disallowed path, or no robots.txt at all, refuses the run; the second can be accepted with
  `--accept-missing-robots`, which the loop has: the site publishes none (read again on 2027-01-02).
- 401, 403, 429, a challenge page or 5 strange answers in a row stop the run at once. The next one cannot start before 2, 12 or 48 hours
  (or `Retry-After`), even by hand. The loop ends for good after three blocks in a row. Nothing tries to get around a block.
- 5xx and timeouts: four attempts, waiting 1, 5 and 15 minutes, then the run ends.
- User-Agent `Mozilla/5.0 (compatible; generic-collector/1.0)`; no cookies; redirects are not followed.

State is in `~/rupe-data/collector.db`: days listed, queue, last fetch of each page. Stopping at any moment is safe. Pages go to
`~/rupe-data/raw/{detail,items,ampliaciones}/yyyy/mm/dd/`; the OpenClaw directory is mounted read-only. `rupe replay` reads both.

In the address of a list the date and the hour are separated by a space (`%20`). With a `+`, as the old collector wrote it, the site ignores the range and answers the latest 1,000. The run noticed it and stopped.

Extension pages are stored but not parsed: their lines must not be added to the awards without knowing what they repeat.

### The supervised test of 2027-01-02

On a copy of the database, before the loop was started. Outcomes of 2 April 2025, fetched again: the list has 107 of the 121 of the yearly file, and the 96 compared (73 of them without a call)
have the same date, suppliers, number of lines and amount. The 23 that were here already as pages came out identical, field by field. In the pages with a printed total and all their lines, the
lines add up to it in every one.
