# Plan

## State (2026-12-31)

- Raw detail pages of publications dated 2024-01-02 to 2026-04-13 are parsed into SQLite (79,841 publications).
- The query tools run on spider1, loopback only. No chatbot uses them yet.
- Nothing is collected since mid-April 2026. **No collector runs, and none is written.**

## Next

1. RUPE register: download the monthly CSV by hand and run `rupe suppliers --csv FILE`. The expected columns come from another
   project's fixture (`pais_prov;identificacion_prov;denominacion_social_prov;domicilio_fiscal;localidad_prov;departamento_prov;estado_prov`);
   a different header is refused, not guessed. Never tried with the real file.
2. Incremental collector (below), after the owner approves it.
3. Load both tool sets in the chatbot.
4. The missing pages: lines beyond the first 100 (`paginas_items > 1`) and contract extensions (`relaciones.relacionada_id`).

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

## What the new collector needs

Endpoints the old code used on `www.comprasestatales.gub.uy` (from the code, not checked now):

| Use | Path |
|---|---|
| Discovery by date | `/consultas/rss/tipo-pub/ALL/tipo-fecha/PUB/orden/ORD_PUB/tipo-orden/DESC/rango-fecha/<from>_<to>` |
| Discovery, paged HTML | `/consultas/buscar/<same filters>` + `/page/<n>` |
| Detail | `/consultas/detalle/id/<id>` |
| Lines beyond 100 | `/consultas/items/id/<id>/page/<n>` (seen in the pages, never fetched) |

Before the first request:

1. Read `robots.txt` and the terms of use of the site, and write down here which of these paths are allowed. If the detail or
   search paths are disallowed, stop and ask the owner; look for the open-data export instead.
2. For the register: the catalogue's `/api/` path is reported as disallowed by its robots.txt, and the old
   `rupe_ckan.py` used it. Do not use it.

Design:

- One process, one connection, an honest User-Agent, **one request every 5 seconds**, night hours for the catch-up. Back off for
  an hour on 403, 429 or a challenge page; stop after three in a row and report.
- Volume: about 100 publications a day. The gap from mid-April to December 2026 is in the order of 25,000 pages, about 35 hours.
- Discover by publication date, one day at a time, oldest first, and log each finished day in a table (`collector_days`), so a
  restart continues at the first unfinished day. Always re-read the last 7 days.
- Fetch again the calls without outcome, at 30, 90 and 180 days after the closing date.
- Save pages in the same layout under a directory of this project (`RUPE_RAW_DIR` takes one root, so first copy or link the old
  files next to the new ones, or teach `scan` several roots). Never write in the OpenClaw workspace.
- Then `rupe replay`: it only parses new captures and keeps the latest of each publication.
