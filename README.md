# rupe

Uruguayan state procurement in one local SQLite file, with read-only query tools for a shell, an MCP client or a chatbot.

Two public sources of ARCE (Compras Estatales) are joined, each publication once: the pages of the site, which a collector adds every day, and the yearly
open-data files of 2022 to 2025. The RUPE supplier register is loaded beside them. No server, no Supabase, and no network access except
`rupe collect --start`, which runs in one place only, as the service `rupe-loop` of spider1, at one request every 5 seconds
([docs/deploy-spider1.md](docs/deploy-spider1.md#the-collector)).

## Start from nothing

```bash
uv sync
export RUPE_DATA_DIR=data RUPE_RAW_DIR=/path/to/raw_storage     # the raw directory is only read
uv run rupe replay                                              # captured pages: scan, parse, suppliers
uv run rupe suppliers --csv rupe-noviembre-2026.csv             # the register, downloaded by hand
uv run rupe bulk --zip ocds-2025.zip                            # a yearly file, downloaded by hand; one call for each
uv run rupe stats
uv run rupe tool rupe_buyer_awards '{"buyer": "ute"}'
uv run rupe publish                                             # the copy without personal documents, which the HTTP server needs
RUPE_DB_PATH=data/public/rupe.db RUPE_MCP_TOKEN=... uv run rupe mcp --http 127.0.0.1:8765
```

Run `rupe publish` again after every load. `rupe mcp` without `--http` is a stdio server on the whole database, for its owner.

## Environment

| Variable | Default | What |
|---|---|---|
| `RUPE_DATA_DIR` | `data` | where the database and its copies live |
| `RUPE_RAW_DIR` | `RUPE_COLLECT_DIR` | directories with the captured pages, separated by `:`; only read |
| `RUPE_DB_PATH` | `<data>/rupe.db` | the database that the commands and the tools use |
| `RUPE_PUBLIC_DB_PATH` | `<data>/public/rupe.db` | where `rupe publish` writes |
| `RUPE_MCP_TOKEN` | none | bearer token of the HTTP server, 24 characters or more; needed beyond loopback |
| `RUPE_MCP_ALLOWED_HOSTS` | none | extra host names, separated by commas |
| `RUPE_MCP_MAX_RESULT_CHARS` | 200,000 over HTTP | longest result; the deployment sets 60,000 |
| `RUPE_MASK` | `1` | the masking of the numbers of natural persons, in `rupe publish` and in the tools. Only `0` turns it off, for a private deployment: [docs/querying.md](docs/querying.md#without-the-masking) |
| `RUPE_MASK_CI` | off | `1` masks C.I. numbers over stdio too |
| `RUPE_SQL_TIMEOUT` | `10` | seconds for a query |
| `RUPE_COLLECT_DIR` | `<data>/raw` | where the collector writes its pages |
| `RUPE_REQUEST_DELAY` | see `rupe collect --help` | seconds between its requests |
| `RUPE_SITE` | the site of ARCE | its address, for tests |

## Tests

```bash
uv run pytest          # tests/local: invented data, no network
```

[docs/catalog/cases.json](docs/catalog/cases.json) has 25 questions for a chatbot, each with the query that gives the right answer. The tests run every query on an
invented database. To grade a bot, run the recipes on the live one, ask the questions and compare by the rules in `about`; this repo has no program for that.

## Documents

- [docs/querying.md](docs/querying.md): tables, views, tools, how to read the money, what is never served
- [docs/bot-instructions.md](docs/bot-instructions.md): instructions for a chatbot that uses the tools
- [docs/bulk.md](docs/bulk.md): the yearly files against the pages, and how they are joined
- [docs/coherence.md](docs/coherence.md): conventions shared with the resoluciones project
- [docs/deploy-spider1.md](docs/deploy-spider1.md): where it runs and how to run it again
- [docs/plan.md](docs/plan.md): sources by period, what the site says about automated access, and what the collector asks for

## Data

Published by ARCE on the [open-data catalogue](https://catalogodatos.gub.uy/) and on [Compras Estatales](https://www.comprasestatales.gub.uy/). This project is not theirs.

## Legacy

`pipeline/`, `apps/`, `sql/`, `samples/`, `requirements.txt`, `tests/test_*.py` and every script but `scripts/collect_loop.sh` are the first version, on Postgres and Supabase. It is retired,
nothing in `rupe/` imports it, and some of its jobs exist only on the branch `spider1-wip-2026-04`. [docs/analytics_v1.md](docs/analytics_v1.md) describes its views.
