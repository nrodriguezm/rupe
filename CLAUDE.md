# CLAUDE.md: rupe

Guidance for agents working in this repo. [README.md](README.md) has the commands, the environment variables and the list of documents.

## Rules

- The live code is the `rupe/` package: SQLite, no Supabase. Tests: `uv run pytest` (`tests/local`, invented data only).
- Public repo: no secrets, no C.I. numbers or RUTs of persons, and no new names of private individuals, in code, tests, docs or commits.
- The collector runs on spider1 and nowhere else: service `rupe-loop`, approved by the owner on 2027-01-02, one request every 5 s. Never run `rupe collect --start`
  on another machine, nor beside the loop, nor faster. If the site blocks it, it stops: never work around a block. Any other request to a government site needs the
  owner's approval.
- Two sources (pages of the site, ARCE's yearly files) are joined in `compras` and `v_adjudicaciones`. Never add the tables of one to the other's.
- A new table goes in `PUBLIC_TABLES` or `INTERNAL_TABLES` of `rupe/tools/core.py`. The HTTP server serves only the copy of `rupe publish`.
- Natural persons: `posible_persona_fisica()` in `rupe/transforms/documentos.py` decides; over-flagging is the safe side. A flagged supplier keeps its name and loses its RUT in
  the served copy, unless `RUPE_MASK=0` (private deployments; the default masks, and both modes are tested). A new column that can hold a document number must be handled in `rupe/jobs/publish.py`, with a test.
  `documento_tipo`, `documento_numero`: filled only there, and only with `RUPE_MASK=0`.
- Tool results only gain fields: a chatbot depends on them.

## Where things are

| Path | What |
|---|---|
| `rupe/jobs/` | one module for each command |
| `rupe/parsers/`, `rupe/transforms/` | pages to rows; names, amounts, documents |
| `rupe/sql/schema.sql` | tables and views, applied by `rupe/db.py` when a command opens the database |
| `rupe/tools/core.py` | the seven tools, one registry for shell, MCP and Python |
| `rupe/collector/`, `rupe/jobs/collect.py`, `scripts/collect_loop.sh` | the collector and its loop |
| `rupe/jobs/recoleccion.py`, `rupe/jobs/cobertura.py` | which days it read whole, and how much of each month is loaded, for the coverage that the tools declare |
| `docs/bot-instructions.md` | what the chatbot reads: under 18,000 characters, and every query in it is tested |
| `docs/catalog/cases.json` | questions to test the chatbot; the rules are in its `about` |

## Deployment

`docs/deploy-spider1.md`. On that machine the work directory is `~/rupe`; `~/.openclaw/workspace/rupe` is a read-only source of raw files.
After a change to the tables or to the rule for persons: stop `rupe-loop`, build the image, `rupe suppliers`, `rupe export-ruts`, `rupe publish`, `up -d rupe-mcp`, and start the loop again (`--profile loop up -d rupe-loop`).

## Legacy

`pipeline/`, `apps/`, `sql/` and most of `scripts/` are the retired Postgres version. Do not extend them, and `rupe/` must not import them.
