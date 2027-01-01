# CLAUDE.md — rupe

Guidance for agents working in this repo. See `README.md` for the full command
reference and `docs/plans/` for design docs.

## Current state (read this first)

- The live code is the `rupe/` package: SQLite, no Supabase. See `README.md`, `docs/querying.md`, `docs/coherence.md`,
  `docs/bulk.md`, `docs/deploy-spider1.md` and `docs/plan.md`. Tests: `uv run pytest` (`tests/local`, invented fixtures only).
- `pipeline/`, `apps/`, `scripts/` and the spider1 section below describe the legacy Postgres pipeline. `rupe/` must not import it.
- Two sources (pages of the site, ARCE's yearly files) are joined in `compras` and `v_adjudicaciones`. Never add the tables of one to the other's.
- A new table goes in `PUBLIC_TABLES` or `INTERNAL_TABLES` of `rupe/tools/core.py`. The HTTP server serves only the copy of `rupe publish`.
- Do not request anything from government sites without the owner's approval (`docs/plan.md`). `rupe collect` only prints a plan; never add
  `--start`, nor start the service `rupe-collect`, without it.
- On spider1 the work directory is `~/rupe`. `~/.openclaw/workspace/rupe` is a read-only source of raw files; its uncommitted
  work was saved in the branch `spider1-wip-2026-04`.
- Public repo: no secrets, no C.I. numbers, no names of private individuals in code, tests, docs or commits.

## Orientation (legacy)

- **What this is:** pipeline to ingest, normalize, score, and assign Uruguay
  public procurement opportunities (ARCE/Compras Estatales + RUPE datasets) into
  Supabase/Postgres.
- **Multi-agent hub:** cross-project state lives in the Obsidian `ideas` vault
  under `openclaw/` (see `docs/plans/2026-04-13-obsidian-multiagent-hub-design.md`).
  Check `openclaw/index.md` and `openclaw/projects/rupe.md` first — the project
  page is the source of truth for paths, jobs, and infra. Append a dated,
  signed status entry there after meaningful changes.

## spider1 (remote host) — access

`spider1` is the openclaw host that runs the pipeline on a schedule.

| Item | Value |
|---|---|
| Host | `spider1` (openclaw host on the LAN; IP in the Obsidian infra table) |
| Remote workspace | `spider1:/home/nrodriguezm/.openclaw/workspace/rupe` |
| Local checkout | `/home/nrodriguezm/claw/rupe` |
| Openclaw gateway | port `18789`, loopback-only (v2026.2.19); `18791` planned |
| Database | Supabase — `DATABASE_URL` in the **remote** `.env` |
| Raw storage | Supabase Storage bucket `rupe-raw` |

- Reach spider1 over SSH on the LAN: `ssh nrodriguezm@spider1` (resolve the
  hostname via your SSH config / `/etc/hosts`; the LAN IP lives in the Obsidian
  `openclaw/index.md` infra table, not in this public repo).
- The gateway is bound to loopback on the host — reach it from spider1 itself,
  or via an SSH tunnel (`ssh -L 18789:127.0.0.1:18789 …`), not directly over
  the LAN.
- **Credentials never live in this repo or the Obsidian vault.** They stay in
  the host `.env` (git-ignored). Reference paths/names only.

## spider1 — tips

- **The remote workspace can be ahead of `origin/main`.** As of 2026-04-13 it
  had uncommitted work (schema changes + new jobs: backfill, pdf summaries,
  specs extract, archive extract, monitoring). Before starting remote work:
  `cd ~/.openclaw/workspace/rupe && git status && git log --oneline -5` and
  reconcile with `origin/main` first — don't overwrite unpushed work.
- Confirm the gateway is alive before relying on it:
  `docker ps` / check "Up …" for the openclaw container on spider1.
- Cron drives the pipeline (see README "Suggested cron schedule"). If cron is
  unavailable, the background loop is `scripts/start_fetch_loop.sh`.
- Run jobs from the workspace root inside the venv:
  `cd ~/.openclaw/workspace/rupe && . .venv/bin/activate && python pipeline/jobs/run_<job>.py`.
- Logs land in `logs/` (git-ignored); the nohup loop writes `logs/nohup-loop.out`.
- After changing remote state, log it in the Obsidian `rupe.md` status log
  signed `rupe-agent@spider1`.
