# spider1

| Item | Value |
|---|---|
| Repo | `~/rupe` (https clone, read-only use; push from the workstation) |
| Data | `~/rupe-data/rupe.db` |
| Raw files | `~/.openclaw/workspace/rupe/raw_storage`, mounted read-only, and `~/rupe-data/raw` (the collector's) |
| Served copy | `~/rupe-data/public/rupe.db`, made by `rupe publish`: the only file that `rupe-mcp` sees |
| Register files | `~/rupe-data/rupe-register/` |
| Yearly files | `~/rupe-data/bulk/` |
| Export for the sister project | `~/rupe-data/export/ruts.csv` |
| Collector | container `rupe-loop`: [below](#the-collector) |
| Query server | container `rupe-mcp`, `127.0.0.1:8792`, path `/mcp`, bearer token in `~/rupe/deploy/spider1/.env` (mode 600). Published on the internet, with the owner's approval, by a Tailscale Funnel on port 10000 (set up with sudo, outside this repo): the public host name is in `RUPE_MCP_ALLOWED_HOSTS` |
| Backups | `~/rupe-data/backup/` |

```bash
cd ~/rupe && git pull --ff-only
C="docker compose -f deploy/spider1/docker-compose.yml"
$C build rupe-job
$C run --rm rupe-job rupe replay --year 2026     # scan + parse + suppliers, 15 s
$C run --rm rupe-job rupe replay                 # every year, under a minute; a repeat only checks for new files
$C run --rm rupe-job rupe parse --force          # after a parser change
$C run --rm rupe-job rupe suppliers --csv /data/rupe-register/FILE --source-url URL --downloaded DATE    # a new month
$C run --rm rupe-job rupe bulk --zip /data/bulk/ocds-2025.zip --source-url URL --downloaded DATE      # a yearly file, 45 s
$C run --rm rupe-job rupe compare                # the files against the pages
$C run --rm rupe-job rupe files                  # index of attachment files
$C run --rm rupe-job rupe export-ruts             # ruts.csv for the sister project, in ~/rupe-data/export
$C run --rm rupe-job rupe publish                # after every load, or the server keeps the old data: 30 s, 700 MB, needs 1.5 GB free
$C run --rm rupe-job rupe stats
$C up -d rupe-mcp                                # start, or restart after a build
```

**The server answers only from the copy of `rupe publish`.** With the default setting, the copy has no table of personal documents, no table of raw files or runs, no C.I. number in
its texts, and no RUT of a possible natural person. `rupe publish` prints how many it took out (`hidden_ruts`, `hidden_rut_rows`). The container mounts only that directory, read-only, with 1 GB of memory and no writable disk. A new copy is used from the next query, without a restart.
Without a copy the server does not start.

**Masking.** `RUPE_MASK=0` in `deploy/spider1/.env` turns it off in the three services (the owner's decision of 2027-01-02: this deployment is internal). Without that line, or with any other value, the paragraph above applies. After a change: build, recreate `rupe-loop`, which publishes too,
`rupe publish`, and `up -d --force-recreate rupe-mcp`. What changes: [querying.md](querying.md#without-the-masking).

## The collector

Container `rupe-loop` (`scripts/collect_loop.sh`), started on 2027-01-02 with the owner's approval. It is the only thing that talks to the procurement site: one request at a time, 5 seconds
after the end of the last answer. It goes on by itself after a restart of the container or of the machine.

1. The calls published since 2026-04-01, and the pages of those purchases.
2. Every outcome published since 2026-01-01, with a call or without one.
3. The calls of 1 January to 31 March 2026, and then the same again once a day: the last 7 days are listed again.

Every 2,000 requests (three hours) it runs `rupe replay`, `rupe export-ruts` and `rupe publish`, so the server shows the new pages without a restart.

```bash
C="docker compose -f deploy/spider1/docker-compose.yml"
docker exec rupe-loop rupe collect --status            # what it does, days read, pages left, pages in 24 hours; `healthy`
tail -f ~/rupe-data/logs/collect.log
$C --profile loop stop rupe-loop                       # at any moment; nothing is lost
$C --profile loop up -d rupe-loop                      # start, or restart after a build
$C run --rm rupe-job rupe collect                      # the plan: requests and hours left. This container has no network
RUPE_OUTCOMES_FROM= $C --profile loop up -d rupe-loop  # only purchases with a call (put it in .env to keep it)
```

State: `~/rupe-data/collector.db` (days read, queue, last request of each page), `logs/loop.state`, `logs/collect.log`. Pages: `~/rupe-data/raw/detail/yyyy/mm/dd/`, never deleted; it stops
at 20 GB (`--max-gb`).

**When it is unhealthy.** `loop.state` starting with `stopped` means that it gave up: three blocks in a row, a refusal (robots.txt, disk) or eight failures in a row. It stays so over restarts,
without a request, until somebody reads `logs/collect.log` and removes `~/rupe-data/logs/loop.stopped`. After a block do not remove it before asking the owner, and never raise the rate or change the
User-Agent. Do not run `rupe collect --start` by hand beside it (a lock refuses it).

Stop it before `rupe bulk`, `rupe suppliers` or any job that writes the database. When the yearly file of 2026 is loaded it replaces nothing of the pages: `unify.py` joins them, and `RUPE_OUTCOMES_FROM`
can move to 2027-01-01.

## Other notes

The job container has no network. The container listens on loopback only: nothing but the funnel makes it public, and `docker compose stop rupe-mcp` takes it off (the address
then answers 502).
The database can be deleted and rebuilt from the raw files, the yearly files and the register CSV at any time; the opaque references of personal documents (`P-<n>`) may
then change.

## A change that moves the code and the database together

For a new version whose views or tables differ from the database in use. Done this way on 2027-01-01, when the yearly files were loaded.

```bash
cd ~/rupe && $C stop rupe-mcp && git pull --ff-only && $C build rupe-job
python3 - <<'PY'                                  # a copy that is right even if something has the database open
import datetime, os, sqlite3
d = os.path.expanduser("~/rupe-data/")
sqlite3.connect(d + "rupe.db").backup(sqlite3.connect(d + f"backup/rupe-{datetime.date.today()}.db"))
PY
B=https://catalogodatos.gub.uy/dataset/5203d170-e9ec-44d3-b09c-c0ef02270cc9/resource
$C run --rm rupe-job rupe bulk --zip /data/bulk/ocds-2022.zip --downloaded 2027-01-01 --source-url $B/703fc3f1-c251-4f43-a1d5-11380fa741f6/download/ocds-2022.zip
$C run --rm rupe-job rupe bulk --zip /data/bulk/ocds-2023.zip --downloaded 2027-01-01 --source-url $B/e4de0c01-285a-4ba2-ba9c-bc5411cacd5e/download/ocds-2023.zip
$C run --rm rupe-job rupe bulk --zip /data/bulk/ocds-2024.zip --downloaded 2027-01-01 --source-url $B/12508c0e-6857-406b-8aca-a63e66920e9f/download/ocds-2024.zip
$C run --rm rupe-job rupe bulk --zip /data/bulk/ocds-2025.zip --downloaded 2027-01-01 --source-url $B/cb26fe02-3bc2-4d79-95f3-a9d8d502134a/download/ocds-2025.zip
$C run --rm rupe-job rupe export-ruts
$C run --rm rupe-job rupe publish
$C up -d rupe-mcp
```

`rupe bulk` rebuilds the suppliers and the unified tables at the end: `rupe suppliers` is not needed after it. When only the rules changed
(names, natural persons, `unify.py`), `rupe suppliers` alone is enough. In a script sent over ssh use `run -T ... </dev/null`: `docker compose run` reads the rest of the script.

## Changing the token

Write a new random value of 32 or more characters in `RUPE_MCP_TOKEN` of `.env` (keep the other lines and mode 600), run `$C up -d rupe-mcp`, and give the same value
to the clients. Check that the old one gets 401, on loopback and on the public address. A request from a machine of the tailnet to the public name does not go through
the funnel: resolve the name with an outside resolver and use `curl --resolve`.
