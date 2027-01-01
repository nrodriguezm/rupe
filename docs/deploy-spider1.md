# spider1

| Item | Value |
|---|---|
| Repo | `~/rupe` (https clone, read-only use; push from the workstation) |
| Data | `~/rupe-data/rupe.db` |
| Raw files | `~/.openclaw/workspace/rupe/raw_storage`, mounted read-only, and `~/rupe-data/raw` (the collector's, when it runs) |
| Served copy | `~/rupe-data/public/rupe.db`, made by `rupe publish`: the only file that `rupe-mcp` sees |
| Register files | `~/rupe-data/rupe-register/` |
| Yearly files | `~/rupe-data/bulk/` |
| Export for the sister project | `~/rupe-data/export/ruts.csv` |
| Collector | service `rupe-collect`, **not started**: [plan.md](plan.md) |
| Query server | container `rupe-mcp`, `127.0.0.1:8792`, path `/mcp`, bearer token in `~/rupe/deploy/spider1/.env` (mode 600) |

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

**The server answers only from the copy of `rupe publish`.** The copy has no table of personal documents, no table of raw files or runs, and no C.I. number in
its texts. The container mounts only that directory, read-only, with 1 GB of memory and no writable disk. A new copy is used from the next query, without a restart.
Without a copy the server does not start.

The job container has no network. The server must not be published (no tailscale serve / funnel) without the owner's approval.
The database can be deleted and rebuilt from the raw files, the yearly files and the register CSV at any time; the opaque references of personal documents (`P-<n>`) may
then change.

## Once, when the yearly files are merged

The views changed (`monto` is now `monto_sin_impuestos` and `monto_con_impuestos`), so the code and the database must move together. The files of 2024 and 2025 are in
`~/rupe-data/bulk/`, and the database of the tests, with them loaded, is `~/rupe-data/rupe-bulk.db`.

```bash
cd ~/rupe && git pull --ff-only && $C build rupe-job && $C stop rupe-mcp
cp ~/rupe-data/rupe.db ~/rupe-data/backup/rupe-before-merge.db
B=https://catalogodatos.gub.uy/dataset/5203d170-e9ec-44d3-b09c-c0ef02270cc9/resource
$C run --rm rupe-job rupe bulk --zip /data/bulk/ocds-2024.zip --downloaded 2027-01-01 --source-url $B/12508c0e-6857-406b-8aca-a63e66920e9f/download/ocds-2024.zip
$C run --rm rupe-job rupe bulk --zip /data/bulk/ocds-2025.zip --downloaded 2027-01-01 --source-url $B/cb26fe02-3bc2-4d79-95f3-a9d8d502134a/download/ocds-2025.zip
$C run --rm rupe-job rupe publish
$C up -d rupe-mcp && $C run --rm rupe-job rupe stats
rm ~/rupe-data/rupe-bulk.db*
```
