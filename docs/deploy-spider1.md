# spider1

| Item | Value |
|---|---|
| Repo | `~/rupe` (https clone, read-only use; push from the workstation) |
| Data | `~/rupe-data/rupe.db` |
| Raw files | `~/.openclaw/workspace/rupe/raw_storage`, mounted read-only, and `~/rupe-data/raw` (the collector's, when it runs) |
| Register files | `~/rupe-data/rupe-register/` |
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
$C run --rm rupe-job rupe files                  # index of attachment files
$C run --rm rupe-job rupe export-ruts             # ruts.csv for the sister project, in ~/rupe-data/export
$C run --rm rupe-job rupe stats
$C up -d rupe-mcp                                # start, or restart after a build
```

The job container has no network. The server must not be published (no tailscale serve / funnel) without the owner's approval.
The database can be deleted and rebuilt from the raw files and the register CSV at any time; the opaque references of personal documents (`P-<n>`) may
then change.
