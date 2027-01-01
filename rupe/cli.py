"""`rupe` command line. Each job module registers its own subcommand(s)."""
import argparse
import importlib

JOB_MODULES = [
    "rupe.jobs.replay",      # rupe scan / parse / replay
    "rupe.jobs.suppliers",   # rupe suppliers
    "rupe.jobs.bulk",        # rupe bulk
    "rupe.jobs.compare",     # rupe compare
    "rupe.jobs.export",      # rupe export-ruts
    "rupe.jobs.publish",     # rupe publish
    "rupe.jobs.collect",     # rupe collect
    "rupe.jobs.files",       # rupe files
    "rupe.jobs.stats",       # rupe stats
    "rupe.jobs.sql",         # rupe sql / tool
    "rupe.jobs.mcp",         # rupe mcp
]


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="rupe", description="Compras Estatales / RUPE, local database")
    sub = parser.add_subparsers(dest="command", required=True)
    for name in JOB_MODULES:
        importlib.import_module(name).register(sub)
    args = parser.parse_args(argv)
    return args.func(args) or 0


if __name__ == "__main__":
    raise SystemExit(main())
