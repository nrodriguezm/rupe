"""Configuration. Everything is overridable through environment variables."""
import os
from pathlib import Path

DATA_DIR = Path(os.getenv("RUPE_DATA_DIR", "data"))
DB_PATH = Path(os.getenv("RUPE_DB_PATH", str(DATA_DIR / "rupe.db")))
# The copy without personal documents that the HTTP server serves (`rupe publish`).
PUBLIC_DB_PATH = Path(os.getenv("RUPE_PUBLIC_DB_PATH", str(DATA_DIR / "public" / "rupe.db")))
# Where the collector writes: detail/, items/ and ampliaciones/.
COLLECT_DIR = Path(os.getenv("RUPE_COLLECT_DIR", str(DATA_DIR / "raw")))
# Directories with detail/, items/, attachments/ and attachment_text/, separated by ':'. Only ever read.
RAW_DIR = os.getenv("RUPE_RAW_DIR", str(COLLECT_DIR))

SITE = os.getenv("RUPE_SITE", "https://www.comprasestatales.gub.uy")
SOURCE_URL = "https://www.comprasestatales.gub.uy/consultas/detalle/id/{id}"
# Masking of the document numbers of possible natural persons. On unless RUPE_MASK is exactly 0: any other value, or a typing error, masks.
MASK = os.getenv("RUPE_MASK", "1").strip() != "0"
RUPE_DATASET_PAGE = "https://catalogodatos.gub.uy/dataset/arce-registro-unico-de-proveedores-del-estado-rupe-2026"

BULK_DATASET_PAGE = "https://catalogodatos.gub.uy/dataset/arce-datos-historicos-de-compras"


def raw_dirs(value=None) -> list[Path]:
    return [Path(p) for p in str(value or RAW_DIR).split(os.pathsep) if p]
