"""Configuration. Everything is overridable through environment variables."""
import os
from pathlib import Path

DATA_DIR = Path(os.getenv("RUPE_DATA_DIR", "data"))
DB_PATH = Path(os.getenv("RUPE_DB_PATH", str(DATA_DIR / "rupe.db")))
# Directory with detail/, attachments/ and attachment_text/. Only ever read.
RAW_DIR = Path(os.getenv("RUPE_RAW_DIR", str(DATA_DIR / "raw")))

SOURCE_URL = "https://www.comprasestatales.gub.uy/consultas/detalle/id/{id}"
RUPE_DATASET_PAGE = "https://catalogodatos.gub.uy/dataset/arce-registro-unico-de-proveedores-del-estado-rupe-2026"
