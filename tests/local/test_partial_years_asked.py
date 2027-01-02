"""A partial year outside the dates asked for is not described in the coverage of the answer."""
import sqlite3

from rupe.tools import core


def _years(monkeypatch, dates):
    conn = sqlite3.connect(":memory:")
    conn.execute("create table compras (fecha text, anio int, clase text, inciso text, inciso_norm text)")
    conn.execute("insert into compras values ('2025-03-01', 2025, 'resultado', 'x', 'x'), ('2026-03-01', 2026, 'resultado', 'x', 'x')")
    monkeypatch.setattr(core, "_years_of", lambda c: ([2025, 2026], {2025: []}))
    monkeypatch.setattr(core, "coverage_phrase", lambda *a, **k: None)
    monkeypatch.setattr(core, "_partial_years", lambda c, partial, files: [
        {"anio": 2026, "estado": "en carga", "resultados_hasta": None, "frase": "2026 es parcial", "no_incluye": "x"}])
    return [p["anio"] for p in core._coverage(conn, None, dates).get("anios_parciales", [])]


def test_partial_year_left_out_when_not_asked(monkeypatch):
    assert _years(monkeypatch, ("2025-01-01", "2025-12-31")) == []


def test_partial_year_kept_when_asked_or_no_dates(monkeypatch):
    assert _years(monkeypatch, ("2025-01-01", "2026-12-31")) == [2026]
    assert _years(monkeypatch, (None, None)) == [2026]
