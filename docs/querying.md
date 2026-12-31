# Querying the procurement database

One file, `rupe.db` (SQLite, WAL, FTS5), and seven read-only tools (`rupe/tools/core.py`, the `TOOLS` registry):

| From | How |
|---|---|
| Shell | `rupe sql "select ..."`, `rupe tool NAME '{json}'`, `rupe stats` |
| MCP client on the same machine | `rupe mcp` (stdio) |
| MCP client elsewhere / a chatbot | `rupe mcp --http HOST:PORT`, path `/mcp`, `Authorization: Bearer $RUPE_MCP_TOKEN` |
| Python | `from rupe.tools import call_tool, tool_specs` |

## Tools

| Tool | Arguments | Returns |
|---|---|---|
| `rupe_describe_schema` | `top_n` | tables, views, dates covered, statuses, currencies, largest buyers, notes |
| `rupe_sql_query` | `sql`, `params`, `max_rows` | `columns`, `rows`, `truncated`; one statement, 10 s, 200 rows (at most 2000) |
| `rupe_find_supplier` | `text`, `limit` | suppliers by RUT or by words of any name seen |
| `rupe_supplier_awards` | `rut` / `proveedor_id` / `name`, dates, `buyer`, `limit` | totals per year and currency, buyers, latest awards |
| `rupe_buyer_awards` | `buyer`, dates, `limit` | totals, top suppliers per currency (individuals grouped), largest awards |
| `rupe_search_publications` | `query`, `buyer`, `clase`, `estado`, dates, `limit` | exact total and ranked list |
| `rupe_get_publication` | `publicacion_id`, `max_items` | everything about one publication |

Failures come back as `{"error": {"type", "message", "hint"}}`, never as an exception.

## Data model

- `publicaciones`: one row per publication id, from its latest capture. `clase` = `llamado` (call) or `resultado`
  (outcome); `estado` = `llamado`, `adjudicada_totalmente`, `adjudicada_parcialmente`, `desierta`, `sin_efecto`,
  `ofertas_rechazadas`, `lista_corta_seleccionada`. Ids starting with `i` are purchases another system published.
- `adjudicaciones`: one row per item, variation and supplier. `precio_unitario` is without taxes, `monto_total` with taxes.
- `proveedores`: one row per document. `rut` is filled only for RUTs. `proveedor_nombres` has every spelling.
- `participantes`, `items_llamado`, `relaciones` (extensions, renewals, adjustments), `adjuntos` (links on the page),
  `archivos` (files on disk), `rupe_registro` (the register, when loaded).
- Views: `v_adjudicaciones` (one row per award line, joined), `v_proveedor_anual`, `v_comprador_anual`,
  `v_comprador_proveedor`, `v_publicaciones_estado`.

## Reading the money

1. Group by `moneda`. Never add currencies. An unknown label of the source is kept as it is (`UAR`).
2. `es_venta = 1` (`v_adjudicaciones`) is the state selling or letting: negative amounts, income. The yearly views and the
   tools leave it out.
3. `monto_dudoso = 1` is a line of UYU 3,000 million or more (75 million USD / EUR). There are four, all of UTE, where a
   total typed as a quantity is the likely reason. They are kept, counted in `lineas_dudosas`, and dominate any total that
   includes them. Quote the total without them and say so.
4. `cuadra = 0`: the lines do not add up to the total the page prints (29 pages; the lines and the total are both
   stored as printed).
   `cuadra` is null when it cannot be told (lines in several currencies, or `paginas_items > 1`).
5. `paginas_items > 1`: the site shows 100 lines per page and only the first was captured (133 outcomes).
6. Outcomes with a total but no lines (about 500, four in five of ANTEL): the page does not name the supplier.
7. Extensions of a contract are separate pages that were never captured. `relaciones.monto` is what the original page prints.

## Examples

```bash
rupe sql "select proveedor, rut, publicaciones, total from v_comprador_proveedor
          where inciso_norm = 'INTENDENCIA DE MONTEVIDEO' and anio = 2026 and moneda = 'UYU' order by total desc limit 10"
rupe sql "select inciso, anio, moneda, total from v_comprador_proveedor where rut = ? order by total desc" -p '"210180530011"'
rupe sql "select p.id, p.fecha_publicacion, p.objeto from publicaciones_fts join publicaciones p on p.pid = publicaciones_fts.rowid
          where publicaciones_fts match 'ambulancia* NOT traslado*' order by bm25(publicaciones_fts) limit 10"
rupe tool rupe_buyer_awards '{"buyer": "hospital maciel", "date_from": "2026-01-01"}'
```

## Safety and privacy

- The file is opened `mode=ro`, with `query_only`, no `ATTACH`, and an authorizer that allows reads only.
- C.I. and other personal document numbers are stored in `documentos_personales`, which the authorizer refuses to read.
  Tools see the type of document and an opaque reference (`P-12`).
- Over HTTP, C.I. numbers printed inside free text are masked too, and a result over the size cap is replaced by an error.
- `posible_persona_fisica = 1` marks a supplier that may be an individual. Do not name them in rankings.
- Contact names, e-mails and phones on the pages are not extracted; the register's fiscal address is not loaded.
