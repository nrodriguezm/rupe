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
- `proveedores`: one row per document. `rut` is filled only for RUTs. `nombre` is the register's when the RUT is in it (`en_rupe = 1`), else
  the spelling seen most; `proveedor_nombres` has every spelling seen. `en_rupe = 0`: the RUT is not in the register. `rupe_estado`: its status there.
- `participantes`, `items_llamado`, `relaciones` (extensions, renewals, adjustments), `adjuntos` (links on the page),
  `archivos` (files on disk), `rupe_registro` (the register, below), `rupe_archivos` (which file it came from).
- Views: `v_adjudicaciones` (one row per award line, joined), `v_proveedor_anual`, `v_comprador_anual`,
  `v_comprador_proveedor`, `v_publicaciones_estado`, `v_cobertura_rupe`.

## The RUPE register

Monthly CSV of the open-data catalogue; the one of November 2026 is loaded. Columns: country, identification, name, fiscal address (not
loaded), locality, department, status. The file does not say what kind of number each identification is, so the type is deduced:

| `tipo_doc` | Rule | Rows |
|---|---|---|
| `RUT` | Uruguay, 12 digits, or 11 that lost the leading zero and pass the check digit | 107,459 (107,458 with a valid check digit) |
| `CI` | Uruguay, 6 to 8 digits that pass the identity-card check digit: individuals | 10,010 |
| `EXTRANJERO` | any other country, companies and individuals | 1,245 |
| `OTRO` | Uruguay, 9 digits, unknown | 12 |

- Only the RUT is readable. Every other number is in `documentos_personales`, and `identificacion` has an opaque reference.
- Status: `ACTIVO`, `EN INGRESO` (registration started, not finished), `BAJA DGI` (closed at the tax office), `BAJA VOLUNTARIA`. It is the status in the
  month of the file, not on the date of an award.
- Many RUTs belong to individuals trading under their own name: `posible_persona_fisica = 1`, by the same rule as in the awards.

| Year | Award RUTs | in the register | of the UYU awarded | of the USD awarded |
|---|---|---|---|---|
| 2024 | 4,079 | 99.5 % | 98.2 % | 87.7 % |
| 2025 | 4,237 | 99.9 % | 99.96 % | 93.7 % |
| 2026 | 1,866 | 100 % | 99.98 % | 98.6 % |

What is missing from the amounts is foreign companies and other documents, not RUTs: of the money awarded to a RUT, over 99.99 % is in the register.

## Reading the money

1. Group by `moneda`. Never add currencies. An unknown label of the source is kept as it is (`UAR`).
2. `es_venta = 1` (`v_adjudicaciones`) is the state selling or letting: negative amounts, income. The yearly views and the
   tools leave it out.
3. `monto_dudoso = 1` is a line of UYU 3,000 million or more (75 million USD / EUR). There are four, all of UTE, where a
   total typed as a quantity is the likely reason. They are kept, counted in `lineas_dudosas`, and dominate any total that
   includes them. Quote the total without them and say so.
4. `cuadra = 0`: the lines do not add up to the total the page prints (29 pages; the lines and the total are both
   stored as printed).
   `cuadra` is null when it cannot be told (lines in several currencies, or lines missing).
5. `paginas_items > paginas_capturadas`: the site shows 100 lines per page and the last ones were not captured (133 outcomes).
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
