# Querying the procurement database

One file, `rupe.db` (SQLite, WAL, FTS5), and seven read-only tools (`rupe/tools/core.py`, the `TOOLS` registry):

| From | How |
|---|---|
| Shell | `rupe sql "select ..."`, `rupe tool NAME '{json}'`, `rupe stats`, `rupe compare` |
| MCP client on the same machine | `rupe mcp` (stdio) |
| MCP client elsewhere / a chatbot | `rupe mcp --http HOST:PORT`, path `/mcp`, `Authorization: Bearer $RUPE_MCP_TOKEN` |
| Python | `from rupe.tools import call_tool, tool_specs` |

## Tools

| Tool | Arguments | Returns |
|---|---|---|
| `rupe_describe_schema` | `top_n` | tables, views, dates covered, statuses, currencies, largest buyers, notes. The chatbot is not given this one: its instructions list the columns and speak of six tools |
| `rupe_sql_query` | `sql`, `params`, `max_rows` | `columns`, `rows`, `truncated`; one statement, 10 s, 200 rows (at most 2000) |
| `rupe_find_supplier` | `text`, `limit` | suppliers by RUT or by words of any name seen |
| `rupe_supplier_awards` | `rut` / `proveedor_id` / `name`, dates, `buyer`, `limit` | totals per year and currency, `publicaciones_distintas` (each purchase once), buyers, latest awards (`awards_returned` of `awards_total`) and the five `largest` of each currency whatever the limit; a row of `totals` with `lineas_dudosas` also has `publicaciones_sin_dudosas` and `total_sin_impuestos_sin_dudosas`; `sin_adjudicaciones` for a supplier of the register that won nothing |
| `rupe_buyer_awards` | `buyer`, dates, `limit` | totals, `publicaciones_distintas`, top suppliers per currency (individuals grouped; `suppliers_total_by_currency`), largest awards (`largest_awards_total`; by currency in `largest`); `awards_returned` of `awards_total`, as in the tool above, count the list `largest_awards`; `awards_total_por_moneda` and `awards_total_nota` say what it adds up |
| `rupe_search_publications` | `query`, `buyer`, `clase`, `estado`, dates, `limit` | exact total, the amounts without taxes of each purchase (`total_sin_impuestos_por_moneda`), the parts of the total over every match (`total_por_estado`; `total_por_comprador`, the first 12 of `compradores_total` agencies with their units), the five `largest` awards of each currency over every match (empty, with the reason in `note`, for more than 60,000 awards) and a list by relevance |
| `rupe_get_publication` | `publicacion_id`, `max_items` | everything about one publication; `suppliers` has the amount and the flag of each one; `related_totals` (with taxes) and `extensions_totals` (without) count and add its extensions; `oferentes_conocidos: false` with `oferentes_nota` when the source lists the winners and almost no other bidder (ids with `i`, and the yearly files) |

`buyer` takes words of the agency or unit name, or an acronym (`rupe/tools/buyers.py`: UTE, OSE, ASSE, IMM, `IM Canelones` ...); `buyer_read_as` says which buyer a name or an acronym meant, and `buyer_scope`, in one sentence, whose the figures are.
An intendencia is that body alone: the Junta Departamental, which the source files under the same `inciso`, is left out of every count and amount and given apart in `buyer_otras_unidades` with the same filters
(`[]`: nothing; null: no time). The same for a unit whose whole name begins that of another. In SQL, `inciso_norm = 'INTENDENCIA DE ...'` alone takes both, and the note says it.
Words of four letters or less must be whole words. A buyer that matches nothing is the error `not_found`, with `buyer_suggestions` (names that are alike; empty when there is none), in the three tools that have the argument.

Failures come back as `{"error": {"type", "message", "hint"}}`, never as an exception.

A list that does not hold every row says it in `note` ("awards is CUT: 30 of 44"). `rupe_sql_query` adds: `ruts_sin_filas`, the RUTs of the query that are known here and have no row, which is final and not a reason
to look for the name; `proveedores_por_publicacion`, when a query by purchase shows one supplier and some purchase has several; and a note when `monto_dudoso = 0` keeps it from seeing the flagged lines.
Also: `ruts_omitidos`, how many RUTs were taken out of rows where they stood beside the name of another supplier (`max(proveedor), max(rut)` takes each from its own row: a natural person's name came out beside a company's RUT);
`ruts_de_la_consulta`, how many RUTs the query names, and how many of them have rows, have none or are in no table; `otras_monedas`, when a query keeps one currency: the purchases in the others with the same filters, and the largest of each; `sin_comprador`, the purchases of the result whose `inciso` is null; and
`totales_por_publicacion`, when the rows are by supplier: each purchase added up and numbered by amount; `puestos` and `personas_fisicas`, when one row of a ranking of suppliers is the natural persons together: the places
without it; `mayores_compras_por_anio`, beside a total by year of the whole state: its three largest purchases of each year, and `mayores_compras_frase`, the largest of every year and currency in lines to be copied together; `aviso_empates`, when equal purchases beyond the rows could not be looked for; and
`rubro_principal_por_publicacion`, when the query shows one description, or the list, for a purchase of several items and no `objeto`.
`proveedores_frase`, the first field of a ranking of suppliers: how many there are, companies and natural persons apart, over every one and not only the rows; `solo_la_intendencia`, first too, when a count of `compras` is by
`inciso_norm = 'INTENDENCIA DE ...'` alone: the same query without the Junta Departamental.
These additions have their own time after the query (`EXTRAS_SECONDS`, from 1.5 to 4 s): a query that succeeded never becomes a `timeout` because of them. Those that had no time are named in `extras_omitidos`.
An amount in `UYI` has `moneda_etiqueta`, and the result `moneda_uyi_nota`: the source has one code for UR and UI and does not say which.
`rubro_principal`, with its share `rubro_principal_pct`, is the item with most of the money of a purchase, implausible lines apart; the tools give it in every list of purchases. A row whose `inciso` is null has `comprador_nota`.

Sentences and numbers made to be copied: `aviso_lista` when a list is cut ("Esta lista no es completa: hay 58 compras distintas en total (49 en pesos, 18 en dólares; 9 compras están en las dos monedas)."), the first field of the result, also in each row of
`totals_all_years` for its currency, and never with the number of rows returned, because the answer may show fewer; `aviso_proveedores`, from the `frase` of each currency in `proveedores_por_moneda`, with the count and the total of companies and of natural persons apart;
`cita` in every row of a purchase, its id, date and link in one text (`enlaces` in a SQL result: the link of the publications whose row has none, or that the query names; `enlaces_empate` beside `empate_con`); `puesto`, the place of a row in its currency,
in `top_suppliers_by_currency`, `largest` and `largest_awards`; `empate_con`, the purchases of exactly the same amount (`empates` in a SQL result ordered by amount), over all the purchases and not only those returned; `lineas_dudosas_por_anio`, the flagged lines of each year over all the
currencies, in the tools of awards and beside a SQL result by year; `aviso_lineas_repetidas` (`avisos_por_publicacion` in SQL) beside `i410825`, the purchase whose lines are half repeated; and the coverage in one sentence, gaps
included: `coverage.frase` in the tools, `cobertura` in a SQL result, with the years that the query takes in. `total_por_comprador_frase` of a search: its largest agencies and the others together, which add up to the total. A list by
agency, unit or buyer that is cut ends with such a row (`es_resto`); the suppliers of an agency that are not listed are in `top_suppliers_resto`.

When the words of `buyer` are in the names of several agencies, `coverage.ultimo_resultado_por_comprador` has the last outcome of each.

A purchase without a number has `numero: null` and `numero_nota`; `rupe_sql_query` says it in `note` when a column `numero` has a null. `coverage.anios_con_huecos[].frase` is the
wording of a gap, to be copied ("2023: sin resultados del 10 al 31 de octubre"). The tools never give the `rut` of a supplier with `posible_persona_fisica = 1`: see below.

Every tool reads both sources, each publication once. Totals are `total_sin_impuestos`; `total_con_impuestos` is null unless every line has it.

## Data model

**Use these for questions:**

- `compras`: one row per publication. `clase` = `llamado` (call without a known outcome) or `resultado` (outcome). `fuente`: `pagina` (the site) or `archivo` (ARCE's yearly
  file). `estado`: from the pages `adjudicada_totalmente`, `adjudicada_parcialmente`, `desierta`, `sin_efecto`, `ofertas_rechazadas`, `lista_corta_seleccionada`; from the files
  only `adjudicada`, `sin_adjudicacion`; calls are `llamado` or `llamado_cancelado`. For all awards: `estado like 'adjudicada%'`. `articulos` says what was bought when there is no
  `objeto`. `original_id`: this is an extension of that publication. `publicacion_id` is `id` under the name it has in the other tables. Full text: `compras_fts`.
- `v_adjudicaciones`: one row per award line, joined with its publication and supplier. `monto_sin_impuestos` in every line; `monto_con_impuestos` only from the pages.
- `mayores_compras`: the ten largest purchases of each year and currency of the whole state, by the amount without implausible lines and without sales, with their equals (`empate_con`). No supplier is in it. Made by `rupe suppliers`
  and again by `rupe publish` (`rupe/jobs/mayores.py`, 4 s): the query server has no space to rank every line.
- `totales_anuales`: what the whole state bought by year and currency, without sales, with and without the flagged lines. Made at the same moments (`rupe/jobs/anuales.py`, 3 s). `totales_de_la_consulta` and
  `lineas_dudosas_por_anio` beside a total by year of the whole state are read from it, when its figures add up to the rows of the query; otherwise they are asked of the award lines.
- `v_proveedor_anual`, `v_comprador_anual`, `v_comprador_proveedor`, `v_publicaciones_estado`, `v_cobertura_rupe`, `v_cobertura_fuentes`.
- `v_lineas`: every line as published, also those of void or rejected outcomes and short lists, which `v_adjudicaciones` leaves out.
- `proveedores`: one row per document. `rut` is filled only for RUTs. `nombre` is the register's when the RUT is in it (`en_rupe = 1`), else
  the spelling seen most; `proveedor_nombres` has every spelling seen. `en_rupe = 0`: the RUT is not in the register. `rupe_estado`: its status there.
  `documento_tipo`, `documento_numero`: the document of a supplier without a RUT, only in a copy published [without the masking](#without-the-masking); null everywhere else.
- `participantes` (bidders, losers included; pages only), `relaciones` (extensions, renewals, adjustments printed on the page), `adjuntos` (links on the page),
  `rupe_registro` (the register, below), `rupe_archivos` and `ocds_archivos` (which files they came from).

**The tables of each source, for checking.** Never add one to the other: most publications of the pages are in both.

- Pages: `publicaciones`, `adjudicaciones`, `items_llamado`, `publicaciones_fts`. Ids starting with `i` are purchases another system published.
- Files: `ocds_resultados`, `ocds_adjudicaciones`, `ocds_llamados`, `ocds_items_llamado`, `ocds_compradores`.

## Dates covered by each source

| | Files | Pages |
|---|---|---|
| 2022 | every outcome: 103,683 | none |
| 2023 | 101,737 outcomes; **none from 10 to 31 October**, which the file lacks | none |
| 2024, 2025 | every outcome: 134,916 and 110,063 | only purchases with a published call: 30,861 and 30,648 outcomes |
| 2026 and later | none yet | purchases with a call, and every outcome (without extensions), each list until the day that `recoleccion_tramos` says |

**Totals of 2026 are partial and cannot be compared with other years, not even month by month:** the collector is still filling it, extensions are missing, and each buyer has its own
last outcome (`coverage.ultimo_resultado_del_comprador`). `coverage.anios_parciales`, and `anios_parciales` in a SQL result, have a phrase for each such year, calls and outcomes apart.
"Complete until" is the last day of the unbroken run of days since 1 January whose list of outcomes the collector read after the day ended, with every page of them fetched and loaded (`recoleccion_tramos`; `resultados_hasta`, and `resultados_completos_hasta` for all the years).
Later outcomes are only those of purchases with a call, or of a day read apart: `ultimo_resultado` is the latest loaded, not the end of what is complete. `completitud_estimada`, and the table `cobertura_mensual`, compare the count of each month with that of the last whole year: an estimate of
what is loaded, which decides nothing. When both lists reach 31 December the phrase becomes "2026 completo según las listas del sitio, sin ampliaciones y con las primeras 100 líneas de cada compra". `no_incluye`: what the collector never brings (extensions, later corrections of an award, lines after number 100). Totals of 2023 are a minimum. The tools that add up or search say so in `coverage.aviso`. Details: [bulk.md](bulk.md).

## The RUPE register

Monthly CSV of the open-data catalogue; the one of November 2026 is loaded. Columns: country, identification, name, fiscal address (not
loaded), locality, department, status. The file does not say what kind of number each identification is, so the type is deduced:

| `tipo_doc` | Rule | Rows |
|---|---|---|
| `RUT` | Uruguay, 12 digits, or 11 that lost the leading zero and pass the check digit | 107,459 (107,458 with a valid check digit) |
| `CI` | Uruguay, 6 to 8 digits that pass the identity-card check digit: individuals | 10,010 |
| `EXTRANJERO` | any other country, companies and individuals | 1,245 |
| `OTRO` | Uruguay, 9 digits, unknown | 12 |

- Only the RUT of organisations is readable in the served copy. Every other number is in `documentos_personales`, and `identificacion` has an opaque reference.
- Status: `ACTIVO`, `EN INGRESO` (registration started, not finished), `BAJA DGI` (closed at the tax office), `BAJA VOLUNTARIA`. It is the status in the
  month of the file, not on the date of an award.
- Many RUTs belong to individuals trading under their own name: `posible_persona_fisica = 1`, by the same rule as in the awards.

| Year | Award RUTs | in the register | of the UYU awarded | of the USD awarded |
|---|---|---|---|---|
| 2022 | 9,178 | 99.6 % | 98.1 % | 22.2 % |
| 2023 | 9,560 | 99.6 % | 97.0 % | 29.5 % |
| 2024 | 10,806 | 99.4 % | 99.0 % | 29.0 % |
| 2025 | 10,017 | 99.6 % | 99.4 % | 37.0 % |
| 2026 (partial) | 1,866 | 100 % | 99.98 % | 98.5 % |

What is missing from the amounts is foreign companies (ANCAP buys its crude oil from them) and other documents, not RUTs: of the money awarded to a RUT, 99.99 % is in the register.

## Reading the money

1. Group by `moneda`. Never add currencies. An unknown label of the source is kept as it is (`UAR`).
2. Use `monto_sin_impuestos`. With taxes: `compras.monto_total` and its copy `monto_total_con_impuestos`, `relaciones.monto`, and `suma_items`. `monto_con_impuestos` is null for lines of the files: a sum of it is not a total. Do not add taxes by estimate: the rate varies (22 %, 10 %, none).
3. `moneda_inferida = 1`: the file gives no currency; it is shown as USD because 99.9 % of such lines are USD on the pages. `moneda = 'UYI'` is UR **or** UI: the file does not tell.
4. `es_venta = 1` is the state selling, letting or granting a concession: negative prices, income. The yearly views and the tools leave it out.
5. `monto_dudoso = 1` is a line of UYU 3,000 million or more, without taxes (150 million USD / EUR). There are 15, listed in [bulk.md](bulk.md).
   A total typed as a quantity or a price is the usual reason; two purchases of gas oil by UTE in 2023 may be real. They are kept, counted in `lineas_dudosas`, and dominate any total that
   includes them. Quote the total without them and say so.
6. Smaller errors are not marked: look at the largest lines behind a total. `i410825` (OSE, 2024) is UYU 30,266 million with many repeated lines, a third of that year.
   Repeated lines are not marked: in most purchases they are separate lots, places or years.
7. Contracts of several years are published whole, on one date. A yearly total is what was awarded that year, not what was spent.
8. `cuadra = 0`: the lines of the page do not add up to the total it prints (29 pages; both are
   stored as printed). `cuadra` is null when it cannot be told (lines in several currencies, or lines missing, or lines of a file).
9. `lineas_faltantes = 1`: the last lines are missing (the site shows 100 per page) and no file has them.
10. Outcomes with a total but no lines (`n_items = 0`, 2,226 of 2,344 of ANTEL): neither source names the supplier. Use `compras.monto_total`.
11. Extensions are in the totals, as publications of their own, in the years with a file. Never add `relaciones.monto`, which is the same money.
12. Some 540 lines of the pages have no quantity and so no amount.

## Examples

Do not join `compras` or `compras_fts` straight to `v_adjudicaciones`: the whole view is built first, 8 seconds and more temporary space than the container has. Pick the ids,
then `where publicacion_id in (select id from h)`, with `h` a `materialized` CTE: 40 ms.

```bash
rupe sql "select proveedor, rut, publicaciones, total_sin_impuestos from v_comprador_proveedor
          where inciso_norm = 'INTENDENCIA DE MONTEVIDEO' and anio = 2025 and moneda = 'UYU' and posible_persona_fisica = 0
          order by total_sin_impuestos desc limit 10"
rupe sql "select inciso, anio, moneda, total_sin_impuestos from v_comprador_proveedor where rut = ? order by 4 desc" -p '"210180530011"'
rupe sql "select c.id, c.fecha, coalesce(c.objeto, c.articulos) from compras_fts join compras c on c.pid = compras_fts.rowid
          where compras_fts match 'ambulancia* NOT traslado*' order by bm25(compras_fts) limit 10"
rupe tool rupe_buyer_awards '{"buyer": "hospital maciel", "date_from": "2026-01-01"}'
```

## Safety and privacy

Three barriers for the document numbers of persons, with the default setting (`RUPE_MASK=1`):

1. **The HTTP server only answers from the copy made by `rupe publish`.** That copy has no `documentos_personales`, `raw_files`, `raw_items`, `archivos` or `pipeline_runs`, and C.I.
   numbers are taken out of its texts and of its full-text index. It has no RUT of a possible natural person either (`posible_persona_fisica = 1`): null in `proveedores`,
   `rupe_registro` and the award lines, masked in the texts. The name, the flag and `proveedor_id` stay, so counts and totals are the same. Such a supplier is found by name only.
2. **A query can read the tables listed in `PUBLIC_TABLES`, `PUBLIC_VIEWS` and `PUBLIC_FTS`** (`rupe/tools/core.py`) and nothing else. A new table must be added to one
   of the lists, or a test and `rupe publish` fail. The only PRAGMAs are `table_info` and `table_xinfo`.
3. **Results are masked again** before they leave. If the list of numbers cannot be read, the answer is an error.

Also:

- The file is opened `mode=ro`, with `query_only` and no `ATTACH`.
- Tools see the type of a personal document and an opaque reference (`P-12`).
- Limits: 10 s and 20,000 characters per query, 60 columns, 200 KB per value, a million characters per result (over HTTP 200,000 by default, and 60,000 on spider1: `RUPE_MCP_MAX_RESULT_CHARS`), 300 MB of memory, three tools at a time.
- From the shell (`rupe sql`, `rupe tool`) and over stdio the full database is used: barrier 2 applies, and 3 only with `RUPE_MASK_CI=1`. There `rupe_sql_query` can read the RUTs of
  possible natural persons; the other tools do not give them.
- `posible_persona_fisica = 1` marks a supplier that may be an individual. Do not name them in rankings. Names of individuals are in the copy: only their document numbers, RUT included, and the locality of their row of the register are not.
- Contact names, e-mails and phones on the pages and in the files are not extracted; the register's fiscal address is not loaded.

### Without the masking

`RUPE_MASK=0` is for a private deployment whose owner decides it. It must be the same for `rupe publish` and for the server:

- `rupe publish` leaves every RUT, locality, name and text as in the full database, and marks the copy as unmasked.
- The tools give the RUT of a supplier with `posible_persona_fisica = 1`, name it in `top_suppliers_by_currency` (with the flag in the row) and in `proveedores_por_publicacion`, find it in the register by name, and say nowhere that
  something is hidden. The flag stays. `natural_persons` is still what they add up to.
- The results are not masked again.
- `rupe publish` also gives each supplier without a RUT the type and number of its document (C.I., passport, foreign number ...), in `documento_tipo` and `documento_numero` of `proveedores`, `v_adjudicaciones`,
  `v_proveedor_anual` and `v_comprador_proveedor`. The tools return the pair beside every `rut`, and `rupe_find_supplier` finds a supplier by that number. It is never in `rut`, which the sister project joins on.
  `rupe_registro` has it only for those that are in `proveedores` too: the other individuals of the register keep an opaque reference.

It does not change barrier 2: `documentos_personales` is never in the copy nor readable. In the full database (shell, stdio) the two columns are null. `rupe export-ruts` still writes organisations only.
A server with the masking on refuses an unmasked copy. A server without it that finds a masked copy (published before the change) still says what is hidden.
