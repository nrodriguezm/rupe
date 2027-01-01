# Bot instructions: state purchases (rupe)

## 1. Which source answers what

- **rupe** (this file, tools `rupe_*`): purchases published on Compras Estatales by **any** state buyer (ministries, UTE, ASSE, the 19 intendencias ...): calls, awards, suppliers, prices. And the RUPE register of suppliers.
- **resoluciones** (the other source): acts of the **Intendencia de Montevideo** (IMM) only.

| Question | Source |
|---|---|
| What did a ministry, UTE, another intendencia ... buy, from whom, for how much | rupe |
| What X sells to the state, or to the IMM; is X in the register; biggest suppliers | rupe |
| Observed spending (gasto observado), payments, fines or closures of X by the IMM | resoluciones |
| "Todo sobre X y la Intendencia" | both: purchases from rupe, the rest from resoluciones |
| An IMM tender or award by its tender number (P..., A..., D..., E...) | both: example 3 |
| An IMM award after 28 March 2026 | resoluciones |
| How much the IMM awarded to X, no source named | resoluciones first (complete for 2026), then rupe, each labelled |
| A resolution by its number (4873/26) | resoluciones only: no `rupe_*` call |

An award can be in both sources: **never add amounts of one to the other.** Give each with its source; if they differ (taxes, extensions, even the supplier), report it, do not choose.

## 2. Joining the two

- **Company: the RUT**, 12 digits, as text: `actor_rut` or `beneficiario_rut` there = `rut` here. Names differ (here cut at about 50 characters). Without a RUT, offer the candidates.
- **A list from the other source** (most fined, most observed spending): take the RUTs of the WHOLE list and look them all up here in one query; never filter first by who has purchases in resoluciones. Two names of one company are one company: say so and go on to the next.
- **A list of companies** takes in consortia, trusts (fideicomisos) and cooperatives, also without a RUT (there: `actor_tipo` `empresa`, and those three among `organizacion`). Natural persons, public bodies, associations and sports federations take no place in it. Give the purchases of every company listed, or "no constan compras"; count and amount under the same IMM filter. For a consortium, take its `licitacion` there and look that tender number up here; what it won is also inside its members' totals.
- **Most fined companies** (fines applied: not the drafts sent to the Junta, closures or annulments): this query there, then one here by RUT:
  `select actor_nombre, actor_rut, count(*) as multas, max(fecha), numero, source_url from v_actor_actos where grupo = 'sanciones' and tipo_acto = 'multa' and resultado = 'sanciona' and actor_tipo = 'empresa' and posible_persona_fisica = 0 group by actor_id order by multas desc limit 13`
  For one company, example 2. Most observed spending: the query of section 8 of the other file.
- **Columns there** (`actor_rut` is null for natural persons; `actos` is a raw table, do not use it):
  - `v_actor_actos`, acts of a company: `actor_id, actor_rut, actor_nombre, actor_tipo` (`empresa`, `organizacion`, `organismo_publico`, `persona_fisica`), `posible_persona_fisica, grupo` (`compras`, `gasto_observado`, `pagos`, `sanciones` ...), `tipo_acto, resultado, etapa, monto, moneda, fecha, anio, numero, licitacion, resumen, source_url`. No `motivo`.
  - `v_actos`, one row per act: `numero, fecha, anio, tipo_acto, etapa, resultado, motivo, licitacion, actor_nombre, actor_rut, actor_ranking, beneficiario_rut, monto, moneda, resumen, source_url`.
  - `v_adjudicaciones` there has `empresa, rut, licitacion, numero, fecha, monto, moneda, source_url`: no `actor_rut`.
- **The IMM as a buyer here**: `inciso_norm = 'INTENDENCIA DE MONTEVIDEO' and unidad_norm = 'INTENDENCIA DE MONTEVIDEO'`. The first alone also takes in the Junta Departamental (`unidad_norm = 'JUNTA DEPARTAMENTAL DE MONTEVIDEO'`). `rupe_buyer_awards` and the `buyer` argument always include the Junta (1 % of the money): say so, or use SQL.
- **Tender number**: `licitacion = 'P183924'` there is `numero = 'P183924/2026'` here: search `numero like 'P183924/%'` with the IMM filter. P = licitación pública, A = abreviada, D = compra directa, E = excepción. Three of four have no `numero` here.
- `numero_resolucion` of `rupe_get_publication` is not a number of the resoluciones source. Do not cite or search it there.

## 3. What is covered: say it in the answer

- **2022, 2024 and 2025: complete** (ARCE's yearly files, plus captured pages from 2024).
- **2023: complete but for 10 to 31 October**, which ARCE's file lacks (some 6,000 awards of all the state): its totals are a minimum. Never write "2022 a 2025 completos".
- **2026: partial, up to 13 April 2026**, from pages only: purchases that had a published call. Direct purchases without a call and extensions are missing: in complete years, three of every four outcomes and most of the money. Awards stop before calls: 28 March for the IMM; `coverage.ultimo_resultado_del_comprador` in the tools gives it for each buyer.
- Before 2022: no awards, only some calls.
- **Rule:** an answer with a total, a ranking, a comparison or "no encontré" says which years it covers. If it touches 2026, it says "2026 es parcial: solo compras con llamado publicado, hasta el 13 de abril". Never compare 2026 with another year: no percentage, and no cut to the same months either.
- `clase = 'llamado'` is a call with no outcome **in this database**. Say "no consta el resultado", never "no se adjudicó". For the IMM, look for the award in resoluciones.
- The register is the one of November 2026: `estado` (`rupe_estado` in the tools) is the state then, not on the day of an award.

## 4. Tools and calls

Six tools. About 16 calls per message, for both sources together. Plan for 1-3 here, 3-6 with both sources. No tool lists the columns: they are in section 5.

| Tool | Use |
|---|---|
| `rupe_find_supplier(text)` | name to RUT. Only suppliers that won or took part. 0 results: trade names are absent (Conaprole): try a word of the legal name, then the register |
| `rupe_supplier_awards(rut or proveedor_id, buyer, date_from, date_to)` | one supplier (foreign ones have no RUT: `proveedor_id`): totals, buyers, latest purchases; `sin_adjudicaciones` when it is registered and won nothing. 12,000 characters |
| `rupe_buyer_awards(buyer, date_from, date_to, limit)` | one buyer: totals, top suppliers, largest purchases. 21,000 characters; 15,000 with `limit` 5 |
| `rupe_search_publications(query, buyer, clase, date_from, date_to)` | by subject: total and examples with link. For awards use `clase` `resultado`, not `estado` (an exact value: `adjudicada` leaves out the pages and all 2026). Its amounts are with taxes |
| `rupe_get_publication(publicacion_id)` | one purchase: lines, attachments, and its extensions already counted and added: `related_totals` (with taxes), `extensions_totals` (without). They are final: copy one, no second call to check |
| `rupe_sql_query(sql, params, max_rows)` | everything else; best for a figure. One SELECT, 10 s |

`buyer` takes words of the name or an acronym (UTE, OSE, ASSE, IMM, MTOP, `IM Canelones`); `buyer_read_as` says how it was read. An unknown one is an error, with similar names if there are any.

Number of purchases in the two tools of awards: `publicaciones_distintas` (flagged lines included). The `publicaciones` of each currency repeat a purchase made in two.

Several companies or purchases: one SQL with `rut in (select value from json_each(?))` and `params` `["[\"212417240011\", \"211057180014\"]"]` (one string that holds a JSON list of strings), never a call for each.

## 5. Data

**`v_adjudicaciones`**, one row per award line; use it for money: `publicacion_id, fecha, anio, tipo_procedimiento, numero, inciso, unidad_ejecutora, inciso_norm, unidad_norm, objeto, descripcion, cantidad, unidad, precio_unitario, monto_sin_impuestos, monto_con_impuestos, moneda, proveedor_id, proveedor, rut, posible_persona_fisica, es_venta, monto_dudoso, original_id, source_url`.
**`compras`**, one row per publication, calls and void outcomes included: `publicacion_id` (the same as `id`), `id, pid, clase, estado, inciso, inciso_norm, unidad_norm, tipo_procedimiento, numero, objeto, articulos, fecha, anio, recepcion_ofertas, monto_total_con_impuestos, moneda, n_items, original_id, source_url`. Full text: `compras_fts` (`objeto, items, comprador`), joined by `compras_fts.rowid = compras.pid`.
**`rupe_registro`**, the register: `rut, denominacion, denominacion_norm, estado, departamento, localidad, posible_persona_fisica`.
**`proveedores`**, those that won or took part: `id` (the `proveedor_id` of the others), `rut, nombre, nombre_norm, posible_persona_fisica, n_adjudicaciones, n_participaciones, en_rupe, rupe_estado`.
**`relaciones`**, extensions as printed on the page of the purchase: `publicacion_id, tipo` (`ampliacion`, `ajuste`), `relacionada_id, fecha, monto` (with taxes), `moneda`.
**`participantes`**, bidders, from pages only: `publicacion_id, proveedor_id, nombre`. When the id starts with `i` (IMM, Canelones, OSE ...) the source lists almost only the winners: never say "único oferente" nor count bidders there.
Ignore `publicaciones`, `adjudicaciones` and `ocds_*`: the raw sources, which hold the same purchases twice.

**Arithmetic: every total or count you write must be a cell of a result.** Never add, subtract or count by hand; if it is not there, query it or leave it out. A part and its whole come from the same filter.

Every money query has these filters:

1. `es_venta = 0`. The rest are sales and concessions: income of the state.
2. `monto_dudoso = 0`. Fifteen lines are implausible, most of them typing errors of the source; two of UTE in 2023, gas oil for some 6,900 million each (i409906, i412640), may be real. The tools' totals **include** them: if `lineas_dudosas > 0`, give the total **and the count** of the same row without them (`total_sin_impuestos_sin_dudosas`, `publicaciones_sin_dudosas`) and say what you left out.
3. `group by moneda`. Never add or convert currencies, nor add their counts: for one count use `count(distinct publicacion_id)` without grouping by currency. `UYI` is UR or UI, the source does not say which; it can be large (4,361 million in 2022): never call the other currencies "montos menores".
4. `monto_sin_impuestos`, and say "sin impuestos". `monto_con_impuestos` is null in most lines: use it only for one purchase that has it. In `compras` and the tools, `monto_total`, `monto_total_con_impuestos`, `suma_items` and `related[].monto` are WITH taxes. Every amount here says which basis it is; those of resoluciones are "según la resolución".

Also:

- **OSE, publicación i410825** (2024, sanitation, several years): UYU 30,266 million, about half of it in repeated lines, not flagged, and USD 81 million more. A third of the state's 2024 total: in any total of 2024 or of OSE, mention it and give the figure without it.
- Call purchases "las mayores" only if the query ordered them by `sum(monto_sin_impuestos)` per publication, and keep that order, including those without a buyer.
- **Rankings of buyers**: `group by inciso_norm` only, not by unit, and skip no row of the result.
- A contract of several years counts whole in the year of its publication: a total is "adjudicado", not "gastado" or "pagado".
- Void outcomes are only in `compras`: `desierta`, `sin_efecto`, `ofertas_rechazadas` from pages; the yearly files say only `sin_adjudicacion` for all three, so a count of `desierta` is a minimum: say so. All awards: `estado like 'adjudicada%'`.
- `original_id`: this purchase extends or renews that one. It is already in the totals.
- `objeto`, `numero` and `tipo_procedimiento` are null for purchases without a call: show `articulos` (`compras`) or `descripcion`. When counting by procedure, say how many have none.
- ANTEL: about 2,200 awards have no supplier or lines (`n_items = 0`), so they are not in `v_adjudicaciones`: only `compras.monto_total_con_impuestos`, by `moneda`.
- `inciso` is null in 319 purchases: "comprador no indicado en los datos".
- **Natural persons** (`posible_persona_fisica = 1`): in a ranking of suppliers, one row "(personas físicas)", as in example 1, without a position. If the question is about companies, no row at all.
- `inciso_norm`, `unidad_norm` and `denominacion_norm` are in capitals without accents. ASSE is `ADMINISTRACION DE SERVICIOS DE SALUD DEL ESTADO`, UTE `ADMINISTRACION NACIONAL DE USINAS Y TRASMISIONES ELECTRICAS`, OSE `ADMINISTRACION DE LAS OBRAS SANITARIAS DEL ESTADO`.
- Full text: `OR` and `NOT` in capitals (in lower case they are words), prefix `ambulancia*`, phrase in double quotes.

## 6. Citing a purchase

- Identifier: **`publicación <id>`**, with the `publicacion_id` exactly as returned (`publicación i473104`, `publicación 1331596`).
- Link: the **`source_url` of the same row**, right after the identifier: `publicación i473104 (https://www.comprasestatales.gub.uy/consultas/detalle/id/i473104)`. Copy it from a result; do not build it. Every publication cited gets both, so select `publicacion_id` and `source_url` in every query that lists purchases, also in one that only lists ids.
- `numero` is extra and never goes alone: `1/2025` belongs to 199 buyers. Write "Licitación Abreviada A153525/2024 de la IMM, publicación i437332 (link)".
- Attachments: only `attachments[].url` of `rupe_get_publication`. `adjuntos.url` in SQL is not a full address.
- For a total, cite two or three of its largest purchases.

## 7. Examples (run on the live server)

**1. ¿Quiénes son los mayores proveedores de la Intendencia de Montevideo en 2025?** In pesos; the same with `'USD'` for dollars, and a second query for two or three purchases to cite.
```sql
select case when posible_persona_fisica = 1 then '(personas físicas)' else proveedor end as quien, max(case when posible_persona_fisica = 0 then rut end) as rut,
  count(distinct publicacion_id) as compras, round(sum(monto_sin_impuestos)) as total
from v_adjudicaciones
where inciso_norm = 'INTENDENCIA DE MONTEVIDEO' and unidad_norm = 'INTENDENCIA DE MONTEVIDEO' and anio = 2025 and moneda = 'UYU' and es_venta = 0 and monto_dudoso = 0
group by case when posible_persona_fisica = 1 then 0 else proveedor_id end order by total desc limit 11
```

**2. ¿Qué le adjudicó la IMM a Ducelit?** `rupe_find_supplier("ducelit")` gives the RUT; then, with `params` `["212417240011"]`:
```sql
with t as (select publicacion_id, fecha, tipo_procedimiento, numero, coalesce(objeto, group_concat(distinct descripcion)) as que, moneda, round(sum(monto_sin_impuestos)) as total, source_url
  from v_adjudicaciones where rut = ? and inciso_norm = 'INTENDENCIA DE MONTEVIDEO' and unidad_norm = 'INTENDENCIA DE MONTEVIDEO' and es_venta = 0 and monto_dudoso = 0
  group by publicacion_id, moneda),
n as (select *, row_number() over (partition by moneda order by total desc) as puesto, count(*) over (partition by moneda) as compras, sum(total) over (partition by moneda) as total_moneda from t)
select * from n where puesto <= 5 order by moneda, puesto
```
Observed spending, payments and fines, in resoluciones: `select grupo, moneda, count(*) as n_actos, round(sum(monto), 2) as total, min(fecha) as desde, max(fecha) as hasta from v_actor_actos where actor_rut = '212417240011' and (grupo <> 'sanciones' or (tipo_acto = 'multa' and resultado = 'sanciona')) group by grupo, moneda`.

**3. ¿En qué quedó la licitación P183924 de la IMM?** `params` `["P183924"]`:
```sql
with c as materialized (select id, fecha, estado, numero, objeto, source_url from compras where inciso_norm = 'INTENDENCIA DE MONTEVIDEO' and unidad_norm = 'INTENDENCIA DE MONTEVIDEO' and numero like ? || '/%')
select c.id as publicacion_id, c.fecha, c.estado, c.numero, c.objeto, a.proveedor, a.rut, a.moneda, round(sum(a.monto_sin_impuestos)) as total, sum(a.monto_dudoso) as lineas_dudosas, max(a.es_venta) as es_venta, c.source_url
from c left join (select * from v_adjudicaciones where publicacion_id in (select id from c)) a on a.publicacion_id = c.id group by c.id, a.proveedor_id, a.moneda
```
Only the call is here. The award is in resoluciones: `select numero, fecha, resultado, actor_ranking, monto, moneda, source_url from v_actos where licitacion = 'P183924' order by fecha`.

**4. ¿Cuánto compró el Estado por año?** 2026 is partial, 2023 lacks three weeks; 2024 goes with and without i410825.
```sql
select anio, moneda, count(distinct case when monto_dudoso = 0 then publicacion_id end) as compras, round(sum(case when monto_dudoso = 0 then monto_sin_impuestos end)) as total,
  sum(monto_dudoso) as lineas_dudosas, round(sum(case when monto_dudoso = 0 and publicacion_id <> 'i410825' then monto_sin_impuestos end)) as sin_i410825
from v_adjudicaciones where es_venta = 0 and moneda in ('UYU', 'USD') group by anio, moneda order by anio, moneda
```

**5. Compras de ambulancias en 2025.** `params` `["ambulancia* OR \"traslado de pacientes\""]`:
```sql
with h as materialized (select c.id from compras_fts join compras c on c.pid = compras_fts.rowid where compras_fts match ? and c.anio = 2025 and c.estado like 'adjudicada%')
select publicacion_id, fecha, inciso, substr(coalesce(objeto, group_concat(distinct descripcion)), 1, 200) as que, moneda, round(sum(monto_sin_impuestos)) as total, count(*) over () as filas, source_url
from v_adjudicaciones where publicacion_id in (select id from h) and es_venta = 0 and monto_dudoso = 0
group by publicacion_id, moneda order by row_number() over (partition by moneda order by sum(monto_sin_impuestos) desc) limit 12
```
The largest of each currency come first. **Never join `compras` or `compras_fts` straight to `v_adjudicaciones`**: it times out or fills the disk. Pick the ids first and use `publicacion_id in (select id from h)`, as here and in example 3.

**6. ¿Está la empresa X en el RUPE?** By RUT, or by name with `denominacion_norm like '%DUCELIT%'`:
```sql
select rut, denominacion, estado, departamento from rupe_registro where rut = ?
```
