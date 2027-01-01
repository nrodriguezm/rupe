# The official yearly files against the pages

Measured on 2027-01-01 with the files of 2024 and 2025. `rupe compare` prints the tables again.

## Verdict

**For closed years the yearly file is the base, and the pages add detail to one purchase in four.** The pages are not a complete record: the old
collector only found purchases that had a published call. Of the 244,979 outcomes of 2024 and 2025 in the files, 61,246 are on pages; the other
183,733 (75 %) were missing here, 183,352 of them without a call (direct purchases, and extensions of contracts). Where both have a publication
they say the same: 99.99 % of the supplier sets and of the amounts, once two explained causes are set aside.

- **Files:** all outcomes, suppliers and lines. Needed for any total, ranking or "who sells to whom".
- **Pages:** object, procedure, number, kind of outcome, totals with taxes, losing bidders, links between a contract and its extensions, and
  adjustments published after the file was made. Keep them; do not fetch those of closed years again.
- **Collector:** only for the current year, until its file comes out. Its list of publications is the address the old collector used, so it
  will probably miss the purchases without a call too (not checked: nothing was requested from that site). 2026 totals stay partial until the 2026 file is loaded.

## The files

[Datos Históricos de Compras](https://catalogodatos.gub.uy/dataset/arce-datos-historicos-de-compras): one ZIP per year, published in January or February of the
next one. On 2027-01-01 the list ends in 2025: **there is no 2026 file yet**. The page lists no documentation; the
[mapping sheet and the publication policy](https://www.gub.uy/agencia-reguladora-compras-estatales/datos-y-estadisticas/datos/open-contracting) are on ARCE's site.

| File | Made on | Size | Outcomes | Award lines | Calls |
|---|---|---|---|---|---|
| `ocds-2024.zip` | 2025-02-26/27 | 33 MB | 134,916 | 381,889 | 38,365 |
| `ocds-2025.zip` | 2026-01-19 | 27 MB | 110,063 | 333,595 | 34,497 |

Each ZIP has `a-mm-yyyy.json` (outcomes) and `l-mm-yyyy.json` (calls) per month, one OCDS release per publication: its state when the file was
made, not its history. 29 calls are in both files; the later file is kept.

| Fact | Detail |
|---|---|
| Id | `ocid` = `ocds-yfs5dr-` + the id used here |
| Release id | `adjudicacion-` award, `cancelacion_adjudicacion-` void, `llamado-` inside `a-*` an outcome without lines (ANTEL and others: total only) |
| Dates | marked `Z`, but they are the local time of the page: equal to the minute in all 61,246 |
| Buyer | code `inciso-unit` and the name of the unit; no name for the inciso. Taken from the pages with the same code (`ocds_compradores`); 166 outcomes have no buyer |
| Supplier | `R/` RUT, `C/` identity card, `X/` foreign company, `T/` treasury, `G/` `N/` `E/` other personal documents |
| Price | unit price **without taxes**, and quantity. No total with taxes |
| Missing currency | 26,170 lines have `null`: dollars of another exchange rate (`U$S B`, `U$SP`). On the pages 99.9 % of those lines are USD, the rest EUR |
| `UYI` | 196 lines; the file uses it for **both UR and UI** (the pages say UR in 9 of 10) |
| Item | the catalogue's name of the article, without the page's characteristics |
| `submissionMethodDetails` | carries text of other publications in many releases: not loaded |

**Only in the files:** purchases without a call; extensions and renewals as publications of their own (6,584 of the 7,493 linked from the pages, with the
amount of the extension alone, although the policy says that the API leaves them out); the lines after number 100.

**Only on the pages:** object, procedure and number of the purchases without a call (the files have them only through the call); void, no offers or all
rejected (the files say `cancelled award` for the three); totals with taxes; losing bidders; the kind and date of each adjustment; framework agreements
(7 here).

## Comparison

**Outcomes**

| | 2024 | 2025 |
|---|---|---|
| In both | 30,685 | 30,561 |
| Only on the pages | 176 | 87 |
| Only in the files, without a call | 103,875 | 79,477 |
| Only in the files, with a call | 356 | 25 |

The 263 that the files lack: 253 of OSE, 7 framework agreements, 3 others. By month the files have between 3 and 8 times the outcomes of the pages, every
month (`rupe compare`).

**Calls without outcome: 9,752 on the pages, and none of them has one in the files.** The pages were captured in April 2026, after both files were made, so these
calls really had no published outcome. 507 are marked `cancelled` in the files, which the pages do not show.

**Outcomes in both** (61,246): same date in all; same unit in 61,191 (the other 55 are one faculty that changed its name); same answer to "was there an award" in 61,153.
Of the other 93, 91 are awards that the page shows with a total of zero and no lines.

**Outcomes with lines in both** (54,592):

| | n | same RUTs | same number of lines |
|---|---|---|---|
| Complete page, no later adjustment | 54,390 | 54,384 | 54,389 |
| Complete page, adjusted after the file was made | 84 | 47 | 53 |
| Page with its last lines missing (over 100) | 118 | 63 | 0 |

**Amounts** (quantity by unit price, per publication and currency):

| | UYU | USD | EUR |
|---|---|---|---|
| Compared | 48,839 | 6,774 | 67 |
| Equal to the cent | 48,664 | 6,737 | 63 |
| Within 1 % | 25 | 3 | 0 |
| Different | 150 | 34 | 4 |

45 of the differing publications with a complete page were read one by one. Patterns, all explained:

1. **Adjusted later** (72 of 87): a correction, cancellation, re-award or transfer of contract dated after the file. The page is right. A transfer changes the supplier and not
   the amount.
2. **No quantity on the page** (8): the page prints none and no amount; the file says 1 or the real quantity.
3. **Short lists** (7): not awards; the page prints no supplier and the file does.
4. Apart from those, the 118 pages with missing lines: the file is right.

**Implausible amounts.** Two of the four UTE lines are in the files with the same numbers (`1154329`, `1210976`): the error is in the source. The other two are of 2026.
The files add five: `1102418` and `1098392` (UTE), `1041719` (UTE, USD 294 million of software), `1287667` (ANCAP, USD 270 million of additive) and
`1164695` (a surgical nail at 12 million, without currency). ANCAP's crude oil, up to USD 92 million a cargo, is plausible, so the USD and EUR threshold is now 100
million. **Below the threshold**, `i410825` (OSE, 2024, sewerage works until 2029) is UYU 30,266 million, a third of that year, and 14,400 million of it are lines
that repeat another one. They may be different areas or a loading error; the file does not tell. Say so when a 2024 total includes it.

**Money** (without taxes, sales or doubtful lines):

| | on the pages too | only in the files |
|---|---|---|
| 2024 UYU | 16,300 million | 83,600 million |
| 2025 UYU | 29,216 million | 35,713 million |
| 2024 USD | 115 million | 2,167 million |
| 2025 USD | 166 million | 2,149 million |

**Intendencia de Montevideo** (agency, UYU without taxes):

| | pages | files | together |
|---|---|---|---|
| 2024 | 1,269 million, 2,998 publications | 7,268 million, 19,967 | 7,268 million, 19,966 |
| 2025 | 2,633 million, 2,705 publications | 9,969 million, 12,762 | 9,969 million, 12,761 |
| 2026 to 13 April | 398 million, 546 | no file | 398 million (partial) |

A concession that pays the Intendencia (UYU 957 million, 2025) counted as negative spending before; it is now `es_venta`.

## How the two are put together

`rupe/jobs/unify.py` fills `compras`, one row per publication, and `v_adjudicaciones` shows the lines of the source that it names. Nothing is added twice.

1. Header (`fuente`): the page if there is one; else the file, with the texts of its call.
2. Outcome and lines (`fuente_lineas`): the page, because it has the totals with taxes, except when
   - the page is still a call and the file has the outcome;
   - the page lacks lines and the file has more (118 publications);
   - the file is newer than the page and its outcome, lines or suppliers say something else (none today; it will matter with the 2026 file).
3. Void or rejected outcomes and short lists may carry lines in both sources. They are in `v_lineas` and do not count as awards.

The source tables (`publicaciones`, `adjudicaciones`, ..., `ocds_*`) are not changed by this, and `compras` is rebuilt by `rupe suppliers`, `rupe replay` and `rupe bulk`.

## Loading a year

```bash
# by hand, from the dataset page; at least 10 seconds between requests to that host, never its /api/
rupe bulk --zip /data/bulk/ocds-2026.zip --source-url URL --downloaded DATE     # replaces that year; under a minute
rupe compare
```
