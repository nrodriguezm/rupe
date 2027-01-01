# The official yearly files against the pages

Measured on 2027-01-01. The comparison with the pages is of 2024 and 2025, the years that have pages; 2022 and 2023, loaded later that day, are in
[2022 and 2023](#2022-and-2023-files-without-pages). `rupe compare` prints the tables again.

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
| `ocds-2022.zip` | 2022-12-29 and 2023-01-09 | 27 MB | 103,683 | 291,015 | 41,504 |
| `ocds-2023.zip` | 2023-11-28/29 and 2024-01-15 | 27 MB | 101,737 | 297,591 | 39,166 |
| `ocds-2024.zip` | 2025-02-26/27 | 33 MB | 134,916 | 381,889 | 38,365 |
| `ocds-2025.zip` | 2026-01-19 | 27 MB | 110,063 | 333,595 | 34,497 |

Each ZIP has `a-mm-yyyy.json` (outcomes) and `l-mm-yyyy.json` (calls) per month, one OCDS release per publication: its state when the file was
made, not its history. 29 calls are in both files of 2024 and 2025; the later file is kept. One award is in the files of 2022 and 2023 (`942844`), and several hundred calls are
in two files. The order of loading does not matter.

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
`1164695` (a surgical nail at 12 million, without currency). The thresholds and the list of all years are [below](#implausible-amounts-in-all-years).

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

## 2022 and 2023: files without pages

Same format as 2024 and 2025. Every release was compared with what was loaded: lines, quantities, prices, currencies, dates, buyers and statuses are all equal; the only
differences are seven `R/` numbers too short to be a RUT, treated as personal documents. More than 30 raw releases of each year were also read by eye.

**The 2023 file is cut.** `a-10-2023.json` ends on 9 October: there is no outcome from 10 to 31 October, for any buyer, and the calls of that month are cut too. A month has
some 9,500 outcomes and that one 2,869, so about 6,000 are missing. The files of January to October were made in November 2023 and not again. No other year has a gap of more
than four days. `unify.py` looks for gaps of a week or more (`ocds_archivos.huecos`) and the tools say so in `coverage.aviso`.

| Outcomes | Jan | Feb | Mar | Apr | May | Jun | Jul | Aug | Sep | Oct | Nov | Dec |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 2022 | 6,241 | 6,242 | 9,609 | 6,542 | 9,558 | 10,078 | 8,734 | 9,433 | 8,008 | 8,444 | 9,442 | 11,351 |
| 2023 | 7,564 | 6,799 | 9,910 | 6,509 | 9,788 | 9,743 | 8,680 | 9,982 | 9,214 | **2,869** | 9,913 | 10,766 |

Lines with a supplier's RUT: 99.1 % in both years (2024: 99.3 %, 2025: 99.4 %). Both files were made days or weeks after the last publications, so later adjustments are missing. Lines without
currency are nearer to the price in USD of the same article in 894 of 1,014 that can be compared: USD is still the right inference.

**Totals** in millions, without taxes or sales, with and without `monto_dudoso` lines:

| | UYU with | UYU without | USD with | USD without | EUR | UYI |
|---|---|---|---|---|---|---|
| 2022 | 65,420 | 56,408 | 2,737 | 2,737 | 22.4 | 4,361.5 |
| 2023 (cut) | 73,324 | 59,460 | 3,382 | 2,454 | 23.2 | 4,821.1 |
| 2024 | 509,770 | 99,900 | 2,466 | 2,282 | 24.3 | 1,925.1 |
| 2025 | 135,836 | 64,929 | 2,878 | 2,314 | 19.4 | 162.6 |
| 2026 (partial) | 17,608 | 8,525 | 62 | 62 | 1.5 | |

**Intendencia de Montevideo** (the executive, without the Junta; no flagged lines):

| | UYU million | publications with UYU | USD million |
|---|---|---|---|
| 2022 | 2,485.8 | 10,172 | 7.2 |
| 2023 (cut: 373 outcomes in October instead of some 1,400) | 5,159.9 | 11,258 | 14.8 |
| 2024 | 7,195.5 | 19,804 | 22.6 |
| 2025 | 9,901.4 | 12,628 | 13.0 |
| 2026 to 28 March (partial) | 391.7 | 539 | 0.7 |

## Implausible amounts in all years

`monto_dudoso` marks a line of UYU 3,000 million or more, or USD / EUR 150 million or more: 15 lines. The dollar limit was 100 million until 2022 was loaded: that year
ANCAP paid 100 to 123 million for seven cargoes of crude oil, with the barrel at 108 to 129 dollars. The marked line nearest to the limit is of 184 million, so none was lost.

| New in 2022 and 2023 | Buyer | Amount | |
|---|---|---|---|
| `980082` | ASSE, a hospital's laundry | UYU 9,012 million | error |
| `i409906`, `i412640` | UTE, 200 million litres of gas oil each, from ANCAP | UYU 6,976 and 6,888 million | the unit price is right: probably the ceiling of a real contract |
| `1016798`, `1037827` | UTE | USD 256 and 222 million, inferred currency | probably pesos or an error |
| `1098837` | Universidad de la República, an oscilloscope | USD 450 million, inferred currency | error |

UR, UI and UYI have no limit. Five lines are far above the rest (the next one is of 44 million) and look right: four road contracts of the Ministry of Transport
(`510466`, `606124`, `615984`, `630070`, UYI 1,630 to 2,980 million) and a prison (`985182`, 180 payments of 10.7 million), all with companies created for one public-private contract.

Errors under the limits are not marked: `1055199` is beetroot for UYU 409 million.

## Lines that repeat another: not marked

A mark for lines equal in supplier, article, quantity and price was tried and **is not safe**. 9,712 outcomes of the files have such lines, 17,043 million UYU counting each
group once less, of which 14,407 million are of `i410825` alone (the others: 898 million in 2022, 844 in 2023, 606 in 2024, 287 in 2025).

- No line repeats its item number: each repeated line is an item of its own.
- The pages print what the files leave out. Of 7,031 groups on pages, 6,281 (89 %) differ in their characteristics, 701 only in the item number, and none is identical. In 3,588 of the 3,593
  pages that can be checked, the printed total includes the repeated lines.
- 22 outcomes were read: years of one contract (`i326155`, `i372997`), half-years (`i382477`), cuts of pork (`1187731`), health centres (`1100002`, where the call has the same 467 lines), buildings
  (`i432637`). Three look like a block loaded twice (`i365829`, `i351485`, `i438299`) and nothing in the data tells them from the rest.

**`i410825`** (OSE, 2024, sewerage works until 2029) is UYU 30,266 million, a third of that year, plus USD 81 million. Its suppliers' price lists appear almost whole twice: 416 lines, when the call
has 234. A loading error at the source is likely, and only the resolution can prove it. Without the repeated lines it would be some 15,859 million. Say so when a 2024 total includes it.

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
rupe stats                                                                     # huecos: weeks without outcomes, as in October 2023
rupe compare
```
