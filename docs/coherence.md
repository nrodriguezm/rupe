# Coherence with the resoluciones project

Two repositories and two databases, one set of conventions, so one chatbot can load both sets of tools.

| Subject | Convention in both |
|---|---|
| Company key | RUT, **12 digits, as text**, no punctuation (`'210180530011'`). Never a number: RUTs may start with 0 |
| Amounts | a number next to its currency code: `UYU`, `USD`, `EUR`, `UR`, `UI`. Never added across currencies |
| Dates | ISO text, `yyyy-mm-dd`; `anio` is an integer |
| Names | matched UPPERCASE without accents (`*_norm`); `rupe_norm()` and `reso_norm()` are the same function, both available here |
| Individuals | `posible_persona_fisica = 1`; grouped, not named, in rankings. C.I. numbers never leave the tools, nor does the RUT of a possible individual leave the served copy |
| Tools | same result and error shapes. Every name here starts with `rupe_`, so nothing collides with the ten tools there |
| Canonical name | the RUPE register's, when the RUT is in it (`proveedores.nombre`, `en_rupe = 1`) |
| Runs | idempotent stages logged in `pipeline_runs` |

## Matching a company

1. By RUT: `actores.rut` there = `proveedores.rut` here. This is the only automatic match. It does not work for a supplier flagged as a possible natural person, whose RUT the served copy
   leaves out; 46 RUTs of companies or organisations there (2027-01-01; 63 before the last words added to the rule) are flagged here.
   More than half of them have the name of a person, and the others one that does not say what they are. Look for those by name.
2. When there is no RUT there (the resolution prints only a name), `rupe_find_supplier` with the distinctive words gives
   candidates. Show them; do not assume that equal names are one company.

Measured on 2027-01-01, with 2022 to 2025 loaded here and 48,592 resolutions there (2023-11-01 to 2026-12-30). Distinct RUTs of `actores`:

| | in `actores` | with an award here | of them, by the Intendencia | in the register |
|---|---|---|---|---|
| all | 3,518 | 1,025 | 621 (537 since 2024) | 1,926 |
| `empresa` | 2,900 | 892 | 547 | |
| `organizacion` | 295 | 100 | 64 | |
| `organismo_publico` | 36 | 23 | 7 | |
| `persona_fisica` | 290 | 12 | 4 | |
| without the RUTs taken from the register by name (`rut_fuente = 'registro'`) | 3,121 | 786 | 452 | |

Before the yearly files, 273 RUTs had an award here and 144 by the Intendencia. Types add to more than the total when two actors share a RUT.

## What the RUPE register can give to the other project (measured on 2027-01-01)

Register of November 2026: 107,459 RUTs. Resolutions database: 2,823 distinct RUTs in `actores`. This was measured earlier that day than the table above (3,518), with fewer resolutions
loaded there.

| Actors with RUT | distinct RUTs | in the register |
|---|---|---|
| `empresa` | 2,364 | 1,209 (51 %) |
| `organizacion` | 180 | 137 |
| `organismo_publico` | 35 | 28 |
| `persona_fisica` | 246 | 46 |
| all | 2,823 | 1,419 (50 %) |

Half is expected: the register only has those who want to sell to the state, and the resolutions also name companies that ask for permits.

**Companies without a RUT there: 982.** How many get one from a name that is equal and belongs to exactly one RUT of the register:

| Comparison | unique | ambiguous | no match |
|---|---|---|---|
| `*_norm` equal (uppercase, no accents) | 112 | 0 | 870 |
| also without punctuation, and with the legal form unified (`S.A.` = `S A` = `SOCIEDAD ANONIMA`, `LTDA` = `S.R.L.`) | **327** | 0 | 655 |

How right are they? Two checks of the second comparison:

- By eye, 30 random matches: 30 of 30 are the same name, different only in punctuation or in how the legal form is written. This cannot tell
  two companies with one name apart.
- Against the truth, on the 760 company actors whose RUT is known there and whose name matches: 745 agree, **98.0 %**. Of the 15 that do
  not, 5 have a RUT with a wrong check digit in the resolutions, so the register is probably the right one; 10 have a valid, different RUT
  there: mostly short or generic names (`Comercial SRL`, `Fresa SRL`), where the match is another company.

46 of the 327 are individuals trading under their own name. Leave them out: 281 remain, all with a legal form in the name. Keep the origin
of each RUT (`rut_fuente = 'rupe_nombre'`) so that it can be told from one printed in a resolution, and never let it replace one. 29 of the
327 RUTs already belong to another actor there: those are two actors to merge, or a wrong match; they need a look.

### The export: `ruts.csv`

`rupe export-ruts [--dir DIR]` writes `ruts.csv` (default `$RUPE_DATA_DIR/export/`, on spider1 `~/rupe-data/export/ruts.csv`): UTF-8, comma, header
`rut,nombre,estado,nombre_norm`, one row per RUT of the register with a right check digit, ordered by RUT. Run it again after loading a new
month. **Companies and organisations only**: no C.I. rows, no foreign numbers, no addresses, and no sole proprietors, who hold a RUT with 12 digits like any company.

Who stays is decided by the name (`es_organizacion` in `rupe/transforms/documentos.py`), and a name that says nothing is a person. A row is kept when its name has:

- a legal form (`SA`, `SAS`, `SRL`, `SC`, `Y CIA`, `SUCURSAL`, ...; not `CIA` alone, nor the ones that could be two initials, like `SL`), after the steps below, so that `S.A.` counts; or
- a word of organisations (`COOPERATIVA`, `ASOCIACION`, `CLUB`, `FUNDACION`, `INTENDENCIA`, `VIVIENDA`, `EDIFICIO`, ...).

Words that are also surnames or given names here do not count alone: `CAMARA`, `IGLESIA`, `CAJA`, `BANCO`, `URUGUAY`, `MERCADO`, `BAUTISTA`. Of the 107,458 right RUTs of November 2026,
38,447 stay and 69,011 are left out. Samples of 50 of each were read: no person among the kept, no organisation among the dropped. The cost is a few hundred real organisations with
nothing in the name to tell (`AGAPE`, `MANOS DEL URUGUAY`); look for those with the query tools. The rule is by name, so a stray person is possible.

- `nombre`: the register's name, as printed there. `estado`: `ACTIVO`, `EN INGRESO`, `BAJA DGI`, `BAJA VOLUNTARIA`.
- `nombre_norm`: the comparison key, **not** the `*_norm` of the databases (which keep punctuation and the legal form). Apply the same steps to
  the other name and compare for equality (`nombre_clave` in `rupe/transforms/normalize.py`):

1. Delete apostrophes and loose accents (`D'Angelo` -> `DAngelo`).
2. `norm`: Unicode NFKD, combining marks dropped (`Á` -> `A`, `Ñ` -> `N`, `Ü` -> `U`), uppercase, spaces collapsed.
3. `&` -> ` Y `. Then every run of characters other than `A-Z` and `0-9` -> one space; trim.
4. A final `S A S`, `S R L` or `S A` is joined (`SAS`, `SRL`, `SA`).
5. Every other run of single letters is joined: `A N C A P` -> `ANCAP`, `J C PEREZ` -> `JC PEREZ`.
6. Legal forms, as whole words anywhere, in this order: `SOCIEDAD POR ACCIONES SIMPLIFICADA(S)` and `SOCIEDAD ANONIMA SIMPLIFICADA` -> `SAS`;
   `SOCIEDAD [DE] RESPONSABILIDAD LIMITADA` (or `LTDA`) -> `SRL`; `SOCIEDAD ANONIMA` -> `SA`; `LIMITADA`, `LTDA` -> `SRL`.
7. A legal form repeated in a row is kept once.

The legal form is unified, not removed: `X SA` and `X SRL` stay different. The key is not unique: when several RUTs share one, do not choose.
The 327 matches above were measured with an earlier version of these steps.

## The Intendencia de Montevideo here

- Agency: `inciso_norm = 'INTENDENCIA DE MONTEVIDEO'`.
- That agency has two units. The executive is `unidad_norm = 'INTENDENCIA DE MONTEVIDEO'`; the legislature is
  `unidad_norm = 'JUNTA DEPARTAMENTAL DE MONTEVIDEO'`. For the body that signs the resolutions use both conditions.
- Most of its purchases (17 of 20 in 2024) are direct, without a call, and come from the yearly files without number or object: they can only be matched by company, date and amount.
- Its publications have ids starting with `i`, and numbers with a letter: `D` direct purchase, `A` abbreviated tender,
  `P` public tender (`P176579/2025`).

## Matching a purchase

The resolutions name tenders by the same number (entity `tipo = 'licitacion'`, e.g. `A157160`), usually without the year.
Compare the part before the slash, letter included, with `numero` here, restricted to the executive unit of the Intendencia.

On 2027-01-01, **234 of the 517 tender numbers there are found here**, none of them in two purchases. 193 have their outcome here. The pages alone give 120 (80 of 271 on 2026-12-31). The
letter matters: none of the 22 numbers without one matches. The rest are mostly old numbers (`LP 705/2018`, some 70), numbers from before 2022, and those after April 2026.

Of the acts that name a beneficiary with RUT, 7 could be compared by hand and 4 have the supplier published here. The others are acts about a reiterated payment or an appeal, not the award.

A resolution and a publication are two records of one purchase: do not add their amounts.
