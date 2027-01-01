# Coherence with the resoluciones project

Two repositories and two databases, one set of conventions, so one chatbot can load both sets of tools.

| Subject | Convention in both |
|---|---|
| Company key | RUT, **12 digits, as text**, no punctuation (`'210180530011'`). Never a number: RUTs may start with 0 |
| Amounts | a number next to its currency code: `UYU`, `USD`, `EUR`, `UR`, `UI`. Never added across currencies |
| Dates | ISO text, `yyyy-mm-dd`; `anio` is an integer |
| Names | matched UPPERCASE without accents (`*_norm`); `rupe_norm()` and `reso_norm()` are the same function, both available here |
| Individuals | `posible_persona_fisica = 1`; grouped, not named, in rankings. C.I. numbers never leave the tools |
| Tools | same result and error shapes. Every name here starts with `rupe_`, so nothing collides with the ten tools there |
| Runs | idempotent stages logged in `pipeline_runs` |

## Matching a company

1. By RUT: `actores.rut` there = `proveedores.rut` here. This is the only automatic match.
2. When there is no RUT there (the resolution prints only a name), `rupe_find_supplier` with the distinctive words gives
   candidates. Show them; do not assume that equal names are one company.

On 2026-12-31, of the 1,396 RUTs in the resolutions database, 273 are suppliers here, 144 of them suppliers of the
Intendencia. The periods overlap only from October 2025
(first resolution loaded) to mid-April 2026 (last publication).

## The Intendencia de Montevideo here

- Agency: `inciso_norm = 'INTENDENCIA DE MONTEVIDEO'`.
- That agency has two units. The executive is `unidad_norm = 'INTENDENCIA DE MONTEVIDEO'`; the legislature is
  `unidad_norm = 'JUNTA DEPARTAMENTAL DE MONTEVIDEO'`. For the body that signs the resolutions use both conditions.
- Its publications have ids starting with `i`, and numbers with a letter: `D` direct purchase, `A` abbreviated tender,
  `P` public tender (`P176579/2025`).

## Matching a purchase

The resolutions name tenders by the same number (entity `tipo = 'licitacion'`, e.g. `A157160`), usually without the year.
Compare the part before the slash with `numero` here, restricted to the Intendencia. 80 of the 271 tender numbers there are found
here (2026-12-31).

A resolution and a publication are two records of one purchase: do not add their amounts.
