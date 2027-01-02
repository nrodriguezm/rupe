-- One local file. Dates are ISO text, amounts are real numbers next to their currency, RUTs are 12-digit text.

-- Every raw detail page seen. `ultimo` = 1 on the latest capture of each publication, the one that is parsed.
create table if not exists raw_files (
  path            text primary key,       -- relative to one of the directories of RUPE_RAW_DIR
  publicacion_id  text not null,
  capturado       text not null,          -- UTC timestamp of the capture (file mtime)
  bytes           integer not null,
  sha256          text not null,
  anio            integer,                -- year of "Fecha Publicación"
  ultimo          integer not null default 0,
  parser_version  text,                   -- null = pending
  error           text
);
create index if not exists raw_files_pub on raw_files(publicacion_id, capturado);
create index if not exists raw_files_pending on raw_files(ultimo, parser_version, anio);

-- Further pages of lines (items/<id>-p<n>-<hash>.html).
create table if not exists raw_items (
  path            text primary key,
  publicacion_id  text not null,
  pagina          integer not null,
  capturado       text not null,
  bytes           integer not null
);
create index if not exists raw_items_pub on raw_items(publicacion_id, pagina, capturado);

create table if not exists publicaciones (
  pid                 integer primary key,   -- rowid of publicaciones_fts
  id                  text not null unique,  -- the site's id: '1331596', or 'i416897' for purchases published by another system
  clase               text not null,         -- llamado | resultado
  tipo_procedimiento  text,
  numero              text,
  anio_compra         integer,
  inciso              text,
  unidad_ejecutora    text,
  inciso_norm         text,
  unidad_norm         text,
  objeto              text,
  fecha_publicacion   text,
  hora_publicacion    text,
  anio                integer,
  recepcion_ofertas   text,
  estado              text not null,
  numero_resolucion   text,
  fecha_resolucion    text,
  fecha_compra        text,
  monto_total         real,
  moneda              text,
  moneda_orig         text,
  fondos_rotatorios   integer,
  n_items             integer not null,
  paginas_items       integer not null,      -- pages of lines on the site, 100 per page
  paginas_capturadas  integer not null default 1,   -- fewer than paginas_items: the last lines are missing
  suma_items          real,                  -- sum of the awards when all are in `moneda`
  cuadra              integer,               -- 1 = suma_items equals monto_total (tolerance 1 or 0.01 %)
  source_url          text not null,
  raw_path            text not null,
  capturado           text not null,
  n_capturas          integer not null,
  parser_version      text not null
);
create index if not exists publicaciones_fecha on publicaciones(fecha_publicacion);
create index if not exists publicaciones_comprador on publicaciones(inciso_norm, anio);
create index if not exists publicaciones_estado on publicaciones(anio, estado);

create table if not exists proveedores (
  id                      integer primary key,
  tipo_doc                text not null,     -- RUT | CI | EMPRESA_EXTRANJERA | TESORERIA | ...
  doc                     text not null,     -- the RUT / foreign id; for documents of persons an opaque reference 'P-<n>'
  rut                     text,              -- 12 digits, only when tipo_doc = 'RUT'
  rut_valido              integer,           -- check digit
  nombre                  text,
  nombre_norm             text,
  n_nombres               integer,
  posible_persona_fisica  integer not null default 0,
  n_adjudicaciones        integer,           -- publications with an award
  n_participaciones       integer,           -- publications where it is listed as participant
  primera_fecha           text,
  ultima_fecha            text,
  rupe_estado             text,              -- from the register, null when it was not loaded or has no such RUT
  en_rupe                 integer,           -- 1 = the RUT is in the register (`nombre` is the register's), 0 = it is not, null = no RUT or no register
  documento_tipo          text,              -- this pair: the document of who has no RUT. Filled only in a copy published with RUPE_MASK=0, null everywhere else
  documento_numero        text,
  unique (tipo_doc, doc)
);
create index if not exists proveedores_rut on proveedores(rut);
create index if not exists proveedores_nombre on proveedores(nombre_norm);

-- Numbers of C.I. and other personal documents. No query tool can read this table.
create table if not exists documentos_personales (
  id        integer primary key,
  tipo_doc  text not null,
  numero    text not null,
  unique (tipo_doc, numero)
);

create table if not exists proveedor_nombres (
  proveedor_id  integer not null references proveedores(id) on delete cascade,
  nombre        text not null,
  n             integer not null,
  primary key (proveedor_id, nombre)
) without rowid;

create table if not exists adjudicaciones (
  id                   integer primary key,
  publicacion_id       text not null references publicaciones(id) on delete cascade,
  orden                integer not null,
  item_nro             integer,
  descripcion          text,
  cod_articulo         text,
  caracteristicas      text,
  proveedor_id         integer references proveedores(id),
  proveedor_rut        text,
  proveedor_nombre     text,                 -- as printed on this page
  variacion            text,
  cantidad             real,
  unidad               text,
  precio_unitario      real,                 -- without taxes
  monto_total          real,                 -- with taxes
  moneda               text,
  moneda_orig          text,
  regimen_preferencia  text
);
create index if not exists adjudicaciones_pub on adjudicaciones(publicacion_id);
create index if not exists adjudicaciones_prov on adjudicaciones(proveedor_id);
create index if not exists adjudicaciones_rut on adjudicaciones(proveedor_rut);

-- What a call asks for (no supplier yet).
create table if not exists items_llamado (
  id              integer primary key,
  publicacion_id  text not null references publicaciones(id) on delete cascade,
  orden           integer not null,
  item_nro        integer,
  descripcion     text,
  cod_articulo    text,
  caracteristicas text,
  cantidad        real,
  unidad          text
);
create index if not exists items_llamado_pub on items_llamado(publicacion_id);

create table if not exists participantes (
  publicacion_id  text not null references publicaciones(id) on delete cascade,
  proveedor_id    integer not null references proveedores(id),
  nombre          text,
  primary key (publicacion_id, proveedor_id)
) without rowid;
create index if not exists participantes_prov on participantes(proveedor_id);

create table if not exists relaciones (
  id              integer primary key,
  publicacion_id  text not null references publicaciones(id) on delete cascade,
  tipo            text not null,             -- ampliacion | renovacion | ajuste
  etiqueta        text,
  relacionada_id  text,                      -- publication id of the extension (may not be captured)
  fecha           text,
  monto           real,                      -- with taxes
  moneda          text
);
create index if not exists relaciones_pub on relaciones(publicacion_id);

create table if not exists adjuntos (
  id              integer primary key,
  publicacion_id  text not null references publicaciones(id) on delete cascade,
  tipo            text not null,             -- pliego | aclaracion | resolucion | reiteracion_gasto
  url             text not null,
  nombre          text,
  tamano          text
);
create index if not exists adjuntos_pub on adjuntos(publicacion_id);

-- Attachment files on disk (attachments/ and attachment_text/), by publication.
create table if not exists archivos (
  path            text primary key,
  publicacion_id  text not null,
  tipo            text not null,             -- original | texto
  bytes           integer not null
) without rowid;
create index if not exists archivos_pub on archivos(publicacion_id);

-- RUPE register, one monthly CSV at a time. The fiscal address is not loaded: many suppliers are individuals.
create table if not exists rupe_registro (
  pais                    text not null,
  tipo_doc                text not null,     -- RUT | CI | EXTRANJERO | OTRO, deduced from the number (the file has no type)
  identificacion          text not null,     -- the RUT; for every other type an opaque reference 'P-<n>'
  rut                     text,              -- 12 digits, only when tipo_doc = 'RUT'
  denominacion            text not null,
  denominacion_norm       text not null,
  posible_persona_fisica  integer not null,
  localidad               text,
  departamento            text,
  estado                  text,              -- ACTIVO | EN INGRESO | BAJA DGI | BAJA VOLUNTARIA
  documento_tipo          text,              -- as in proveedores, and only for who is there too
  documento_numero        text,
  primary key (pais, tipo_doc, identificacion)
) without rowid;
create unique index if not exists rupe_registro_rut on rupe_registro(rut);
create index if not exists rupe_registro_nombre on rupe_registro(denominacion_norm);

-- Every register file ever loaded; the last one is what rupe_registro holds.
create table if not exists rupe_archivos (
  id           integer primary key,
  archivo      text not null,
  mes          text,                         -- yyyy-mm, from the file name
  source_url   text,
  descargado   text,                         -- ISO date of the download
  sha256       text not null,
  bytes        integer not null,
  filas        integer not null,
  cargado_en   text not null default (datetime('now'))
);

-- How far the collector got, one row per list (rupe/jobs/recoleccion.py). Empty when it never ran.
create table if not exists recoleccion (
  lista        text primary key,             -- llamados: purchases with a call, by the day of the call | resultados: every outcome, by its day
  desde        text not null,
  hasta        text not null,                -- last day whose publications are all here
  actualizado  text not null                 -- when that list was last read (UTC)
);

-- Every unbroken run of days read whole of each list: the last one of them is in `recoleccion`.
create table if not exists recoleccion_tramos (
  lista        text not null,
  desde        text not null,
  hasta        text not null,
  actualizado  text not null,                -- UTC
  primary key (lista, desde)
);

-- Years without a yearly file, by month of publication (rupe/jobs/cobertura.py).
create table if not exists cobertura_mensual (
  anio                  integer not null,
  mes                   integer not null,
  llamados              integer not null,    -- calls without an outcome here
  resultados            integer not null,
  completo              integer not null,    -- 1: the collector read the list of outcomes of each of its days
  completitud_estimada  real,                -- %: these outcomes over those of the same month of anio_referencia, 100 at most. How much is loaded, not how much was bought
  anio_referencia       integer,             -- the last year with a whole yearly file
  con_lineas_faltantes  integer not null,    -- outcomes of more than 100 lines: only the first 100 are here
  primary key (anio, mes)
);

-- ---------------------------------------------------------------- official yearly files (OCDS), `rupe bulk`
-- Kept apart from the tables above, which come from the pages of the site. docs/bulk.md compares both.
create table if not exists ocds_archivos (
  id           integer primary key,
  archivo      text not null unique,
  tipo         text not null,                -- zip | documento
  anio         integer,                      -- year of the ZIP, from the names of its members
  source_url   text,
  descargado   text,                         -- ISO date of the download
  sha256       text not null,
  bytes        integer not null,
  generado     text,                         -- newest `publishedDate` of its packages
  releases     integer,
  cargado_en   text not null default (datetime('now')),
  huecos       text                          -- JSON [[from, to], ...]: days of the year without any outcome, when they are many (rupe/jobs/unify.py)
);

-- One row per call. The site's id is the one of `publicaciones`.
create table if not exists ocds_llamados (
  publicacion_id      text primary key,
  release_id          text not null,
  archivo_anio        integer not null,      -- the yearly file it came from
  paquete             text not null,         -- 'l-03-2024.json'
  fecha               text, hora text, anio integer,
  comprador_cod       text,                  -- '29-19' = inciso 29, unit 19
  comprador           text,                  -- name of the unit; the file has no name for the inciso
  tipo_procedimiento  text,
  numero              text,
  anio_compra         integer,
  objeto              text,
  recepcion_ofertas   text,
  estado              text,                  -- active | cancelled | null, as in the file
  n_items             integer not null,
  n_aclaraciones      integer not null
);

create table if not exists ocds_items_llamado (
  id              integer primary key,
  publicacion_id  text not null references ocds_llamados(publicacion_id) on delete cascade,
  orden           integer not null,
  item_nro        integer,
  descripcion     text,
  cod_articulo    text,                      -- null when the line is not in ARCE's catalogue
  cantidad        real,
  unidad          text
);
create index if not exists ocds_items_llamado_pub on ocds_items_llamado(publicacion_id);

-- One row per outcome. tipo_procedimiento, numero and objeto are only filled for the few outcomes without lines.
create table if not exists ocds_resultados (
  publicacion_id      text primary key,
  release_id          text not null,
  archivo_anio        integer not null,
  paquete             text not null,
  fecha               text, hora text, anio integer,
  comprador_cod       text,
  comprador           text,
  tipo_procedimiento  text,
  numero              text,
  anio_compra         integer,
  objeto              text,
  estado              text not null,         -- adjudicada | sin_adjudicacion (void, rejected or withdrawn: the file does not tell which)
  fecha_compra        text,
  monto_total         real,                  -- only for outcomes without lines; with taxes
  moneda              text,
  documento_url       text,
  n_items             integer not null
);
create index if not exists ocds_resultados_fecha on ocds_resultados(fecha);
create index if not exists ocds_resultados_comprador on ocds_resultados(comprador_cod, anio);

create table if not exists ocds_adjudicaciones (
  id                   integer primary key,
  publicacion_id       text not null references ocds_resultados(publicacion_id) on delete cascade,
  orden                integer not null,
  item_nro             integer,
  descripcion          text,
  cod_articulo         text,
  proveedor_id         integer references proveedores(id),
  proveedor_rut        text,
  proveedor_nombre     text,
  cantidad             real,
  unidad               text,
  precio_unitario      real,                 -- without taxes
  monto_sin_impuestos  real,                 -- cantidad x precio_unitario; the file has no total with taxes
  moneda               text                  -- null when the file has none
);
create index if not exists ocds_adjudicaciones_pub on ocds_adjudicaciones(publicacion_id);
create index if not exists ocds_adjudicaciones_prov on ocds_adjudicaciones(proveedor_id);

create virtual table if not exists publicaciones_fts using fts5(
  objeto, items, comprador, tokenize = 'unicode61 remove_diacritics 2'
);

-- ---------------------------------------------------------------- both sources together, rebuilt by rupe/jobs/unify.py
-- Names of the buyers of the files. The inciso comes from the pages with the same code.
create table if not exists ocds_compradores (
  codigo            text primary key,         -- '29-19'
  nombre            text,
  inciso            text,
  unidad_ejecutora  text,
  n_paginas         integer not null          -- pages that say so; 0 = the inciso is that of the other units with the same number
);

-- One row per publication. Which source gives what: docs/bulk.md.
create table if not exists compras (
  pid                 integer primary key,    -- rowid of compras_fts
  id                  text not null unique,
  clase               text not null,          -- llamado | resultado
  fuente              text not null,          -- of these columns: pagina | archivo
  fuente_lineas       text,                   -- of the outcome and its lines: pagina | archivo; null for calls
  inciso              text,
  unidad_ejecutora    text,
  inciso_norm         text,
  unidad_norm         text,
  tipo_procedimiento  text,                   -- null for purchases without a call that only the files have
  numero              text,
  anio_compra         integer,
  objeto              text,                   -- null like tipo_procedimiento: see articulos
  articulos           text,                   -- what was bought, by the catalogue's names; only when fuente = 'archivo'
  fecha               text,                   -- publication date
  hora                text,
  anio                integer,
  recepcion_ofertas   text,
  estado              text not null,
  fecha_compra        text,
  monto_total         real,                   -- printed total, with taxes; almost never filled when fuente = 'archivo'
  moneda              text,
  n_items             integer not null,
  lineas_faltantes    integer not null,       -- 1 = the last lines are missing
  cuadra              integer,
  original_id         text,                   -- this is an extension or renewal of that publication
  source_url          text not null,
  monto_total_con_impuestos  real,            -- monto_total under a name that says it includes taxes
  publicacion_id      text                    -- id under the name it has in every other table
);
create index if not exists compras_fecha on compras(fecha);
create index if not exists compras_comprador on compras(inciso_norm, anio);
create index if not exists compras_unidad on compras(inciso_norm, unidad_norm);
create index if not exists compras_estado on compras(anio, estado);
create index if not exists compras_original on compras(original_id);
create index if not exists compras_publicacion on compras(publicacion_id);

create virtual table if not exists compras_fts using fts5(
  objeto, items, comprador, tokenize = 'unicode61 remove_diacritics 2'
);

-- The largest purchases of each year and currency, without the state's sales, by the amount without implausible lines (rupe/jobs/mayores.py).
create table if not exists mayores_compras (
  anio                    integer not null,
  moneda                  text,
  puesto                  integer not null,     -- 1 to 10, by year and currency
  publicacion_id          text not null,
  fecha                   text,
  total_sin_impuestos     real not null,        -- without the implausible lines
  inciso                  text,
  inciso_norm             text,
  unidad_ejecutora        text,
  numero                  text,
  que                     text,                 -- the object, or the main item
  rubro_principal         text,                 -- the item with most of the money
  rubro_principal_pct     real,
  proveedores             integer not null,     -- how many; their names are not here
  lineas_dudosas          integer not null,     -- implausible lines, left out of the total
  monto_lineas_dudosas    real,
  aviso_lineas_repetidas  text,
  empates                 integer not null,     -- other purchases of that year with exactly the same amount
  empate_con              text,                 -- their ids, with commas; also those after the tenth place
  source_url              text not null
);
create index if not exists mayores_compras_anio on mayores_compras(anio, moneda, puesto);

-- What the whole state bought by year and currency, without its sales (rupe/jobs/anuales.py). Amounts are not rounded: round them after adding.
create table if not exists totales_anuales (
  anio                             integer,
  moneda                           text,
  publicaciones                    integer not null,     -- implausible lines included, like lineas and total_sin_impuestos
  publicaciones_sin_dudosas        integer not null,
  lineas                           integer not null,
  lineas_dudosas                   integer not null,
  total_sin_impuestos              real,
  total_sin_impuestos_sin_dudosas  real,
  monto_lineas_dudosas             real
);

create table if not exists pipeline_runs (
  id           integer primary key,
  job_name     text not null,
  started_at   text not null default (datetime('now')),
  finished_at  text,
  status       text not null default 'running',
  metrics      text
);

-- ---------------------------------------------------------------- views
-- One row per award line of both sources, each publication from one of them (fuente), with the supplier's canonical name.
-- monto_sin_impuestos = cantidad x precio_unitario, in both. monto_con_impuestos is only printed on the pages: null when fuente = 'archivo'.
-- moneda_inferida = 1: the file leaves the currency out when it is a dollar of another exchange rate; on the pages those lines are USD.
-- moneda 'UYI' (files): the file gives this one code to both UR and UI.
-- Outcomes declared void or rejected, and short lists, may print lines: they are in v_lineas and not here.
-- es_venta = 1: the state sells, lets or grants a concession (any line with a negative price): that money is income.
-- monto_dudoso = 1: a single line, without taxes, of UYU 3,000 million or more, or 150 million USD / EUR (a cargo of crude oil reached 123 million
-- in 2022). To be checked against the attached resolution: most are typing errors. No limit for UR, UI and UYI: the five lines of 1,600 to 3,000
-- million UYI look like public-private contracts of roads and a prison, which pay over many years.
-- Lines that repeat another one are not marked: docs/bulk.md says why.
drop view if exists v_lineas;
create view v_lineas as
select 'pagina' as fuente, a.id as linea_id, a.publicacion_id, a.item_nro, a.descripcion, a.caracteristicas, a.cod_articulo, a.cantidad, a.unidad,
       a.precio_unitario, round(a.cantidad * a.precio_unitario, 2) as monto_sin_impuestos, a.monto_total as monto_con_impuestos, a.moneda,
       0 as moneda_inferida, a.proveedor_id, a.proveedor_rut, a.proveedor_nombre, a.orden
from adjudicaciones a join compras c on c.id = a.publicacion_id where c.fuente_lineas = 'pagina'
union all
select 'archivo', a.id, a.publicacion_id, a.item_nro, a.descripcion, null, a.cod_articulo, a.cantidad, a.unidad,
       a.precio_unitario, a.monto_sin_impuestos, null, coalesce(a.moneda, 'USD'),
       a.moneda is null, a.proveedor_id, a.proveedor_rut, a.proveedor_nombre, a.orden
from ocds_adjudicaciones a join compras c on c.id = a.publicacion_id where c.fuente_lineas = 'archivo';

-- The same with its publication. Both halves are written out so that a filter on the buyer, the supplier or the year reaches the indexes.
drop view if exists v_adjudicaciones;
create view v_adjudicaciones as
select 'pagina' as fuente, a.id as linea_id, a.publicacion_id, p.fecha, p.anio, p.tipo_procedimiento, p.numero,
       p.inciso, p.unidad_ejecutora, p.inciso_norm, p.unidad_norm, p.estado, p.objeto, p.original_id,
       a.item_nro, a.descripcion, a.cod_articulo, a.cantidad, a.unidad, a.precio_unitario,
       round(a.cantidad * a.precio_unitario, 2) as monto_sin_impuestos, a.monto_total as monto_con_impuestos,
       a.moneda, 0 as moneda_inferida, a.proveedor_id, v.nombre as proveedor, v.rut, v.tipo_doc, v.posible_persona_fisica, v.en_rupe, p.cuadra,
       (coalesce(p.tipo_procedimiento, '') like 'Venta/Arrendamiento%' or coalesce(a.precio_unitario, 0) < 0) as es_venta,
       coalesce(abs(coalesce(a.cantidad * a.precio_unitario, a.monto_total)) >= case a.moneda when 'UYU' then 3e9 when 'USD' then 1.5e8 when 'EUR' then 1.5e8 end, 0) as monto_dudoso,
       p.source_url, v.documento_tipo, v.documento_numero
from adjudicaciones a join compras p on p.id = a.publicacion_id left join proveedores v on v.id = a.proveedor_id
where p.fuente_lineas = 'pagina' and p.estado like 'adjudicada%'
union all
select 'archivo', a.id, a.publicacion_id, p.fecha, p.anio, p.tipo_procedimiento, p.numero,
       p.inciso, p.unidad_ejecutora, p.inciso_norm, p.unidad_norm, p.estado, p.objeto, p.original_id,
       a.item_nro, a.descripcion, a.cod_articulo, a.cantidad, a.unidad, a.precio_unitario,
       a.monto_sin_impuestos, null,
       coalesce(a.moneda, 'USD'), a.moneda is null, a.proveedor_id, v.nombre, v.rut, v.tipo_doc, v.posible_persona_fisica, v.en_rupe, p.cuadra,
       (coalesce(p.tipo_procedimiento, '') like 'Venta/Arrendamiento%' or coalesce(a.precio_unitario, 0) < 0),
       coalesce(abs(a.monto_sin_impuestos) >= case coalesce(a.moneda, 'USD') when 'UYU' then 3e9 when 'USD' then 1.5e8 when 'EUR' then 1.5e8 end, 0),
       p.source_url, v.documento_tipo, v.documento_numero
from ocds_adjudicaciones a join compras p on p.id = a.publicacion_id left join proveedores v on v.id = a.proveedor_id
where p.fuente_lineas = 'archivo' and p.estado like 'adjudicada%';

-- The yearly views leave the state's sales out and keep the doubtful lines, counted in lineas_dudosas.
-- total_con_impuestos is null unless every line has it.
drop view if exists v_proveedor_anual;
create view v_proveedor_anual as
select proveedor_id, rut, proveedor, posible_persona_fisica, anio, moneda,
       count(distinct publicacion_id) as publicaciones, count(*) as lineas, round(sum(monto_sin_impuestos), 2) as total_sin_impuestos,
       case when count(*) = count(monto_con_impuestos) then round(sum(monto_con_impuestos), 2) end as total_con_impuestos,
       sum(monto_dudoso) as lineas_dudosas, documento_tipo, documento_numero
from v_adjudicaciones where es_venta = 0 group by proveedor_id, rut, anio, moneda;

drop view if exists v_comprador_anual;
create view v_comprador_anual as
select inciso_norm, inciso, anio, moneda, count(distinct publicacion_id) as publicaciones,
       count(distinct proveedor_id) as proveedores, round(sum(monto_sin_impuestos), 2) as total_sin_impuestos,
       case when count(*) = count(monto_con_impuestos) then round(sum(monto_con_impuestos), 2) end as total_con_impuestos,
       sum(monto_dudoso) as lineas_dudosas
from v_adjudicaciones where es_venta = 0 group by inciso_norm, anio, moneda;

-- Top suppliers of a buyer, or the buyers of a supplier: filter by inciso_norm or by rut.
drop view if exists v_comprador_proveedor;
create view v_comprador_proveedor as
select inciso_norm, inciso, proveedor_id, rut, proveedor, posible_persona_fisica, anio, moneda,
       count(distinct publicacion_id) as publicaciones, round(sum(monto_sin_impuestos), 2) as total_sin_impuestos,
       case when count(*) = count(monto_con_impuestos) then round(sum(monto_con_impuestos), 2) end as total_con_impuestos,
       sum(monto_dudoso) as lineas_dudosas, documento_tipo, documento_numero
from v_adjudicaciones where es_venta = 0 group by inciso_norm, proveedor_id, rut, anio, moneda;

-- How much of what was awarded goes to RUTs of the register. The served copy has no RUT of possible natural persons: they are told by tipo_doc, so that
-- the figures are the same in both databases. Sales, money paid to the state (negative) and doubtful lines left out.
drop view if exists v_cobertura_rupe;
create view v_cobertura_rupe as
select anio, moneda, count(distinct case when rut is not null or (tipo_doc = 'RUT' and posible_persona_fisica = 1) then proveedor_id end) as ruts,
       count(distinct case when en_rupe = 1 then proveedor_id end) as ruts_en_rupe, round(sum(monto_sin_impuestos), 2) as total,
       round(sum(case when rut is not null or (tipo_doc = 'RUT' and posible_persona_fisica = 1) then monto_sin_impuestos end), 2) as total_con_rut,
       round(sum(case when en_rupe = 1 then monto_sin_impuestos end), 2) as total_en_rupe
from v_adjudicaciones where es_venta = 0 and monto_dudoso = 0 and monto_sin_impuestos > 0 group by anio, moneda;

-- What each source covers. Years with fuente = 'pagina' only lack the purchases without a call: do not compare their totals with other years.
drop view if exists v_cobertura_fuentes;
create view v_cobertura_fuentes as
select anio, clase, coalesce(fuente_lineas, fuente) as fuente, count(*) as publicaciones, min(fecha) as desde, max(fecha) as hasta
from compras group by 1, 2, 3;

drop view if exists v_publicaciones_estado;
create view v_publicaciones_estado as
select anio, clase, estado, count(*) as publicaciones from compras group by anio, clase, estado;
