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
  monto           real,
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

create virtual table if not exists publicaciones_fts using fts5(
  objeto, items, comprador, tokenize = 'unicode61 remove_diacritics 2'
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
-- One row per award line, with its publication and the supplier's canonical name.
-- es_venta = 1: the state sells or lets (auctions, land): that money is income, printed as a negative amount.
-- monto_dudoso = 1: a single line of UYU 3,000 million or more (75 million USD / EUR): implausible, to be checked
-- against the attached resolution. The largest plausible line of 2024-2026 is UYU 1,858 million.
drop view if exists v_adjudicaciones;
create view v_adjudicaciones as
select a.id as adjudicacion_id, a.publicacion_id, p.fecha_publicacion as fecha, p.anio, p.tipo_procedimiento, p.numero,
       p.inciso, p.unidad_ejecutora, p.inciso_norm, p.unidad_norm, p.estado, p.objeto,
       a.item_nro, a.descripcion, a.cod_articulo, a.cantidad, a.unidad, a.precio_unitario, a.monto_total as monto, a.moneda,
       a.proveedor_id, v.nombre as proveedor, v.rut, v.tipo_doc, v.posible_persona_fisica, v.en_rupe, p.cuadra,
       coalesce(p.tipo_procedimiento like 'Venta/Arrendamiento%', 0) as es_venta,
       coalesce(abs(a.monto_total) >= case a.moneda when 'UYU' then 3e9 when 'USD' then 7.5e7 when 'EUR' then 7.5e7 end, 0) as monto_dudoso,
       p.source_url
from adjudicaciones a
join publicaciones p on p.id = a.publicacion_id
left join proveedores v on v.id = a.proveedor_id;

-- The yearly views leave the state's sales out and keep the doubtful lines, counted in lineas_dudosas.
drop view if exists v_proveedor_anual;
create view v_proveedor_anual as
select proveedor_id, rut, proveedor, posible_persona_fisica, anio, moneda,
       count(distinct publicacion_id) as publicaciones, count(*) as lineas, round(sum(monto), 2) as total, sum(monto_dudoso) as lineas_dudosas
from v_adjudicaciones where es_venta = 0 group by proveedor_id, anio, moneda;

drop view if exists v_comprador_anual;
create view v_comprador_anual as
select inciso_norm, inciso, anio, moneda, count(distinct publicacion_id) as publicaciones,
       count(distinct proveedor_id) as proveedores, round(sum(monto), 2) as total, sum(monto_dudoso) as lineas_dudosas
from v_adjudicaciones where es_venta = 0 group by inciso_norm, anio, moneda;

-- Top suppliers of a buyer, or the buyers of a supplier: filter by inciso_norm or by rut.
drop view if exists v_comprador_proveedor;
create view v_comprador_proveedor as
select inciso_norm, inciso, proveedor_id, rut, proveedor, posible_persona_fisica, anio, moneda,
       count(distinct publicacion_id) as publicaciones, round(sum(monto), 2) as total, sum(monto_dudoso) as lineas_dudosas
from v_adjudicaciones where es_venta = 0 group by inciso_norm, proveedor_id, anio, moneda;

-- How much of what was awarded goes to RUTs of the register. Sales, money paid to the state (negative) and doubtful lines left out.
drop view if exists v_cobertura_rupe;
create view v_cobertura_rupe as
select anio, moneda, count(distinct rut) as ruts, count(distinct case when en_rupe = 1 then rut end) as ruts_en_rupe,
       round(sum(monto), 2) as total, round(sum(case when rut is not null then monto end), 2) as total_con_rut,
       round(sum(case when en_rupe = 1 then monto end), 2) as total_en_rupe
from v_adjudicaciones where es_venta = 0 and monto_dudoso = 0 and monto > 0 group by anio, moneda;

drop view if exists v_publicaciones_estado;
create view v_publicaciones_estado as
select anio, clase, estado, count(*) as publicaciones from publicaciones group by anio, clase, estado;
