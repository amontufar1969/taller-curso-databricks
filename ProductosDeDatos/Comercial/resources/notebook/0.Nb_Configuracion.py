# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # Taller 1 · Notebook 0 — Configuración: fuente externa y lakehouse
# MAGIC **Producto de datos:** Clientes, Productos y Ventas
# MAGIC
# MAGIC Este notebook crea los **contenedores** del taller. Se ejecuta **una sola vez** (si lo vuelves a ejecutar no pasa nada:
# MAGIC todo usa `IF NOT EXISTS`).
# MAGIC
# MAGIC El escenario: un **sistema externo** (el CRM de la empresa) nos deja un archivo de clientes, un archivo de productos y un archivo de ventas. En este Notebook vamos a crear las tablas necesarias para consumir los datos desde un Job.
# MAGIC
# MAGIC Definiremos los esquemas en donde llegarán los archivos del CRM y en donde crearemos los catálogos.
# MAGIC
# MAGIC Los nombres de tablas y volúmenes requeridos serán definidos por medio de widgets.

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC Definimos las variables necesarias en widgets

# COMMAND ----------

from pyspark.sql import functions as F

dbutils.widgets.text("landing_ventas",    "ventas",    "Landing de archivos de ventas")
dbutils.widgets.text("landing_clientes",  "clientes",  "Landing de archivo de clientes")
dbutils.widgets.text("landing_productos", "productos", "Landing de archivo de productos")
dbutils.widgets.text("landing_archivos",  "archivos",  "Landing de inicial de archivos")
dbutils.widgets.text("catalogo",          "comercial", "Nombre del catalogo")

landing_ventas    = dbutils.widgets.get("landing_ventas").strip()
landing_clientes  = dbutils.widgets.get("landing_clientes").strip()
landing_productos = dbutils.widgets.get("landing_productos").strip()
landing_archivos  = dbutils.widgets.get("landing_archivos").strip()
catalogo          = dbutils.widgets.get("catalogo").strip()

# COMMAND ----------

# MAGIC %md
# MAGIC Creamos esquemas

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalogo} COMMENT 'Catalogo Comercial'")
spark.sql(f"CREATE SCHEMA  IF NOT EXISTS {catalogo}.landing COMMENT 'Esquema para archivos externos'")
spark.sql(f"CREATE SCHEMA  IF NOT EXISTS {catalogo}.bronce COMMENT 'Esquema para tablas bronce'")
spark.sql(f"CREATE SCHEMA  IF NOT EXISTS {catalogo}.plata COMMENT 'Esquema para tablas plata'")
spark.sql(f"CREATE SCHEMA  IF NOT EXISTS {catalogo}.oro COMMENT 'Esquema para tablas oro'")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalogo}.landing.{landing_archivos} COMMENT 'Volumen archivos'")

dbutils.fs.mkdirs(f"/Volumes/{catalogo}/landing/{landing_archivos}/{landing_ventas}")
dbutils.fs.mkdirs(f"/Volumes/{catalogo}/landing/{landing_archivos}/{landing_clientes}")
dbutils.fs.mkdirs(f"/Volumes/{catalogo}/landing/{landing_archivos}/{landing_productos}")

# COMMAND ----------

# MAGIC %md
# MAGIC Creación de tablas Bronce

# COMMAND ----------

%sql
CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalogo || '.bronce.clientes') (cliente_id STRING, nombre STRING, email STRING, ciudad STRING, segmento STRING, fecha_actualizacion TIMESTAMP, _archivo STRING, _fecha_ingesta TIMESTAMP);

CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalogo || '.bronce.productos') (producto_id STRING, nombre STRING, categoria STRING, precio DECIMAL(12,2), marca STRING,fecha_actualizacion TIMESTAMP, _archivo STRING, _fecha_ingesta TIMESTAMP);

CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalogo || '.bronce.ventas') (venta_id STRING, fecha_venta TIMESTAMP, cliente_id STRING, producto_id STRING, cantidad INT, _archivo STRING, _fecha_ingesta TIMESTAMP);

# COMMAND ----------

# MAGIC %md
# MAGIC Creación tablas Plata

# COMMAND ----------

%sql
CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalogo || '.plata.clientes_scd2') (
  ClienteId          STRING COMMENT 'Identificador del cliente',
  Nombre             STRING COMMENT 'Nombre del cliente',
  Email              STRING COMMENT 'Correo electrónico del cliente',
  Ciudad             STRING COMMENT 'Ciudad de residencia del cliente',
  Segmento           STRING COMMENT 'Segmento al que pertenece el cliente',
  FechaActualizacion TIMESTAMP COMMENT 'Fecha de actualización',
  FechaInicio        TIMESTAMP COMMENT 'Fecha de inicio del registro',
  FechaFin           TIMESTAMP COMMENT 'Fecha inicio siguiente versión',
  EsActual           BOOLEAN COMMENT 'Indica si es la versión actual'
)
CLUSTER BY AUTO
COMMENT 'Catálogo de clientes';

# COMMAND ----------

%sql
CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalogo || '.plata.productos_scd2') (
  ProductoId  STRING       COMMENT 'Identificador del producto',
  Nombre      STRING       COMMENT 'Nombre del producto',
  Categoria   STRING       COMMENT 'Categoría del producto',
  Precio      DECIMAL(12,2) COMMENT 'Precio del producto',
  Marca       STRING       COMMENT 'Marca del producto',
  FechaActualizacion TIMESTAMP COMMENT 'Fecha de actualización del producto',
  FechaInicio  TIMESTAMP COMMENT 'Fecha de inicio del registro',
  FechaFin TIMESTAMP COMMENT 'Fecha inicio siguiente versión',
  EsActual BOOLEAN COMMENT 'Indica si es la versión actual'
)
CLUSTER BY AUTO
COMMENT 'Catálogo de productos';

# COMMAND ----------

%sql
CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalogo || '.plata.ventas') (
  VentaId     STRING       COMMENT 'Identificador de la venta',
  ClienteId   STRING       COMMENT 'Identificador del cliente',
  ProductoId  STRING       COMMENT 'Identificador del producto',
  FechaVenta  TIMESTAMP COMMENT 'Fecha de la venta',
  Cantidad    INTEGER      COMMENT 'Cantidad vendida',
  PrecioUnitario DECIMAL(10,2) COMMENT 'Precio del producto vigente en la fecha de la venta',
  Monto          DECIMAL(10,2) COMMENT 'Cantidad * PrecioUnitario',
  Ciudad         STRING        COMMENT 'Ciudad del cliente vigente en la fecha de la venta',
  Segmento       STRING        COMMENT 'Segmento del cliente vigente en la fecha de la venta'
)
CLUSTER BY AUTO
COMMENT 'Ventas';

