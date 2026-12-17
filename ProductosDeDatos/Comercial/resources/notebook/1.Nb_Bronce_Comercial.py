# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # Taller 1 · Notebook 1 — Capa Bronce: ingesta de clientes, productos y ventas
# MAGIC **Producto de datos:** Clientes, Productos y Ventas · **Lee:** `/Volumes/{catalogo}/landing/{landing_archivos}/` · **Escribe:** `{catalogo}.bronce.clientes, productos, ventas`
# MAGIC
# MAGIC **Prerrequisito:** haber ejecutado `0.Nb_Configuracion` y subido los archivos correspondientes por carpeta al volumen.

# COMMAND ----------

# MAGIC %md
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
# MAGIC Carga de clientes

# COMMAND ----------

%sql
EXECUTE IMMEDIATE
  'COPY INTO '
  || :catalogo || '.bronce.clientes
   FROM (
     SELECT cliente_id, nombre, email, ciudad, segmento,
            CAST(fecha_actualizacion AS TIMESTAMP) AS fecha_actualizacion,
            _metadata.file_name AS _archivo,
            current_timestamp() AS _fecha_ingesta
     FROM '
  || quote('/Volumes/' || :catalogo || '/landing/' || :landing_archivos || '/' || :landing_clientes || '/') ||
  '
   )
   FILEFORMAT = CSV
   PATTERN = \'clientes_*.csv\'
   FORMAT_OPTIONS (\'header\' = \'true\')';

# COMMAND ----------

# MAGIC %md
# MAGIC Carga Productos

# COMMAND ----------

%sql
EXECUTE IMMEDIATE
  'COPY INTO '
  || :catalogo || '.bronce.productos
   FROM (
     SELECT producto_id, nombre, categoria, 
            CAST(precio AS DECIMAL(12,2)) AS precio,
            marca,
            CAST(fecha_actualizacion AS TIMESTAMP) AS fecha_actualizacion,
            _metadata.file_name AS _archivo,
            current_timestamp() AS _fecha_ingesta
     FROM '
  || quote('/Volumes/' || :catalogo || '/landing/' || :landing_archivos || '/' || :landing_productos || '/') ||
  '
   )
   FILEFORMAT = CSV
   PATTERN = \'productos_*.csv\'
   FORMAT_OPTIONS (\'header\' = \'true\',\'mergeSchema\' = \'true\')
   COPY_OPTIONS (\'mergeSchema\' = \'true\')';

# COMMAND ----------

# MAGIC %md
# MAGIC Carga Ventas

# COMMAND ----------

%sql
EXECUTE IMMEDIATE
  'COPY INTO '
  || :catalogo || '.bronce.ventas
   FROM (
     SELECT venta_id, CAST(fecha_venta AS TIMESTAMP) AS fecha_venta,
            cliente_id, producto_id,
            CAST(cantidad AS INT) AS cantidad,
            _metadata.file_name AS _archivo,
            current_timestamp() AS _fecha_ingesta
     FROM '
  || quote('/Volumes/' || :catalogo || '/landing/' || :landing_archivos || '/' || :landing_ventas || '/') ||
  '
   )
   FILEFORMAT = CSV
   PATTERN = \'ventas_*.csv\'
   FORMAT_OPTIONS (\'header\' = \'true\')';

