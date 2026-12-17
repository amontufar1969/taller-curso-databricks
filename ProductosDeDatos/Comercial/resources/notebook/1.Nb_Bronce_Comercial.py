# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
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

# MAGIC %sql
# MAGIC EXECUTE IMMEDIATE
# MAGIC   'COPY INTO '
# MAGIC   || :catalogo || '.bronce.clientes
# MAGIC    FROM (
# MAGIC      SELECT *,
# MAGIC             _metadata.file_name AS _archivo,
# MAGIC             current_timestamp() AS _fecha_ingesta
# MAGIC      FROM '
# MAGIC   || quote('/Volumes/' || :catalogo || '/landing/' || :landing_archivos || '/' || :landing_clientes || '/') ||
# MAGIC   '
# MAGIC    )
# MAGIC    FILEFORMAT = CSV
# MAGIC    PATTERN = \'clientes_*.csv\'
# MAGIC    FORMAT_OPTIONS (\'header\' = \'true\')';

# COMMAND ----------

df_copy_clientes = _sqldf

# COMMAND ----------

# MAGIC %md
# MAGIC Carga Productos

# COMMAND ----------

# MAGIC %sql
# MAGIC EXECUTE IMMEDIATE
# MAGIC   'COPY INTO '
# MAGIC   || :catalogo || '.bronce.productos
# MAGIC    FROM (
# MAGIC      SELECT *,
# MAGIC             _metadata.file_name AS _archivo,
# MAGIC             current_timestamp() AS _fecha_ingesta
# MAGIC      FROM '
# MAGIC   || quote('/Volumes/' || :catalogo || '/landing/' || :landing_archivos || '/' || :landing_productos || '/') ||
# MAGIC   '
# MAGIC    )
# MAGIC    FILEFORMAT = CSV
# MAGIC    PATTERN = \'productos_*.csv\'
# MAGIC    FORMAT_OPTIONS (\'header\' = \'true\',\'mergeSchema\' = \'true\')
# MAGIC    COPY_OPTIONS (\'mergeSchema\' = \'true\')';

# COMMAND ----------

df_copy_productos = _sqldf

# COMMAND ----------

# MAGIC %md
# MAGIC Carga Ventas

# COMMAND ----------

# MAGIC %sql
# MAGIC EXECUTE IMMEDIATE
# MAGIC   'COPY INTO '
# MAGIC   || :catalogo || '.bronce.ventas
# MAGIC    FROM (
# MAGIC      SELECT *,
# MAGIC             _metadata.file_name AS _archivo,
# MAGIC             current_timestamp() AS _fecha_ingesta
# MAGIC      FROM '
# MAGIC   || quote('/Volumes/' || :catalogo || '/landing/' || :landing_archivos || '/' || :landing_ventas || '/') ||
# MAGIC   '
# MAGIC    )
# MAGIC    FILEFORMAT = CSV
# MAGIC    PATTERN = \'ventas_*.csv\'
# MAGIC    FORMAT_OPTIONS (\'header\' = \'true\')';
# MAGIC

# COMMAND ----------

df_copy_ventas = _sqldf

# COMMAND ----------

# MAGIC %md
# MAGIC Publicamos cuántos archivos se cargaron, para que el Job decida con una tarea If/else si corre plata y oro

# COMMAND ----------

archivos_cargados = (
    df_copy_clientes.first()["num_affected_rows"]
    + df_copy_productos.first()["num_affected_rows"]
    + df_copy_ventas.first()["num_affected_rows"]
)

dbutils.jobs.taskValues.set(key="archivos_cargados", value=archivos_cargados)

print(f"Archivos cargados en esta ejecucion: {archivos_cargados}")
