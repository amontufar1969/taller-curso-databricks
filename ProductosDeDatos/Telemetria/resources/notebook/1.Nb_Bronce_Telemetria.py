# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Taller 1 · Notebook 1 — Capa Bronce: telemetría
# MAGIC **Producto de datos:** Telemetría · **Lee:** `/Volumes/{catalogo}/landing/{landing_eventos}/` ·
# MAGIC **Escribe:** `{catalogo}.bronce.lecturas`
# MAGIC
# MAGIC **Prerrequisito:** haber ejecutado `0.Nb_Configuracion`.
# MAGIC
# MAGIC A diferencia de Comercial (`COPY INTO`), aquí usamos Structured Streaming con `readStream` sobre
# MAGIC el volumen: `trigger(availableNow=True)` procesa los archivos nuevos y termina, y el checkpoint
# MAGIC asegura que cada archivo entra una sola vez.

# COMMAND ----------

# MAGIC %md
# MAGIC Definimos las variables necesarias en widgets

# COMMAND ----------

dbutils.widgets.text("landing_eventos", "eventos",    "Landing de archivos de telemetria")
dbutils.widgets.text("catalogo",        "telemetria", "Nombre del catalogo")

landing_eventos = dbutils.widgets.get("landing_eventos").strip()
catalogo        = dbutils.widgets.get("catalogo").strip()

# COMMAND ----------

# MAGIC %md
# MAGIC Definimos el esquema de lectura

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

lecturas_schema = StructType([
    StructField("lectura_id",     StringType(), nullable=True),
    StructField("dispositivo_id", StringType(), nullable=True),
    StructField("fecha_lectura",  StringType(), nullable=True),
    StructField("temperatura",    StringType(), nullable=True),
    StructField("humedad",        StringType(), nullable=True),
])

# COMMAND ----------

# MAGIC %md
# MAGIC Carga de lecturas

# COMMAND ----------

(
    spark.readStream.format("csv")
        .option("header", "true")
        .schema(lecturas_schema)
        .load(f"/Volumes/{catalogo}/landing/{landing_eventos}/")
        .withColumn("_archivo", F.col("_metadata.file_name"))
        .withColumn("_fecha_ingesta", F.current_timestamp())
        .writeStream
        .option("checkpointLocation", f"/Volumes/{catalogo}/bronce/checkpoints/bronce_lecturas")
        .trigger(availableNow=True)
        .toTable(f"{catalogo}.bronce.lecturas")
        .awaitTermination()
)

print("bronce.lecturas actualizado.")
