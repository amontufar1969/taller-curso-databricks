# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Taller 1 · Notebook 2 — Capa Plata: limpieza de lecturas
# MAGIC **Producto de datos:** Telemetría · **Lee:** `telemetria.bronce.lecturas` (como stream) ·
# MAGIC **Escribe:** `telemetria.plata.lecturas`
# MAGIC
# MAGIC **Prerrequisito:** haber ejecutado `1.Nb_Bronce_Telemetria`.

# COMMAND ----------

# MAGIC %md
# MAGIC Definimos las variables necesarias en widgets

# COMMAND ----------

dbutils.widgets.text("catalogo", "telemetria", "Nombre del catalogo")

catalogo = dbutils.widgets.get("catalogo").strip()

# COMMAND ----------

# MAGIC %md
# MAGIC Función que se aplica a cada micro-batch: limpieza, filtro de rango, deduplicado y MERGE

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window


def procesar_lote(df_lote, id_lote):
    df_renombrado = (
        df_lote
            .withColumnRenamed("lectura_id", "LecturaId")
            .withColumn("DispositivoId", F.lower(F.trim(F.col("dispositivo_id"))))
            .withColumn("FechaLectura", F.to_timestamp(F.col("fecha_lectura"), "yyyy-MM-dd HH:mm:ss"))
            .withColumn("Temperatura", F.col("temperatura").cast("double"))
            .withColumn("Humedad", F.col("humedad").cast("double"))
    )

    df_en_rango = df_renombrado.filter(
        F.col("Temperatura").isNotNull() & F.col("Temperatura").between(-40, 80)
    )

    df_paso_python = df_en_rango.withColumn(
        "EstadoTermico",
        F.when(F.col("Temperatura") > 30, F.lit("Alerta")).otherwise(F.lit("Normal")),
    )

    ventana_lote = Window.partitionBy("LecturaId").orderBy(F.col("FechaLectura").desc())

    df_duplicado = (
        df_paso_python
            .withColumn("_rn", F.row_number().over(ventana_lote))
            .where(F.col("_rn") == 1)
            .drop("_rn")
            .select("LecturaId", "DispositivoId", "FechaLectura", "Temperatura", "Humedad", "EstadoTermico")
    )

    df_duplicado.createOrReplaceTempView("vw_lecturas_paso_python")

    spark.sql(
        "EXECUTE IMMEDIATE "
        "'MERGE INTO ' || :catalogo || '.plata.lecturas AS p "
        "USING vw_lecturas_paso_python AS s "
        "ON p.LecturaId = s.LecturaId "
        "WHEN NOT MATCHED THEN "
        "  INSERT (LecturaId, DispositivoId, FechaLectura, Temperatura, Humedad, EstadoTermico) "
        "  VALUES (s.LecturaId, s.DispositivoId, s.FechaLectura, s.Temperatura, s.Humedad, s.EstadoTermico);'",
        args={"catalogo": catalogo},
    )

    print(f"Lote {id_lote}: {df_duplicado.count()} lecturas limpias procesadas.")

# COMMAND ----------

# MAGIC %md
# MAGIC Lee bronce.lecturas como stream y aplica procesar_lote a cada micro-batch

# COMMAND ----------

(
    spark.readStream.table(f"{catalogo}.bronce.lecturas")
        .writeStream
        .foreachBatch(procesar_lote)
        .option("checkpointLocation", f"/Volumes/{catalogo}/bronce/checkpoints/plata_lecturas")
        .trigger(availableNow=True)
        .start()
        .awaitTermination()
)

print("plata.lecturas actualizado.")
