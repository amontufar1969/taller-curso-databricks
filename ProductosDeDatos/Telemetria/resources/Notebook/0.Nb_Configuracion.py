# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Taller 1 · Notebook 0 — Configuración: Telemetría
# MAGIC **Producto de datos:** Telemetría (real time)
# MAGIC
# MAGIC Este notebook crea los **contenedores** del producto Telemetría. Se ejecuta **una sola vez** (si lo
# MAGIC vuelves a ejecutar no pasa nada: todo usa `IF NOT EXISTS`).
# MAGIC
# MAGIC `bronce.lecturas` no se crea aquí: la crea `1.Nb_Bronce_Telemetria` la primera vez que escribe.
# MAGIC `plata.lecturas` sí se crea aquí, con su esquema en PascalCase y `COMMENT`.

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
# MAGIC Creamos esquemas

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalogo} COMMENT 'Catalogo Telemetria'")
spark.sql(f"CREATE SCHEMA  IF NOT EXISTS {catalogo}.landing COMMENT 'Esquema para archivos externos'")
spark.sql(f"CREATE SCHEMA  IF NOT EXISTS {catalogo}.bronce  COMMENT 'Esquema para tablas bronce'")
spark.sql(f"CREATE SCHEMA  IF NOT EXISTS {catalogo}.plata   COMMENT 'Esquema para tablas plata'")
spark.sql(f"CREATE SCHEMA  IF NOT EXISTS {catalogo}.oro     COMMENT 'Esquema para tablas oro'")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalogo}.landing.{landing_eventos} COMMENT 'Volumen de llegada de archivos'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalogo}.bronce.checkpoints COMMENT 'Volumen de checkpoints de streaming'")

# COMMAND ----------

# MAGIC %md
# MAGIC Creación tabla Plata

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalogo || '.plata.lecturas') (
# MAGIC   LecturaId     STRING    COMMENT 'Identificador de la lectura',
# MAGIC   DispositivoId STRING    COMMENT 'Identificador del sensor, en minuscula y sin espacios',
# MAGIC   FechaLectura  TIMESTAMP COMMENT 'Fecha y hora de la lectura',
# MAGIC   Temperatura   DOUBLE    COMMENT 'Temperatura en grados Celsius',
# MAGIC   Humedad       DOUBLE    COMMENT 'Humedad relativa',
# MAGIC   EstadoTermico STRING    COMMENT 'Alerta si Temperatura > 30, si no Normal'
# MAGIC )
# MAGIC CLUSTER BY AUTO
# MAGIC COMMENT 'Lecturas de sensores, limpias y sin duplicados';
