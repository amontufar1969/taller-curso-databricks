# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Taller 1 · Notebook 3 — Capa Oro: métricas de telemetría
# MAGIC **Producto de datos:** Telemetría · **Lee:** `telemetria.plata.lecturas` · **Escribe:**
# MAGIC `telemetria.oro.ultima_lectura_dispositivo`, `telemetria.oro.tendencia_lecturas`,
# MAGIC `telemetria.oro.resumen_10_minutos`

# COMMAND ----------

# MAGIC %md
# MAGIC Definimos las variables necesarias en widgets

# COMMAND ----------

dbutils.widgets.text("catalogo", "telemetria", "Nombre del catalogo")

catalogo = dbutils.widgets.get("catalogo").strip()

# COMMAND ----------

# MAGIC %md
# MAGIC Última lectura por sensor

# COMMAND ----------

spark.sql(
    "EXECUTE IMMEDIATE "
    "'CREATE OR REPLACE TABLE ' || :catalogo || '.oro.ultima_lectura_dispositivo "
    "COMMENT \\'Ultima lectura de cada sensor\\' "
    "AS "
    "SELECT DispositivoId, LecturaId, FechaLectura, Temperatura, Humedad, EstadoTermico "
    "FROM ' || :catalogo || '.plata.lecturas "
    "QUALIFY ROW_NUMBER() OVER (PARTITION BY DispositivoId ORDER BY FechaLectura DESC) = 1;'",
    args={"catalogo": catalogo},
)

# COMMAND ----------

# MAGIC %md
# MAGIC Tendencia de lecturas

# COMMAND ----------

spark.sql(
    "EXECUTE IMMEDIATE "
    "'CREATE OR REPLACE TABLE ' || :catalogo || '.oro.tendencia_lecturas "
    "COMMENT \\'Por lectura: temperatura anterior, cambio y media movil de las ultimas 4 lecturas del mismo sensor\\' "
    "AS "
    "SELECT "
    "  DispositivoId, LecturaId, FechaLectura, Temperatura, "
    "  LAG(Temperatura) OVER (PARTITION BY DispositivoId ORDER BY FechaLectura) AS TemperaturaAnterior, "
    "  Temperatura - LAG(Temperatura) OVER (PARTITION BY DispositivoId ORDER BY FechaLectura) AS CambioTemperatura, "
    "  AVG(Temperatura) OVER (PARTITION BY DispositivoId ORDER BY FechaLectura "
    "    ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS MediaMovil4 "
    "FROM ' || :catalogo || '.plata.lecturas "
    "ORDER BY DispositivoId, FechaLectura;'",
    args={"catalogo": catalogo},
)

# COMMAND ----------

# MAGIC %md
# MAGIC Resumen por bloques de 10 minutos

# COMMAND ----------

spark.sql(
    "EXECUTE IMMEDIATE "
    "'CREATE OR REPLACE TABLE ' || :catalogo || '.oro.resumen_10_minutos "
    "COMMENT \\'Resumen por sensor y bloque de 10 minutos: lecturas, temperatura promedio, maxima y lecturas en alerta\\' "
    "AS "
    "SELECT "
    "  DispositivoId, "
    "  window(FechaLectura, \\'10 minutes\\').start AS BloqueInicio, "
    "  window(FechaLectura, \\'10 minutes\\').end   AS BloqueFin, "
    "  COUNT(*)                   AS Lecturas, "
    "  ROUND(AVG(Temperatura), 2) AS TemperaturaPromedio, "
    "  MAX(Temperatura)           AS TemperaturaMaxima, "
    "  SUM(CASE WHEN EstadoTermico = \\'Alerta\\' THEN 1 ELSE 0 END) AS LecturasEnAlerta "
    "FROM ' || :catalogo || '.plata.lecturas "
    "GROUP BY DispositivoId, window(FechaLectura, \\'10 minutes\\') "
    "ORDER BY DispositivoId, BloqueInicio;'",
    args={"catalogo": catalogo},
)

print("Capa oro de Telemetria recalculada.")
