# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Taller 1 · Notebook 9 — Reiniciar: Telemetría
# MAGIC **Producto de datos:** Telemetría
# MAGIC
# MAGIC Borra el catálogo completo (tablas, volúmenes y checkpoints) para poder volver a correr el taller
# MAGIC desde cero. Solo actúa si `confirmar = SI`, como salvaguarda contra una ejecución accidental.

# COMMAND ----------

# MAGIC %md
# MAGIC Definimos las variables necesarias en widgets

# COMMAND ----------

dbutils.widgets.text("catalogo", "telemetria", "Nombre del catalogo")
dbutils.widgets.dropdown("confirmar", "NO", ["SI", "NO"], "Confirmar borrado")

catalogo  = dbutils.widgets.get("catalogo").strip()
confirmar = dbutils.widgets.get("confirmar").strip()

# COMMAND ----------

# MAGIC %md
# MAGIC Validaciones

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'bronce.lecturas (filas)' AS Metrica, CAST(COUNT(*) AS STRING) AS Valor FROM telemetria.bronce.lecturas
# MAGIC UNION ALL
# MAGIC SELECT 'plata.lecturas (filas)',                      CAST(COUNT(*) AS STRING) FROM telemetria.plata.lecturas
# MAGIC UNION ALL
# MAGIC SELECT 'plata.lecturas (descartadas, bronce - plata)', CAST((SELECT COUNT(*) FROM telemetria.bronce.lecturas) - (SELECT COUNT(*) FROM telemetria.plata.lecturas) AS STRING)
# MAGIC UNION ALL
# MAGIC SELECT 'plata.lecturas en Alerta (Temperatura > 30)',  CAST(COUNT(*) AS STRING) FROM telemetria.plata.lecturas WHERE EstadoTermico = 'Alerta'
# MAGIC UNION ALL
# MAGIC SELECT 'oro.ultima_lectura_dispositivo (filas)',       CAST(COUNT(*) AS STRING) FROM telemetria.oro.ultima_lectura_dispositivo
# MAGIC ORDER BY Metrica;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT DispositivoId, COUNT(*) AS Lecturas
# MAGIC FROM telemetria.plata.lecturas
# MAGIC GROUP BY DispositivoId
# MAGIC ORDER BY DispositivoId;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM telemetria.oro.ultima_lectura_dispositivo
# MAGIC ORDER BY DispositivoId;

# COMMAND ----------

if confirmar != "SI":
    dbutils.notebook.exit("Nada que hacer: pon confirmar = SI para reiniciar.")

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP CATALOG IDENTIFIER(:catalogo) CASCADE;
