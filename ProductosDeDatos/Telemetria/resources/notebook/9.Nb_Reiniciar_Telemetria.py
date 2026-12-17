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

if confirmar != "SI":
    dbutils.notebook.exit("Nada que hacer: pon confirmar = SI para reiniciar.")

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP CATALOG IDENTIFIER(:catalogo) CASCADE;
