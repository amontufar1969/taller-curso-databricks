# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Taller 1 · Notebook 9 — Reiniciar: Comercial
# MAGIC **Producto de datos:** Clientes, Productos y Ventas
# MAGIC
# MAGIC Borra tablas para poder volver a correr el taller desde cero (por ejemplo, para repetir la carga de
# MAGIC los 10 días). Solo actúa si `confirmar = SI`, como salvaguarda contra una ejecución accidental.

# COMMAND ----------

# MAGIC %md
# MAGIC Definimos las variables necesarias en widgets

# COMMAND ----------

dbutils.widgets.text("catalogo", "comercial", "Nombre del catalogo")
dbutils.widgets.dropdown("confirmar", "NO", ["SI", "NO"], "Confirmar borrado")

catalogo  = dbutils.widgets.get("catalogo").strip()
confirmar = dbutils.widgets.get("confirmar").strip()

# COMMAND ----------

if confirmar != "SI":
    dbutils.notebook.exit("Nada que hacer: pon confirmar = SI para reiniciar.")

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP CATALOG IDENTIFIER(:catalogo) CASCADE;
