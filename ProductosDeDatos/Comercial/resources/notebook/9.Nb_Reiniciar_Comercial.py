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

# MAGIC %md
# MAGIC Comprobaciones

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT 'bronce.clientes (filas)'                              AS Metrica, CAST(COUNT(*) AS STRING) AS Valor FROM comercial.bronce.clientes
# MAGIC UNION ALL
# MAGIC SELECT 'bronce.productos (filas)',                                        CAST(COUNT(*) AS STRING) FROM comercial.bronce.productos
# MAGIC UNION ALL
# MAGIC SELECT 'bronce.ventas (filas)',                                           CAST(COUNT(*) AS STRING) FROM comercial.bronce.ventas
# MAGIC UNION ALL
# MAGIC SELECT 'plata.clientes_scd2 (versiones totales)',                        CAST(COUNT(*) AS STRING) FROM comercial.plata.clientes_scd2
# MAGIC UNION ALL
# MAGIC SELECT 'plata.clientes_scd2 (vigentes)',                                 CAST(COUNT(*) AS STRING) FROM comercial.plata.clientes_scd2 WHERE EsActual = true
# MAGIC UNION ALL
# MAGIC SELECT 'bronce.clientes (descartadas, sin cliente_id)',                  CAST(COUNT(*) AS STRING) FROM comercial.bronce.clientes WHERE cliente_id IS NULL OR trim(cliente_id) = ''
# MAGIC UNION ALL
# MAGIC SELECT 'plata.productos_scd2 (versiones totales)',                       CAST(COUNT(*) AS STRING) FROM comercial.plata.productos_scd2
# MAGIC UNION ALL
# MAGIC SELECT 'plata.productos_scd2 (vigentes)',                                CAST(COUNT(*) AS STRING) FROM comercial.plata.productos_scd2 WHERE EsActual = true
# MAGIC UNION ALL
# MAGIC SELECT 'bronce.productos (descartadas, precio<=0)',                      CAST(COUNT(*) AS STRING) FROM comercial.bronce.productos WHERE precio IS NULL OR precio <= 0
# MAGIC UNION ALL
# MAGIC SELECT 'plata.ventas (filas)',                                           CAST(COUNT(*) AS STRING) FROM comercial.plata.ventas
# MAGIC UNION ALL
# MAGIC SELECT 'plata.ventas (monto total)',                                     CAST(SUM(Monto) AS STRING) FROM comercial.plata.ventas
# MAGIC UNION ALL
# MAGIC SELECT 'oro.ventas_diarias (filas)',                                     CAST(COUNT(*) AS STRING) FROM comercial.oro.ventas_diarias
# MAGIC UNION ALL
# MAGIC SELECT 'oro.ventas_por_ciudad (ciudad top)',                             (SELECT Ciudad FROM comercial.oro.ventas_por_ciudad ORDER BY Monto DESC LIMIT 1)
# MAGIC ORDER BY Metrica;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT NombreProducto, Monto, Puesto
# MAGIC FROM comercial.oro.ranking_productos
# MAGIC ORDER BY Puesto
# MAGIC LIMIT 3;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM comercial.oro.ventas_diarias
# MAGIC ORDER BY Fecha;

# COMMAND ----------

if confirmar != "SI":
    dbutils.notebook.exit("Nada que hacer: pon confirmar = SI para reiniciar.")

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP CATALOG IDENTIFIER(:catalogo) CASCADE;
