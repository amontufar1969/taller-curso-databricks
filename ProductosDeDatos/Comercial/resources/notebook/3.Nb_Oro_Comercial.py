# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Taller 1 · Notebook 3 — Capa Oro: métricas comerciales
# MAGIC **Producto de datos:** Clientes, Productos y Ventas · **Lee:** `comercial.plata.ventas`,
# MAGIC `comercial.plata.clientes_scd2`, `comercial.plata.productos_scd2` · **Escribe:**
# MAGIC `comercial.oro.ventas_diarias`, `comercial.oro.ventas_por_ciudad`, `comercial.oro.ranking_productos`,
# MAGIC `comercial.oro.clientes_top`

# COMMAND ----------

# MAGIC %md
# MAGIC Definimos las variables necesarias en widgets

# COMMAND ----------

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
# MAGIC Ventas Diarias

# COMMAND ----------

spark.sql(
    "EXECUTE IMMEDIATE "
    "'CREATE OR REPLACE TABLE ' || :catalogo || '.oro.ventas_diarias "
    "COMMENT \\'Metricas de ventas por dia, con monto acumulado\\' "
    "AS "
    "WITH diario AS ( "
    "  SELECT "
    "    to_date(FechaVenta)              AS Fecha, "
    "    COUNT(*)                         AS Ventas, "
    "    SUM(Cantidad)                    AS Unidades, "
    "    SUM(Monto)                       AS Monto, "
    "    ROUND(SUM(Monto) / COUNT(*), 2)  AS TicketPromedio "
    "  FROM ' || :catalogo || '.plata.ventas "
    "  GROUP BY to_date(FechaVenta) "
    ") "
    "SELECT "
    "  Fecha, Ventas, Unidades, Monto, TicketPromedio, "
    "  SUM(Monto) OVER (ORDER BY Fecha) AS MontoAcumulado "
    "FROM diario "
    "ORDER BY Fecha;'",
    args={"catalogo": catalogo},
)

# COMMAND ----------

# MAGIC %md
# MAGIC Ventas por ciudad

# COMMAND ----------

spark.sql(
    "EXECUTE IMMEDIATE "
    "'CREATE OR REPLACE TABLE ' || :catalogo || '.oro.ventas_por_ciudad "
    "COMMENT \\'Monto de ventas por ciudad del cliente vigente a la fecha de la venta, y su participacion\\' "
    "AS "
    "WITH por_ciudad AS ( "
    "  SELECT Ciudad, COUNT(*) AS Ventas, SUM(Cantidad) AS Unidades, SUM(Monto) AS Monto "
    "  FROM ' || :catalogo || '.plata.ventas "
    "  GROUP BY Ciudad "
    ") "
    "SELECT "
    "  Ciudad, Ventas, Unidades, Monto, "
    "  ROUND(100 * Monto / SUM(Monto) OVER (), 2) AS ParticipacionPorcentual "
    "FROM por_ciudad "
    "ORDER BY Monto DESC;'",
    args={"catalogo": catalogo},
)

# COMMAND ----------

# MAGIC %md
# MAGIC Ranking Productos

# COMMAND ----------

spark.sql(
    "EXECUTE IMMEDIATE "
    "'CREATE OR REPLACE TABLE ' || :catalogo || '.oro.ranking_productos "
    "COMMENT \\'Unidades y monto vendido por producto, con su puesto en el ranking\\' "
    "AS "
    "WITH por_producto AS ( "
    "  SELECT "
    "    v.ProductoId, p.Nombre AS NombreProducto, "
    "    SUM(v.Cantidad) AS Unidades, SUM(v.Monto) AS Monto "
    "  FROM ' || :catalogo || '.plata.ventas v "
    "  JOIN ' || :catalogo || '.plata.productos_scd2 p ON v.ProductoId = p.ProductoId AND p.EsActual = true "
    "  GROUP BY v.ProductoId, p.Nombre "
    ") "
    "SELECT "
    "  ProductoId, NombreProducto, Unidades, Monto, "
    "  DENSE_RANK() OVER (ORDER BY Monto DESC) AS Puesto "
    "FROM por_producto "
    "ORDER BY Puesto;'",
    args={"catalogo": catalogo},
)

# COMMAND ----------

# MAGIC %md
# MAGIC Clientes Top

# COMMAND ----------

spark.sql(
    "EXECUTE IMMEDIATE "
    "'CREATE OR REPLACE TABLE ' || :catalogo || '.oro.clientes_top "
    "COMMENT \\'Compras y monto por cliente vigente, con su puesto dentro de su ciudad\\' "
    "AS "
    "WITH por_cliente AS ( "
    "  SELECT "
    "    v.ClienteId, c.Nombre AS NombreCliente, c.Ciudad, "
    "    COUNT(*) AS Compras, SUM(v.Monto) AS Monto "
    "  FROM ' || :catalogo || '.plata.ventas v "
    "  JOIN ' || :catalogo || '.plata.clientes_scd2 c ON v.ClienteId = c.ClienteId AND c.EsActual = true "
    "  GROUP BY v.ClienteId, c.Nombre, c.Ciudad "
    ") "
    "SELECT "
    "  ClienteId, NombreCliente, Ciudad, Compras, Monto, "
    "  ROW_NUMBER() OVER (PARTITION BY Ciudad ORDER BY Monto DESC) AS PuestoEnCiudad "
    "FROM por_cliente "
    "ORDER BY Ciudad, PuestoEnCiudad;'",
    args={"catalogo": catalogo},
)

print("Capa oro recalculada.")
