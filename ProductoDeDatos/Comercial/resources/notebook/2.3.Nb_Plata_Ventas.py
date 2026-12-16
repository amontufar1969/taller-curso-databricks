# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Taller 1 · Notebook 2 — Capa Plata: limpieza de ventas
# MAGIC **Producto de datos:** Ventas · **Lee:** `comercial.bronce.ventas` · **Escribe:** `comercial.plata.ventas`
# MAGIC
# MAGIC **Prerrequisito:** haber ejecutado `1.Nb_Bronce_Comercial`.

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

from pyspark.sql import functions as F

df_bronce = spark.table(f"{catalogo}.bronce.ventas")

# COMMAND ----------

df_renombrado = (
    df_bronce
        .withColumnRenamed("venta_id", "VentaId")
        .withColumnRenamed("fecha_venta", "FechaVenta")
        .withColumnRenamed("cliente_id", "ClienteId")
        .withColumnRenamed("producto_id", "ProductoId")
        .withColumnRenamed("cantidad", "Cantidad")       
        .withColumnRenamed("_fecha_ingesta", "FechaInicio")
)

# COMMAND ----------

df_venta_sin_nulos = df_renombrado.filter(
    F.col("VentaId").isNotNull() & (F.col("VentaId") != "")
)

df_cliente_sin_nulos = df_venta_sin_nulos.filter(
    F.col("ClienteId").isNotNull() & (F.col("ClienteId") != "")
)

df_producto_sin_nulos = df_cliente_sin_nulos.filter(
    F.col("ProductoId").isNotNull() & (F.col("ProductoId") != "")
)

df_cantidad_mayor_cero = df_producto_nulos.filter(F.col("Cantidad") > 0)

df_paso_python = (
    df_cantidad_mayor_cero
        .withColumn("Nombre", F.initcap(F.trim("Nombre")))
        .withColumn("Categoria", F.initcap(F.trim("Categoria")))
        .withColumn("Precio", F.initcap(F.trim("Precio")))  
        .withColumn("FechaActualizacion", F.to_timestamp(F.col("FechaActualizacion"), "yyyy-MM-dd HH:mm:ss"))
        .withColumn("FechaInicio", F.to_timestamp(F.col("FechaInicio"), "yyyy-MM-dd HH:mm:ss"))      
)

df_paso_python.createOrReplaceTempView("vw_ventas_paso_python")
display(df_paso_python)
