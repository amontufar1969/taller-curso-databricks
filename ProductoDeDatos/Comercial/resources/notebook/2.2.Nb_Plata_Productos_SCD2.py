# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Taller 1 · Notebook 2 — Capa Plata: limpieza de productos
# MAGIC **Producto de datos:** Productos · **Lee:** `comercial.bronce.productos` · **Escribe:** `comercial.plata.productos_scd2`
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

df_bronce = spark.table(f"{catalogo}.bronce.productos")

# COMMAND ----------

df_renombrado = (
    df_bronce
        .withColumnRenamed("producto_id", "ProductoId")
        .withColumnRenamed("nombre", "Nombre")
        .withColumnRenamed("categoria", "Categoria")
        .withColumnRenamed("precio", "Precio")
        .withColumnRenamed("fecha_actualizacion", "FechaActualizacion")
        .withColumnRenamed("_fecha_ingesta", "FechaInicio")
)

# COMMAND ----------

df_sin_nulos = df_renombrado.filter(
    F.col("ProductoId").isNotNull() & (F.col("ProductoId") != "")
)

df_precio_mayor_cero = df_sin_nulos.filter(F.col("Precio") > 0)

df_paso_python = (
    df_precio_mayor_cero
        .withColumn("Nombre", F.initcap(F.trim("Nombre")))
        .withColumn("Categoria", F.initcap(F.trim("Categoria")))
        .withColumn("Precio", F.initcap(F.trim("Precio")))  
        .withColumn("FechaActualizacion", F.to_timestamp(F.col("FechaActualizacion"), "yyyy-MM-dd HH:mm:ss"))
        .withColumn("FechaInicio", F.to_timestamp(F.col("FechaInicio"), "yyyy-MM-dd HH:mm:ss"))      
)

df_paso_python.createOrReplaceTempView("vw_productos_paso_python")
display(df_paso_python)

# COMMAND ----------

# MAGIC %sql
# MAGIC EXECUTE IMMEDIATE
# MAGIC 'MERGE INTO ' || :catalogo || '.plata.productos_scd2 AS c
# MAGIC USING (
# MAGIC   SELECT p.ProductoId AS llave, p.ProductoId, p.Nombre, p.Categoria, p.Precio, p.FechaActualizacion, p.FechaInicio
# MAGIC   FROM vw_productos_paso_python p
# MAGIC   UNION ALL
# MAGIC   SELECT NULL AS llave, s.ProductoId, s.Nombre, s.Categoria, s.Precio, s.FechaActualizacion, s.FechaInicio
# MAGIC   FROM vw_productos_paso_python AS s 
# MAGIC   JOIN ' || :catalogo || '.plata.productos_scd2 AS v ON v.ProductoId = s.ProductoId AND v.EsActual = true
# MAGIC   WHERE s.Nombre <> v.Nombre 
# MAGIC   OR s.Categoria <> v.Categoria 
# MAGIC   OR s.Precio <> v.Precio
# MAGIC ) AS s
# MAGIC ON c.ProductoId = s.llave AND c.EsActual = true
# MAGIC WHEN MATCHED AND (c.Nombre <> s.Nombre OR c.Categoria <> s.Categoria OR c.Precio <> s.Precio) THEN
# MAGIC   UPDATE SET EsActual = false, FechaFin = s.FechaInicio                                          
# MAGIC WHEN NOT MATCHED THEN
# MAGIC   INSERT (ProductoId, Nombre, Categoria, Precio, FechaActualizacion, FechaInicio, FechaFin, EsActual)
# MAGIC   VALUES (s.ProductoId, s.Nombre, s.Categoria, s.Precio, s.FechaActualizacion, s.FechaInicio, NULL, true);' 
