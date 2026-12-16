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

# MAGIC %md
# MAGIC Definimos las variables necesarias en widgets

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

# MAGIC %md
# MAGIC Carga ventas de Bronce

# COMMAND ----------

from pyspark.sql import functions as F

df_bronce = spark.table(f"{catalogo}.bronce.ventas")

# COMMAND ----------

# MAGIC %md
# MAGIC Renombrado de campos

# COMMAND ----------

df_renombrado = (
    df_bronce
        .withColumnRenamed("venta_id", "VentaId")
        .withColumnRenamed("fecha_venta", "FechaVenta")
        .withColumnRenamed("cliente_id", "ClienteId")
        .withColumnRenamed("producto_id", "ProductoId")
        .withColumnRenamed("cantidad", "Cantidad")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Limpieza de datos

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

df_cantidad_mayor_cero = df_producto_sin_nulos.filter(
    F.col("Cantidad").isNotNull() & (F.col("Cantidad") > 0)
)

df_paso_python = (
    df_cantidad_mayor_cero
        .withColumn("VentaId", F.trim(F.col("VentaId")))
        .withColumn("ClienteId", F.trim(F.col("ClienteId")))
        .withColumn("ProductoId", F.trim(F.col("ProductoId")))
        .withColumn("FechaVenta", F.to_timestamp(F.col("FechaVenta"), "yyyy-MM-dd HH:mm:ss"))
)

df_paso_python.createOrReplaceTempView("vw_ventas_paso_python")
display(df_paso_python)

# COMMAND ----------

# MAGIC %md
# MAGIC Solo procesar ventas que aún no estén en plata
# MAGIC
# MAGIC Una venta reenviada en otro archivo (mismo `VentaId`) no se vuelve a insertar.

# COMMAND ----------

ventas_ya_cargadas = spark.table(f"{catalogo}.plata.ventas").select("VentaId")

ventas_pendientes = (
    df_paso_python
        .dropDuplicates(["VentaId"])
        .join(ventas_ya_cargadas, on="VentaId", how="left_anti")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Unión con la versión vigente de cliente y producto en la fecha de la venta

# COMMAND ----------

clientes = spark.table(f"{catalogo}.plata.clientes_scd2")
productos = spark.table(f"{catalogo}.plata.productos_scd2")

condicion_cliente_vigente = (
    (F.col("c.FechaInicio") <= F.col("v.FechaVenta"))
    & (F.col("c.FechaFin").isNull() | (F.col("v.FechaVenta") < F.col("c.FechaFin")))
)

condicion_producto_vigente = (
    (F.col("p.FechaInicio") <= F.col("v.FechaVenta"))
    & (F.col("p.FechaFin").isNull() | (F.col("v.FechaVenta") < F.col("p.FechaFin")))
)

ventas_enriquecidas = (
    ventas_pendientes.alias("v")
    .join(clientes.alias("c"), on=(F.col("v.ClienteId") == F.col("c.ClienteId")) & condicion_cliente_vigente, how="inner")
    .join(productos.alias("p"), on=(F.col("v.ProductoId") == F.col("p.ProductoId")) & condicion_producto_vigente, how="inner")
    .select(
        F.col("v.VentaId").alias("VentaId"),
        F.col("v.FechaVenta").alias("FechaVenta"),
        F.col("v.ClienteId").alias("ClienteId"),
        F.col("v.ProductoId").alias("ProductoId"),
        F.col("v.Cantidad").alias("Cantidad"),
        F.col("p.Precio").alias("PrecioUnitario"),
        (F.col("v.Cantidad") * F.col("p.Precio")).cast("decimal(10,2)").alias("Monto"),
        F.col("c.Ciudad").alias("Ciudad"),
        F.col("c.Segmento").alias("Segmento"),
    )
)

ventas_enriquecidas.createOrReplaceTempView("vw_ventas_paso_python")
display(ventas_enriquecidas)

# COMMAND ----------

# MAGIC %md
# MAGIC Insertar en plata.ventas

# COMMAND ----------

spark.sql(
    "EXECUTE IMMEDIATE "
    "'MERGE INTO ' || :catalogo || '.plata.ventas AS t "
    "USING vw_ventas_paso_python AS s "
    "ON t.VentaId = s.VentaId "
    "WHEN NOT MATCHED THEN "
    "  INSERT (VentaId, FechaVenta, ClienteId, ProductoId, Cantidad, PrecioUnitario, Monto, Ciudad, Segmento) "
    "  VALUES (s.VentaId, s.FechaVenta, s.ClienteId, s.ProductoId, s.Cantidad, s.PrecioUnitario, s.Monto, s.Ciudad, s.Segmento);'",
    args={"catalogo": catalogo},
)

print(f"Ventas nuevas evaluadas: {ventas_pendientes.count()} · insertadas (validas): {ventas_enriquecidas.count()}")
