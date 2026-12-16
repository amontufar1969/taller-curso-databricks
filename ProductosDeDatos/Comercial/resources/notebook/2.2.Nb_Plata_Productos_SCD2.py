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
# MAGIC Carga productos de Bronce

# COMMAND ----------

from pyspark.sql import functions as F

df_bronce = spark.table(f"{catalogo}.bronce.productos")

# COMMAND ----------

# MAGIC %md
# MAGIC Renombra campos

# COMMAND ----------

df_renombrado = (
    df_bronce
        .withColumnRenamed("producto_id", "ProductoId")
        .withColumnRenamed("nombre", "Nombre")
        .withColumnRenamed("categoria", "Categoria")
        .withColumnRenamed("precio", "Precio")
        .withColumnRenamed("marca", "Marca")
        .withColumnRenamed("fecha_actualizacion", "FechaActualizacion")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Limpieza de datos

# COMMAND ----------

df_sin_nulos = df_renombrado.filter(
    F.col("ProductoId").isNotNull() & (F.col("ProductoId") != "")
)

df_precio_mayor_cero = df_sin_nulos.filter(
    F.col("Precio").isNotNull() & (F.col("Precio") > 0)
)

df_paso_python = (
    df_precio_mayor_cero
        .withColumn("Nombre", F.initcap(F.trim("Nombre")))
        .withColumn("Categoria", F.initcap(F.trim("Categoria")))
        .withColumn("Marca", F.when(F.col("Marca").isNotNull(), F.initcap(F.trim("Marca"))))
        .withColumn("FechaActualizacion", F.to_timestamp(F.col("FechaActualizacion"), "yyyy-MM-dd HH:mm:ss"))
        .withColumn("FechaInicio", F.col("FechaActualizacion"))
)

display(df_paso_python)

# COMMAND ----------

# MAGIC %md
# MAGIC Filtra duplicados

# COMMAND ----------

from pyspark.sql.window import Window

ventana_dia = (
    Window.partitionBy("ProductoId", F.to_date("FechaActualizacion"))
          .orderBy(F.col("FechaActualizacion").desc())
)

df_duplicado = (
    df_paso_python
        .withColumn("_rn", F.row_number().over(ventana_dia))
        .where(F.col("_rn") == 1)
        .drop("_rn")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Calcula días pendientes

# COMMAND ----------

dias_pendientes = [
    r["dia"] for r in (
        df_duplicado.select(F.to_date("FechaActualizacion").alias("dia"))
                .distinct()
                .orderBy("dia")
                .collect()
    )
]
print(f"Días a procesar (en orden): {dias_pendientes}")

# COMMAND ----------

# MAGIC %md
# MAGIC Ejecuta Merge en Plata

# COMMAND ----------

for dia in dias_pendientes:
    (
        df_duplicado
            .where(F.to_date("FechaActualizacion") == F.lit(dia))
            .createOrReplaceTempView("vw_productos_paso_python")
    )

    spark.sql(
        "EXECUTE IMMEDIATE "
        "'MERGE INTO ' || :catalogo || '.plata.productos_scd2 AS c "
        "USING ( "
        "  SELECT p.ProductoId AS llave, p.ProductoId, p.Nombre, p.Categoria, p.Precio, p.Marca, p.FechaActualizacion, p.FechaInicio "
        "  FROM vw_productos_paso_python p "
        "  UNION ALL "
        "  SELECT NULL AS llave, s.ProductoId, s.Nombre, s.Categoria, s.Precio, s.Marca, s.FechaActualizacion, s.FechaInicio "
        "  FROM vw_productos_paso_python AS s "
        "  JOIN ' || :catalogo || '.plata.productos_scd2 AS v ON v.ProductoId = s.ProductoId AND v.EsActual = true "
        "  WHERE NOT (s.Nombre <=> v.Nombre "
        "         AND s.Categoria <=> v.Categoria "
        "         AND s.Precio <=> v.Precio "
        "         AND s.Marca <=> v.Marca) "
        ") AS s "
        "ON c.ProductoId = s.llave AND c.EsActual = true "
        "WHEN MATCHED AND NOT (c.Nombre <=> s.Nombre AND c.Categoria <=> s.Categoria AND c.Precio <=> s.Precio AND c.Marca <=> s.Marca) THEN "
        "  UPDATE SET EsActual = false, FechaFin = s.FechaInicio "
        "WHEN NOT MATCHED THEN "
        "  INSERT (ProductoId, Nombre, Categoria, Precio, Marca, FechaActualizacion, FechaInicio, FechaFin, EsActual) "
        "  VALUES (s.ProductoId, s.Nombre, s.Categoria, s.Precio, s.Marca, s.FechaActualizacion, s.FechaInicio, NULL, true);'",
        args={"catalogo": catalogo},
    )

print("plata.productos_scd2 actualizado.")
