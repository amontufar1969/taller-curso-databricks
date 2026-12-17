# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Taller 1 · Notebook 2 — Capa Plata: limpieza de clientes
# MAGIC **Producto de datos:** Clientes · **Lee:** `comercial.bronce.clientes` · **Escribe:** `comercial.plata.clientes_scd2`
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
# MAGIC Cargamos los clientes de Bronce

# COMMAND ----------

from pyspark.sql import functions as F

df_bronce = spark.table(f"{catalogo}.bronce.clientes")

# COMMAND ----------

# MAGIC %md
# MAGIC Renombramos campos

# COMMAND ----------

df_renombrado = (
    df_bronce
        .withColumnRenamed("cliente_id", "ClienteId")
        .withColumnRenamed("nombre", "Nombre")
        .withColumnRenamed("email", "Email")
        .withColumnRenamed("ciudad", "Ciudad")
        .withColumnRenamed("segmento", "Segmento")
        .withColumnRenamed("fecha_actualizacion", "FechaActualizacion")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Limpieza de campos

# COMMAND ----------

df_sin_nulos = df_renombrado.filter(
    F.col("ClienteId").isNotNull() & (F.col("ClienteId") != "")
)

df_paso_python = (
    df_sin_nulos
        .withColumn("Nombre", F.initcap(F.trim("Nombre")))
        .withColumn("Email", F.lower(F.trim("Email")))
        .withColumn("Email", F.when(F.col("Email").rlike(r"^[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}$"), F.col("Email")))
        .withColumn("Ciudad", F.initcap(F.trim("Ciudad")))
        .withColumn("Segmento", F.initcap(F.trim("Segmento")))  
        .withColumn("FechaActualizacion", F.to_timestamp(F.col("FechaActualizacion"), "yyyy-MM-dd HH:mm:ss"))
        .withColumn("FechaInicio", F.col("FechaActualizacion"))    
)

df_paso_python.createOrReplaceTempView("vw_clientes_paso_python")
display(df_paso_python)

# COMMAND ----------

# MAGIC %md
# MAGIC Quitar duplicados del mismo día

# COMMAND ----------

from pyspark.sql.window import Window

ventana_dia = (
    Window.partitionBy("ClienteId", F.to_date("FechaActualizacion"))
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
# MAGIC Días Pendientes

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
# MAGIC Ejecuta Merge por día

# COMMAND ----------

for dia in dias_pendientes:
    (
        df_duplicado
            .where(F.to_date("FechaActualizacion") == F.lit(dia))
            .createOrReplaceTempView("vw_clientes_paso_python")
    )

    spark.sql(
        "EXECUTE IMMEDIATE "
        "'MERGE INTO ' || :catalogo || '.plata.clientes_scd2 AS c "
        "USING ( "
        "  SELECT p.ClienteId AS llave, p.ClienteId, p.Nombre, p.Email, p.Ciudad, p.Segmento, p.FechaActualizacion, p.FechaInicio "
        "  FROM vw_clientes_paso_python p "
        "  UNION ALL "
        "  SELECT NULL AS llave, s.ClienteId, s.Nombre, s.Email, s.Ciudad, s.Segmento, s.FechaActualizacion, s.FechaInicio "
        "  FROM vw_clientes_paso_python AS s "
        "  JOIN ' || :catalogo || '.plata.clientes_scd2 AS v ON v.ClienteId = s.ClienteId AND v.EsActual = true "
        "  WHERE NOT (s.Nombre <=> v.Nombre "
        "         AND s.Email <=> v.Email "
        "         AND s.Ciudad <=> v.Ciudad "
        "         AND s.Segmento <=> v.Segmento) "
        ") AS s "
        "ON c.ClienteId = s.llave AND c.EsActual = true "
        "WHEN MATCHED AND NOT (c.Nombre <=> s.Nombre AND c.Ciudad <=> s.Ciudad AND c.Segmento <=> s.Segmento AND c.Email <=> s.Email) THEN "
        "  UPDATE SET EsActual = false, FechaFin = s.FechaInicio "
        "WHEN NOT MATCHED THEN "
        "  INSERT (ClienteId, Nombre, Email, Ciudad, Segmento, FechaActualizacion, FechaInicio, FechaFin, EsActual) "
        "  VALUES (s.ClienteId, s.Nombre, s.Email, s.Ciudad, s.Segmento, s.FechaActualizacion, s.FechaInicio, NULL, true);'",
        args={"catalogo": catalogo},
    )

print("plata.clientes_scd2 actualizado.")

