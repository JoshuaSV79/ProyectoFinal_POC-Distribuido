"""
spark_job.py — Trabajo PySpark del Proyecto Final
==================================================
Lee 5 datasets JSON desde MinIO (S3A) y muestra todos
sus campos mediante agregaciones distribuidas.

Cada JSON tiene 10+ campos tal como pide el proyecto:
  personas      → 12 campos
  productos     → 11 campos
  transacciones → 11 campos
  eventos       → 11 campos
  empleados     → 11 campos

Ejecutar desde Máquina 1:

  docker exec spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    --conf spark.driver.host=192.168.1.51 \
    --conf spark.driver.bindAddress=0.0.0.0 \
    --conf spark.driver.port=4041 \
    --conf spark.blockManager.port=4042 \
    --driver-class-path "/opt/spark/extra-jars/hadoop-aws-3.3.4.jar:/opt/spark/extra-jars/aws-java-sdk-bundle-1.12.262.jar" \
    --conf "spark.executor.extraClassPath=/opt/spark/extra-jars/hadoop-aws-3.3.4.jar:/opt/spark/extra-jars/aws-java-sdk-bundle-1.12.262.jar" \
    --conf spark.hadoop.fs.s3a.endpoint=http://192.168.1.51:9000 \
    --conf spark.hadoop.fs.s3a.access.key=minioadmin \
    --conf spark.hadoop.fs.s3a.secret.key=minioadmin123 \
    --conf spark.hadoop.fs.s3a.path.style.access=true \
    --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
    --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
    /opt/spark-jobs/spark_job.py
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

MINIO_BUCKET = "datos-distribuidos"

spark = (
    SparkSession.builder
    .appName("PoC-ProcesamientoDistribuido-2026")
    .config("spark.hadoop.fs.s3a.endpoint",               "http://192.168.1.51:9000")
    .config("spark.hadoop.fs.s3a.access.key",             "minioadmin")
    .config("spark.hadoop.fs.s3a.secret.key",             "minioadmin123")
    .config("spark.hadoop.fs.s3a.path.style.access",      "true")
    .config("spark.hadoop.fs.s3a.impl",                   "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

SEP = "=" * 65

def leer(nombre):
    return (spark.read
            .option("multiLine", "true")
            .json(f"s3a://{MINIO_BUCKET}/raw/{nombre}.json"))

# ─────────────────────────────────────────────────────────────
print(SEP)
print("  PROCESAMIENTO DISTRIBUIDO 2026 — PySpark Job")
print(f"  Workers activos: {spark.sparkContext.defaultParallelism} núcleos")
print(SEP)

# ══════════════════════════════════════════════════════════════
# 1. PERSONAS
#    Campos: id_persona, nombre, apellido, edad, genero,
#            ciudad, estado, ocupacion, nivel_estudios,
#            ingreso_mensual, activo, fecha_registro  (12)
# ══════════════════════════════════════════════════════════════
print("\n📊 [1/5] PERSONAS (12 campos)")
print("-" * 65)
df_p = leer("personas").cache()
total_p = df_p.count()
print(f"  Total registros : {total_p:,}")
print(f"  Schema:")
df_p.printSchema()

print("  ► Muestra de 3 registros (todos los campos):")
df_p.show(3, truncate=False)

print("  ► Ingreso promedio, máximo y mínimo por OCUPACIÓN:")
(df_p.groupBy("ocupacion")
 .agg(
     F.count("*").alias("personas"),
     F.round(F.avg("ingreso_mensual"), 2).alias("ingreso_promedio"),
     F.round(F.max("ingreso_mensual"), 2).alias("ingreso_max"),
     F.round(F.min("ingreso_mensual"), 2).alias("ingreso_min"),
 )
 .orderBy(F.desc("ingreso_promedio"))
 .show(truncate=False))

print("  ► Distribución por ESTADO (con edad promedio):")
(df_p.groupBy("estado")
 .agg(
     F.count("*").alias("personas"),
     F.round(F.avg("edad"), 1).alias("edad_promedio"),
     F.round(F.avg("ingreso_mensual"), 2).alias("ingreso_promedio"),
 )
 .orderBy(F.desc("personas"))
 .show(truncate=False))

print("  ► Personas activas vs inactivas por NIVEL DE ESTUDIOS:")
(df_p.groupBy("nivel_estudios", "activo")
 .agg(F.count("*").alias("cantidad"))
 .orderBy("nivel_estudios", "activo")
 .show(truncate=False))

print("  ► Distribución por GÉNERO:")
(df_p.groupBy("genero")
 .agg(
     F.count("*").alias("cantidad"),
     F.round(F.avg("ingreso_mensual"), 2).alias("ingreso_promedio"),
     F.round(F.avg("edad"), 1).alias("edad_promedio"),
 )
 .show(truncate=False))

# ══════════════════════════════════════════════════════════════
# 2. PRODUCTOS
#    Campos: id_producto, nombre, categoria, precio, stock,
#            proveedor, sku, peso_kg, disponible, rating,
#            fecha_ingreso  (11)
# ══════════════════════════════════════════════════════════════
print("\n📊 [2/5] PRODUCTOS (11 campos)")
print("-" * 65)
df_pr = leer("productos").cache()
total_pr = df_pr.count()
print(f"  Total registros : {total_pr:,}")
print(f"  Schema:")
df_pr.printSchema()

print("  ► Muestra de 3 registros (todos los campos):")
df_pr.show(3, truncate=False)

print("  ► Precio promedio, stock total y rating por CATEGORÍA:")
(df_pr.groupBy("categoria")
 .agg(
     F.count("*").alias("productos"),
     F.round(F.avg("precio"), 2).alias("precio_promedio"),
     F.round(F.max("precio"), 2).alias("precio_max"),
     F.sum("stock").alias("stock_total"),
     F.round(F.avg("rating"), 2).alias("rating_promedio"),
 )
 .orderBy(F.desc("precio_promedio"))
 .show(truncate=False))

print("  ► Productos disponibles vs no disponibles:")
(df_pr.groupBy("disponible")
 .agg(
     F.count("*").alias("cantidad"),
     F.round(F.avg("precio"), 2).alias("precio_promedio"),
     F.sum("stock").alias("stock_total"),
 )
 .show(truncate=False))

print("  ► Top 10 proveedores por cantidad de productos:")
(df_pr.groupBy("proveedor")
 .agg(
     F.count("*").alias("productos"),
     F.round(F.avg("precio"), 2).alias("precio_promedio"),
     F.round(F.avg("peso_kg"), 2).alias("peso_promedio_kg"),
 )
 .orderBy(F.desc("productos"))
 .show(10, truncate=False))

# ══════════════════════════════════════════════════════════════
# 3. TRANSACCIONES
#    Campos: id_transaccion, id_cliente, id_producto, cantidad,
#            monto_total, metodo_pago, estado, ciudad_origen,
#            impuesto, descuento, timestamp  (11)
# ══════════════════════════════════════════════════════════════
print("\n📊 [3/5] TRANSACCIONES (11 campos)")
print("-" * 65)
df_tx = leer("transacciones").cache()
total_tx = df_tx.count()
print(f"  Total registros : {total_tx:,}")
print(f"  Schema:")
df_tx.printSchema()

print("  ► Muestra de 3 registros (todos los campos):")
df_tx.show(3, truncate=False)

print("  ► Monto total, promedio e impuestos por MÉTODO DE PAGO:")
(df_tx.groupBy("metodo_pago")
 .agg(
     F.count("*").alias("transacciones"),
     F.round(F.sum("monto_total"), 2).alias("monto_total"),
     F.round(F.avg("monto_total"), 2).alias("monto_promedio"),
     F.round(F.sum("impuesto"), 2).alias("impuestos_totales"),
     F.round(F.avg("descuento"), 2).alias("descuento_promedio_pct"),
 )
 .orderBy(F.desc("monto_total"))
 .show(truncate=False))

print("  ► Transacciones por ESTADO (completada/pendiente/cancelada):")
(df_tx.groupBy("estado")
 .agg(
     F.count("*").alias("cantidad"),
     F.round(F.sum("monto_total"), 2).alias("valor_total"),
     F.round(F.avg("cantidad"), 2).alias("cantidad_items_promedio"),
 )
 .orderBy(F.desc("cantidad"))
 .show(truncate=False))

print("  ► Top 10 ciudades por volumen de ventas:")
(df_tx.groupBy("ciudad_origen")
 .agg(
     F.count("*").alias("transacciones"),
     F.round(F.sum("monto_total"), 2).alias("volumen_ventas"),
 )
 .orderBy(F.desc("volumen_ventas"))
 .show(10, truncate=False))

# ══════════════════════════════════════════════════════════════
# 4. EVENTOS
#    Campos: id_evento, tipo, usuario_id, session_id, url,
#            ip_origen, dispositivo, sistema_op, navegador,
#            duracion_ms, timestamp  (11)
# ══════════════════════════════════════════════════════════════
print("\n📊 [4/5] EVENTOS (11 campos)")
print("-" * 65)
df_ev = leer("eventos").cache()
total_ev = df_ev.count()
print(f"  Total registros : {total_ev:,}")
print(f"  Schema:")
df_ev.printSchema()

print("  ► Muestra de 3 registros (todos los campos):")
df_ev.show(3, truncate=False)

print("  ► Eventos por TIPO con duración promedio:")
(df_ev.groupBy("tipo")
 .agg(
     F.count("*").alias("eventos"),
     F.round(F.avg("duracion_ms"), 1).alias("duracion_promedio_ms"),
     F.max("duracion_ms").alias("duracion_max_ms"),
     F.countDistinct("usuario_id").alias("usuarios_unicos"),
 )
 .orderBy(F.desc("eventos"))
 .show(truncate=False))

print("  ► Distribución por DISPOSITIVO y SISTEMA OPERATIVO:")
(df_ev.groupBy("dispositivo", "sistema_op")
 .agg(
     F.count("*").alias("eventos"),
     F.round(F.avg("duracion_ms"), 1).alias("duracion_promedio_ms"),
 )
 .orderBy("dispositivo", F.desc("eventos"))
 .show(20, truncate=False))

print("  ► Navegadores más usados:")
(df_ev.groupBy("navegador")
 .agg(
     F.count("*").alias("eventos"),
     F.countDistinct("session_id").alias("sesiones"),
     F.round(F.avg("duracion_ms"), 1).alias("duracion_promedio_ms"),
 )
 .orderBy(F.desc("eventos"))
 .show(truncate=False))

# ══════════════════════════════════════════════════════════════
# 5. EMPLEADOS
#    Campos: id_empleado, nombre, apellido, departamento,
#            cargo, salario, fecha_contrato, correo,
#            telefono, activo, evaluacion  (11)
# ══════════════════════════════════════════════════════════════
print("\n📊 [5/5] EMPLEADOS (11 campos)")
print("-" * 65)
df_em = leer("empleados").cache()
total_em = df_em.count()
print(f"  Total registros : {total_em:,}")
print(f"  Schema:")
df_em.printSchema()

print("  ► Muestra de 3 registros (todos los campos):")
df_em.show(3, truncate=False)

print("  ► Salario promedio, máximo y evaluación por DEPARTAMENTO:")
(df_em.groupBy("departamento")
 .agg(
     F.count("*").alias("empleados"),
     F.round(F.avg("salario"), 2).alias("salario_promedio"),
     F.round(F.max("salario"), 2).alias("salario_max"),
     F.round(F.min("salario"), 2).alias("salario_min"),
     F.round(F.avg("evaluacion"), 2).alias("evaluacion_promedio"),
 )
 .orderBy(F.desc("salario_promedio"))
 .show(truncate=False))

print("  ► Empleados activos vs inactivos por DEPARTAMENTO:")
(df_em.groupBy("departamento", "activo")
 .agg(
     F.count("*").alias("cantidad"),
     F.round(F.avg("salario"), 2).alias("salario_promedio"),
 )
 .orderBy("departamento", "activo")
 .show(truncate=False))

# ══════════════════════════════════════════════════════════════
# 6. GUARDAR REPORTE FINAL EN MINIO
# ══════════════════════════════════════════════════════════════
print("\n💾 Guardando reportes en MinIO...")

# Reporte 1: ocupaciones
reporte_ocup = (
    df_p.groupBy("ocupacion", "nivel_estudios", "genero")
    .agg(
        F.count("*").alias("personas"),
        F.round(F.avg("ingreso_mensual"), 2).alias("ingreso_promedio"),
        F.round(F.avg("edad"), 1).alias("edad_promedio"),
    )
    .orderBy(F.desc("personas"))
)
reporte_ocup.coalesce(1).write.mode("overwrite").json(
    f"s3a://{MINIO_BUCKET}/resultados/reporte_ocupaciones"
)
print(f"  ✅ s3a://{MINIO_BUCKET}/resultados/reporte_ocupaciones")

# Reporte 2: ventas por método de pago
reporte_ventas = (
    df_tx.groupBy("metodo_pago", "estado")
    .agg(
        F.count("*").alias("transacciones"),
        F.round(F.sum("monto_total"), 2).alias("monto_total"),
        F.round(F.avg("descuento"), 2).alias("descuento_promedio"),
    )
    .orderBy(F.desc("monto_total"))
)
reporte_ventas.coalesce(1).write.mode("overwrite").json(
    f"s3a://{MINIO_BUCKET}/resultados/reporte_ventas"
)
print(f"  ✅ s3a://{MINIO_BUCKET}/resultados/reporte_ventas")

# Reporte 3: empleados por departamento
reporte_rrhh = (
    df_em.groupBy("departamento")
    .agg(
        F.count("*").alias("empleados"),
        F.round(F.avg("salario"), 2).alias("salario_promedio"),
        F.round(F.avg("evaluacion"), 2).alias("evaluacion_promedio"),
        F.sum(F.when(F.col("activo") == True, 1).otherwise(0)).alias("activos"),
    )
    .orderBy(F.desc("salario_promedio"))
)
reporte_rrhh.coalesce(1).write.mode("overwrite").json(
    f"s3a://{MINIO_BUCKET}/resultados/reporte_rrhh"
)
print(f"  ✅ s3a://{MINIO_BUCKET}/resultados/reporte_rrhh")

# ══════════════════════════════════════════════════════════════
# RESUMEN FINAL
# ══════════════════════════════════════════════════════════════
print("\n" + SEP)
print("  RESUMEN FINAL")
print(SEP)
print(f"  Personas      : {total_p:,} registros — 12 campos")
print(f"  Productos     : {total_pr:,} registros — 11 campos")
print(f"  Transacciones : {total_tx:,} registros — 11 campos")
print(f"  Eventos       : {total_ev:,} registros — 11 campos")
print(f"  Empleados     : {total_em:,} registros — 11 campos")
print(f"  TOTAL         : {total_p+total_pr+total_tx+total_ev+total_em:,} registros procesados")
print(f"  Reportes guardados en: s3a://{MINIO_BUCKET}/resultados/")
print(SEP)

spark.stop()
print("\n🎉 Job completado exitosamente.")
