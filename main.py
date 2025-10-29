import os, sys, math
from dotenv import load_dotenv
from pyspark.sql import SparkSession, functions as F, Window
from pyspark.sql.types import DoubleType

# Configuración del entorno PySpark
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
os.environ["SPARK_LOCAL_DIRS"] = os.path.abspath("tmp")

# 1. Lectura del archivo con los centros educativos
load_dotenv()
APP_NAME = os.getenv("SPARK_APP_NAME", "Analisis_Centros_Educativos")
MASTER = os.getenv("SPARK_MASTER", "local[*]")
DATA_PATH = os.getenv("DATA_PATH", "data/CENTROS_EDUCATIVOS_MADRID.json")

spark = SparkSession.builder.appName(APP_NAME).master(MASTER).getOrCreate()

print("======================================")
print(f"Programa: {APP_NAME}")
print(f"Fuente de datos: {DATA_PATH}")
print("======================================\n")

df = spark.read.option("multiline", True).json(DATA_PATH)

print("Estructura de los datos cargados:")
df.printSchema()
print("\nPrimeras filas del dataset:")
df.select(
    "centro_codigo", "centro_nombre", "centro_titularidad",
    "direccion_coor_x", "direccion_coor_y", "municipio_nombre"
).show(5, truncate=False)

# --- 5.2.1 Promedio de coordenadas (centroide) ---
centroides = (
    df.groupBy("centro_titularidad")
      .agg(
          F.avg("direccion_coor_x").alias("cx"),
          F.avg("direccion_coor_y").alias("cy")
      )
)

print("\nPromedio de coordenadas (centroides) por titularidad:")
centroides.show(truncate=False)

# --- 5.2.2 Cálculo de distancia euclidiana ---
def distancia_euclidiana(x, y, cx, cy):
    if None in (x, y, cx, cy):
        return None
    return float(math.sqrt((x - cx)**2 + (y - cy)**2))

udf_distancia = F.udf(distancia_euclidiana, DoubleType())

df_resultado = (
    df.join(centroides, on="centro_titularidad", how="left")
      .withColumn("distancia_centroide", udf_distancia(
          F.col("direccion_coor_x"),
          F.col("direccion_coor_y"),
          F.col("cx"),
          F.col("cy")
      ))
)

print("\nDistancia de cada centro respecto al punto promedio de su grupo:")
df_resultado.select(
    "centro_titularidad",
    "centro_nombre",
    "municipio_nombre",
    "distancia_centroide"
).show(10, truncate=False)

# --- 5.2.3 Identificación del centro más céntrico (centro de reunión) ---
window = Window.partitionBy("centro_titularidad").orderBy("distancia_centroide")

centros_centrales = (
    df_resultado.withColumn("rank", F.row_number().over(window))
    .filter(F.col("rank") == 1)
    .select(
        "centro_titularidad",
        "centro_nombre",
        "municipio_nombre",
        "direccion_coor_x",
        "direccion_coor_y",
        "distancia_centroide"
    )
)

print("\nCentro educativo más céntrico por titularidad (centro de reunión):")
centros_centrales.show(truncate=False)

# 6. Exportar resultados a CSV
try:
    import pandas as pd
    output_dir = os.path.abspath("output")
    os.makedirs(output_dir, exist_ok=True)
    output_file = os.path.join(output_dir, "centros_mas_centrales.csv")
    centros_centrales.toPandas().to_csv(output_file, index=False, encoding="utf-8-sig")
    print(f"\nArchivo exportado correctamente: {output_file}")
except Exception as e:
    print(f"Error al guardar archivo: {e}")

spark.stop()
