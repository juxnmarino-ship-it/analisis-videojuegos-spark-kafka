from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StringType, FloatType

# Iniciar Spark
spark = SparkSession.builder \
    .appName("StreamingVideojuegos") \
    .getOrCreate()

# Solo mostrar advertencias
spark.sparkContext.setLogLevel("WARN")

# Definir esquema de datos
schema = StructType() \
    .add("Name", StringType()) \
    .add("Genre", StringType()) \
    .add("Sales", FloatType())

# Leer datos desde Kafka
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "videojuegos") \
    .load()

# Convertir a string
json_df = df.selectExpr("CAST(value AS STRING)")

# Convertir JSON a columnas
data_df = json_df.select(
    from_json(col("value"), schema).alias("data")
).select("data.*")

# Agrupar por género y contar
result = data_df.groupBy("Genre").count()

# Mostrar resultados en consola
query = result.writeStream \
    .outputMode("complete") \
    .format("console") \
    .start()

query.awaitTermination()
