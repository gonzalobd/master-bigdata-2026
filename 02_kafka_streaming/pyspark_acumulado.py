from pyspark.sql import SparkSession
from pyspark.sql.functions import avg

# 1. Crear la sesión de Spark
spark = SparkSession.builder.appName("EdadMediaAcumulada").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# 2. Leer los mensajes del topic "personas"
mensajes = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "personas")
    .option("startingOffsets", "earliest")
    .load()
)

# 3. Sacar la ciudad y la edad del JSON
personas = mensajes.selectExpr(
    "get_json_object(CAST(value AS STRING), '$.ciudad') AS ciudad",
    "CAST(get_json_object(CAST(value AS STRING), '$.edad') AS INT) AS edad",
)

# 4. Edad media por ciudad acumulada desde el principio
resultado = (
    personas
    .groupBy("ciudad")
    .agg(avg("edad").alias("edad_media"))
)

# 5. Mostrar el resultado por pantalla
query = (
    resultado.writeStream
    .outputMode("complete")
    .format("console")
    .option("truncate", False)
    .start()
)
query.awaitTermination()