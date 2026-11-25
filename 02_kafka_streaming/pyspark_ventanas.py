from pyspark.sql import SparkSession
from pyspark.sql.functions import avg

# 1. Crear la sesión de Spark
spark = SparkSession.builder.appName("EdadMediaVentanas10s").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# 2. Leer los mensajes nuevos del topic "personas"
mensajes = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "personas")
    .option("startingOffsets", "latest")
    .load()
)

# 3. Sacar la ciudad y la edad del JSON
personas = mensajes.selectExpr(
    "get_json_object(CAST(value AS STRING), '$.ciudad') AS ciudad",
    "CAST(get_json_object(CAST(value AS STRING), '$.edad') AS INT) AS edad",
)

# 4. Función que se ejecuta cada 10 segundos con los mensajes de ese bloque
def procesar_bloque(bloque, numero):
    print(f"===== Bloque {numero} =====")
    bloque.groupBy("ciudad").agg(avg("edad").alias("edad_media")).show()

# 5. Ejecutar la función cada 10 segundos
query = (
    personas.writeStream
    .foreachBatch(procesar_bloque)
    .trigger(processingTime="10 seconds")
    .start()
)
query.awaitTermination()