"""
procesamiento_spark.py - Spark Structured Streaming para el sistema Bicing.

1. Lee el topico Kafka propio con readStream (desde el inicio).
2. Interpreta cada mensaje JSON con un esquema explicito.
3. Deduplica con estado: por station_id conserva SOLO la observacion mas reciente
   segun last_reported. Si dos reportes tienen la misma marca temporal, gana el
   ultimo publicado en Kafka (mayor timestamp de Kafka, luego particion y offset),
   lo que es determinista y consistente entre ejecuciones.
4. En cada micro-lote (foreachBatch) calcula los indicadores sobre la tabla de
   observaciones vigentes, los muestra en consola y los escribe como JSON.

Ejecucion (contenedor spark-master, Spark 2.4.0):
    /spark/bin/spark-submit \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0 \
      procesamiento_spark.py

Variables opcionales: KAFKA_BOOTSTRAP_SPARK, KAFKA_TOPIC, SPARK_CHECKPOINT,
SALIDA_JSON, TIEMPO_INACTIVO (segundos sin datos nuevos para detenerse; 0 = nunca).
"""
import os
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType

BROKER = os.getenv("KAFKA_BOOTSTRAP_SPARK", "kafka:9092")
TOPICO = os.getenv("KAFKA_TOPIC", "bicing_saturacion_blopa-imtho")
CHECKPOINT = os.getenv("SPARK_CHECKPOINT", "/tmp/checkpoint_" + TOPICO)
SALIDA_JSON = os.getenv("SALIDA_JSON", "/tmp/" + TOPICO + "/indicadores_json")
TIEMPO_INACTIVO = int(os.getenv("TIEMPO_INACTIVO", "0"))

spark = (SparkSession.builder
         .appName("Bicing_Saturacion_NRT")
         .config("spark.sql.shuffle.partitions", "3")
         .config("spark.sql.session.timeZone", "UTC")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

# Esquema explicito del mensaje publicado por productor_citybikes.py
esquema = StructType([
    StructField("station_id", StringType()),
    StructField("num_bikes_available", IntegerType()),
    StructField("num_docks_available", IntegerType()),
    StructField("last_reported", LongType()),
    StructField("fecha_captura", StringType()),
])

entrada = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", BROKER)
           .option("subscribe", TOPICO)
           .option("startingOffsets", "earliest")
           .option("failOnDataLoss", "false")
           .load())

eventos = (entrada
           .select(F.from_json(F.col("value").cast("string"), esquema).alias("e"),
                   F.col("timestamp").alias("kafka_ts"),
                   F.col("partition"), F.col("offset"))
           .select("e.*", "kafka_ts", "partition", "offset")
           .filter(F.col("station_id").isNotNull()
                   & F.col("num_docks_available").isNotNull()
                   & F.col("last_reported").isNotNull()))

# Deduplicacion con estado: el maximo de un struct compara campo a campo, en orden.
vigentes = (eventos
            .groupBy("station_id")
            .agg(F.max(F.struct("last_reported", "kafka_ts", "partition", "offset",
                                "num_docks_available", "num_bikes_available",
                                "fecha_captura")).alias("u"),
                 F.count(F.lit(1)).alias("observaciones"))
            .select("station_id", "u.*", "observaciones"))


def calcular_indicadores(estaciones):
    """Indicadores sobre una fila por estacion (observacion mas reciente)."""
    total = F.count(F.lit(1))
    sin_espacio = F.coalesce(F.sum(F.when(F.col("num_docks_available") == 0, 1).otherwise(0)), F.lit(0))
    con_espacio = F.coalesce(F.sum(F.when(F.col("num_docks_available") > 0, 1).otherwise(0)), F.lit(0))
    return (estaciones.agg(total.alias("total_estaciones"),
                           sin_espacio.alias("estaciones_sin_espacios_libres"),
                           con_espacio.alias("estaciones_con_espacios_libres"),
                           F.max("last_reported").alias("ultimo_reporte_epoch"),
                           F.sum("observaciones").alias("observaciones_recibidas"))
            .select(
                F.date_format(F.current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("fecha_calculo"),
                F.col("total_estaciones").cast("long").alias("total_estaciones"),
                F.col("estaciones_sin_espacios_libres").cast("long").alias("estaciones_sin_espacios_libres"),
                F.col("estaciones_con_espacios_libres").cast("long").alias("estaciones_con_espacios_libres"),
                # Sin estaciones no se informa un porcentaje numerico (queda null).
                F.when(F.col("total_estaciones") > 0,
                       F.round(F.col("estaciones_sin_espacios_libres") * 100.0 / F.col("total_estaciones"), 2))
                 .alias("porcentaje_estaciones_sin_espacios_libres"),
                F.when(F.col("total_estaciones") > 0, F.lit("valido"))
                 .otherwise(F.lit("sin_estaciones_analizadas")).alias("estado"),
                F.date_format(F.from_unixtime(F.col("ultimo_reporte_epoch")).cast("timestamp"),
                              "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("corte_ultimo_reporte"),
                F.col("observaciones_recibidas").cast("long").alias("observaciones_recibidas")))


def procesar_lote(lote, lote_id):
    lote.persist()
    indicadores = calcular_indicadores(lote).cache()
    print("\n===== [STREAMING] micro-lote %d | estaciones vigentes (1 por estacion) =====" % lote_id, flush=True)
    indicadores.show(truncate=False, vertical=True)
    indicadores.coalesce(1).write.mode("overwrite").json(SALIDA_JSON)
    print("JSON escrito en %s" % SALIDA_JSON, flush=True)
    indicadores.unpersist()
    lote.unpersist()


consulta = (vigentes.writeStream
            .outputMode("complete")
            .foreachBatch(procesar_lote)
            .option("checkpointLocation", CHECKPOINT)
            .trigger(processingTime="20 seconds")
            .start())

print("Streaming activo | topico=%s | checkpoint=%s" % (TOPICO, CHECKPOINT), flush=True)
ultimo_dato = time.time()
try:
    while consulta.isActive:
        consulta.awaitTermination(20)
        progreso = consulta.lastProgress
        if progreso:
            filas = progreso.get("numInputRows", 0)
            print("[progreso] %s | lote=%s | eventos nuevos=%s"
                  % (progreso.get("timestamp"), progreso.get("batchId"), filas), flush=True)
            if filas:
                ultimo_dato = time.time()
        if TIEMPO_INACTIVO and time.time() - ultimo_dato > TIEMPO_INACTIVO:
            print("Sin eventos nuevos durante %d s: se detiene el streaming." % TIEMPO_INACTIVO, flush=True)
            consulta.stop()
finally:
    if consulta.isActive:
        consulta.stop()
    spark.stop()
