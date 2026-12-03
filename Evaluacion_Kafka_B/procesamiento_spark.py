import json
import os
import sys
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType
from pyspark.sql.window import Window


def build_spark(app_name):
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.shuffle.partitions", "3")
        .getOrCreate()
    )


def get_station_schema():
    return StructType(
        [
            StructField("station_id", StringType(), True),
            StructField("num_bikes_available", IntegerType(), True),
            StructField("num_docks_available", IntegerType(), True),
            StructField("last_reported", LongType(), True),
            StructField("ingested_at_utc", StringType(), True),
            StructField("cycle", IntegerType(), True),
        ]
    )


def compute_indicators_df(df_events):
    valid_df = df_events.filter(
        F.col("station_id").isNotNull() & F.col("num_bikes_available").isNotNull()
    )

    w = Window.partitionBy("station_id").orderBy(
        F.col("last_reported").desc_nulls_last(),
        F.col("ingested_at_utc").desc_nulls_last(),
        F.col("num_docks_available").desc_nulls_last(),
    )

    latest_per_station = (
        valid_df.withColumn("rn", F.row_number().over(w))
        .filter(F.col("rn") == 1)
        .drop("rn")
    )

    agg_df = latest_per_station.agg(
        F.count("*").alias("total_estaciones"),
        F.sum(F.when(F.col("num_bikes_available") == 0, 1).otherwise(0)).alias(
            "estaciones_sin_bicicletas"
        ),
        F.sum(F.when(F.col("num_bikes_available") > 0, 1).otherwise(0)).alias(
            "estaciones_con_bicicletas"
        ),
    )

    fecha_calculo = datetime.now(timezone.utc).isoformat()
    return (
        agg_df.withColumn("fecha_calculo", F.lit(fecha_calculo))
        .withColumn(
            "porcentaje_estaciones_sin_bicicletas",
            F.when(
                F.col("total_estaciones") > 0,
                F.round(
                    (
                        F.col("estaciones_sin_bicicletas").cast("double")
                        / F.col("total_estaciones").cast("double")
                    )
                    * 100.0,
                    4,
                ),
            ).otherwise(F.lit(None).cast("double")),
        )
        .select(
            "fecha_calculo",
            "total_estaciones",
            "estaciones_sin_bicicletas",
            "estaciones_con_bicicletas",
            "porcentaje_estaciones_sin_bicicletas",
        )
    )


def parse_kafka_events(df, schema):
    return (
        df.selectExpr("CAST(key AS STRING) AS kafka_key", "CAST(value AS STRING) AS json_val")
        .withColumn("data", F.from_json(F.col("json_val"), schema))
        .select(
            F.coalesce(F.col("data.station_id"), F.col("kafka_key")).alias("station_id"),
            F.col("data.num_bikes_available").alias("num_bikes_available"),
            F.col("data.num_docks_available").alias("num_docks_available"),
            F.col("data.last_reported").alias("last_reported"),
            F.col("data.ingested_at_utc").alias("ingested_at_utc"),
            F.col("data.cycle").alias("cycle"),
        )
        .filter(F.col("station_id").isNotNull())
    )


def run_streaming(bootstrap, topic, checkpoint_dir, max_batches):
    spark = build_spark("EvaluacionKafkaB_StructuredStreaming")
    spark.sparkContext.setLogLevel("WARN")
    schema = get_station_schema()

    kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .load()
    )

    parsed_df = parse_kafka_events(kafka_df, schema)

    def process_microbatch(batch_df, batch_id):
        if batch_df.rdd.isEmpty():
            print("[STREAMING - Microbatch %s] Sin registros nuevos." % batch_id)
            return
        ind_df = compute_indicators_df(batch_df)
        row = ind_df.first().asDict()
        print("=== [STREAMING] Indicadores tras microbatch %s ===" % batch_id)
        print(json.dumps(row, ensure_ascii=False, indent=2))

    query = (
        parsed_df.writeStream.foreachBatch(process_microbatch)
        .option("checkpointLocation", checkpoint_dir)
        .trigger(processingTime="5 seconds")
        .start()
    )

    batches_seen = 0
    while max_batches <= 0 or batches_seen < max_batches:
        if not query.isActive:
            break
        batches_seen += 1
        query.awaitTermination(timeout=5)
    query.stop()
    spark.stop()


def run_batch_json(bootstrap, topic, output_path):
    spark = build_spark("EvaluacionKafkaB_BatchIndicators")
    spark.sparkContext.setLogLevel("WARN")
    schema = get_station_schema()

    kafka_batch_df = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
    )

    parsed_df = parse_kafka_events(kafka_batch_df, schema)
    ind_df = compute_indicators_df(parsed_df)
    row = ind_df.first().asDict()

    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(row, f, ensure_ascii=False, indent=2)

    print("=== [BATCH] Indicadores finales calculados en Spark ===")
    print(json.dumps(row, ensure_ascii=False, indent=2))
    spark.stop()


def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else "batch_json"
    github_user = os.getenv("GITHUB_USER", "nicolasmunos")
    run_id = os.getenv("RUN_ID", "bicing_%s_01" % github_user)
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    topic = os.getenv("KAFKA_TOPIC", "bicing_abastecimiento_%s" % github_user)
    checkpoint_dir = os.getenv("CHECKPOINT_DIR", "/tmp/checkpoint_%s" % run_id)
    output_path = os
