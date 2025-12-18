from pyspark.sql import SparkSession

from src.readers_spark import load_source_configuration, read_students_csv_spark
from src.validator_spark import validate_students_spark
from src.loader_spark import load_valid_students_rdd, load_rejects_rdd


def run_pipeline(config_path: str = "config/source.json") -> None:
    """
    Run the student ingestion pipeline end-to-end using Spark

    Steps:
    1. Start Spark
    2. Load config
    3. Read CSV
    4. Validate and split into valid + rejects
    5. Load valid to stg_students(upsert)
    6. Load rejects to stg_rejects (insert)
    7. Stop Spark
    """

    # 1 Create SparkSession (Spark entry point)
    spark = (
        SparkSession.builder.appName("StudentIngestionPractice")
        .master("local[*]")
        .getOrCreate()
    )

    # 2 Load config
    source_config = load_source_configuration(config_path)
    source_name = source_config.get("source_name")
    file_path = source_config.get("file_path")
    target_table = source_config.get("target_table")

    print(
        f"INFO event=ingest_start source={source_name} file_path={file_path} target_table={target_table}"
    )

    # 3 Read CSV and returns a DataFrame
    df_raw = read_students_csv_spark(spark, source_config)
    rows_read = df_raw.count()
    print(f"INFO event=ingest_read rows={rows_read}")

    # 4 Validate and Split
    valid_df, rejects_df = validate_students_spark(df_raw, source_name=source_name)
    valid_count = valid_df.count()
    reject_count = rejects_df.count()
    print(f"INFO event=ingest_validate valid={valid_count} rejected={reject_count}")

    # 5 Load results to Postgres using RDDs
    if valid_count > 0:
        load_valid_students_rdd(valid_df)
        print(f"INFO event=ingest_load table=stg_students upserted={valid_count}")
    else:
        print("INFO event=ingest_load table=stg_students upserted=0")

    if reject_count > 0:
        load_rejects_rdd(rejects_df)
        print(f"INFO event=ingest_load_rejects inserted={reject_count}")
    else:
        print("INFO event=ingest_load_rejects inserted=0")

    print("INFO event=ingest_end status=success")
    spark.stop()


if __name__ == "__main__":
    run_pipeline()
