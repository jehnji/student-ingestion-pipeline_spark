# Load the source config JSON
import json
from pathlib import Path
from typing import Dict, Any

# Read the CSV but into a Spark DataFrame instead of a pandas DataFrame
from pyspark.sql import SparkSession, DataFrame


def load_source_configuration(
    config_path: str = "config/source.json",
) -> Dict[str, Any]:
    """
    Loads pipeline configuration from JSON.
    Takes a string path and returns a dictionary

    Args:
      config_path: Path to the source configuration file

    Returns:
      Dictionary representation of the JSON config - a dictionary with string keys and values of any type
    """
    config_file_path = Path(config_path)

    if not config_file_path.exists():
        raise FileNotFoundError(f"Config file not found at: {config_file_path}")

    with config_file_path.open("r", encoding="utf-8") as config_file:
        return json.load(config_file)


def read_students_csv_spark(
    spark: SparkSession, source_configuration: Dict[str, Any]
) -> DataFrame:
    """
    Reads the students CSV into a Spark DataFrame
    Spark reads CSV via spark.read.csv and returns a DataFrame
    """
    source_type = source_configuration.get("type")
    file_path = source_configuration.get("file_path")

    if source_type != "csv":
        raise ValueError(
            f"This project only supports 'csv' sources, not: {source_type}"
        )

    if not file_path:
        raise ValueError("This configuration must include a 'file_path' for the source")

    csv_path = Path(file_path)

    if not csv_path.exists():
        raise FileNotFoundError(f"Students CSV file not found at {csv_path}")

    df = (
        spark.read.option("header", True).option("inferSchema", True).csv(str(csv_path))
    )

    return df
