from typing import Tuple

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def validate_students_spark(
    df_raw: DataFrame, source_name: str = "students_csv"
) -> Tuple[DataFrame, DataFrame]:
    """
    Validate the students DataFrame and split into:
      - valid_df: rows that pass all rules
      - rejects_df: rows that fail at least one rule, with reason + raw_payload
    """

    df = df_raw

    # Create an id we can sort by since Spark doesn't guarentee row order - this is for "keep last" ability
    df = df.withColumn("_row_id", F.monotonically_increasing_id())

    # A "reason column" that starts null and gets filled with first reason that applies
    df = df.withColumn("reason", F.lit(None).cast("string"))

    # Helper: set reason only if reason is still null
    def set_reason_if_empty(
        current_df: DataFrame, condition, reason_text: str
    ) -> DataFrame:
        return current_df.withColumn(
            "reason",
            F.when(F.col("reason").isNull() & condition, F.lit(reason_text)).otherwise(
                F.col("reason")
            ),
        )

    # Required fields
    df = set_reason_if_empty(
        df, F.col("student_id").isNull(), "missing required value in field: student_id"
    )
    df = set_reason_if_empty(
        df, F.col("first_name").isNull(), "missing required value in field: first_name"
    )
    df = set_reason_if_empty(
        df, F.col("last_name").isNull(), "missing required value in field: last_name"
    )

    # Email must contain '@' when present
    df = set_reason_if_empty(
        df,
        F.col("email").isNotNull() & (~F.col("email").contains("@")),
        "invalid email format (missing @)",
    )

    # enrollment_year must be between 2015 and 2030 when present
    df = set_reason_if_empty(
        df,
        F.col("enrollment_year").isNotNull()
        & (
            (F.col("enrollment_year") < F.lit(2015))
            | (F.col("enrollment_year") > F.lit(2030))
        ),
        "enrollment_year out of allowed range [2015, 2030]",
    )

    # gpa must be between 0.0 and 4.0 when present
    df = set_reason_if_empty(
        df,
        F.col("gpa").isNotNull()
        & ((F.col("gpa") < F.lit(0.0)) | (F.col("gpa") > F.lit(4.0))),
        "gpa out of allowed range [0.0, 4.0]",
    )

    # Split valid vs rejected based on whether reason is null
    rejects_base = df.filter(F.col("reason").isNotNull())
    valid_base = df.filter(F.col("reason").isNull())

    # Build raw_payload JSON for rejects
    # Create a struct of the original columns, then convert to JSON text.
    raw_struct = F.struct(
        F.col("student_id"),
        F.col("first_name"),
        F.col("last_name"),
        F.col("email"),
        F.col("major"),
        F.col("enrollment_year"),
        F.col("gpa"),
    )

    rejects_df = (
        rejects_base.withColumn("source_name", F.lit(source_name))
        .withColumn("raw_payload", F.to_json(raw_struct))
        .select("source_name", "raw_payload", "reason")
    )

    # Deduplicate valid rows by student_id, keep the last by _row_id
    window = Window.partitionBy("student_id").orderBy(F.col("_row_id").desc())
    valid_df = (
        valid_base.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn", "_row_id", "reason")
    )

    return valid_df, rejects_df
