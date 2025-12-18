import os
from typing import Iterable

import psycopg
from dotenv import load_dotenv
from pyspark.sql import DataFrame

load_dotenv()


def open_database_connection():
    """
    Create and return a psycopg Connection.
    """
    dbname = os.getenv("DB_NAME", "student_ingestion_db")
    user = os.getenv("DB_USER")
    password = os.getenv("DB_PASSWORD")
    host = os.getenv("DB_HOST", "localhost")
    port = os.getenv("DB_PORT", "5432")

    if user is None or password is None:
        raise ValueError("DB_USER and DB_PASSWORD must be set in the .env file")

    # psycopg.connect() creates a new database session
    return psycopg.connect(
        dbname=dbname,
        user=user,
        password=password,
        host=host,
        port=port,
    )


def load_valid_students_rdd(valid_df: DataFrame) -> None:
    """
    Convert valid students DataFrame -> RDD and UPSERT into stg_students.
    """
    # DataFrame.rdd returns an RDD of Row
    rdd = valid_df.rdd

    def write_partition(rows: Iterable):
        # One connection per partition
        conn = open_database_connection()
        cur = conn.cursor()

        upsert_sql = """
        INSERT INTO stg_students (
            student_id, first_name, last_name, email, major, enrollment_year, gpa
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (student_id) DO UPDATE
        SET first_name      = EXCLUDED.first_name,
            last_name       = EXCLUDED.last_name,
            email           = EXCLUDED.email,
            major           = EXCLUDED.major,
            enrollment_year = EXCLUDED.enrollment_year,
            gpa             = EXCLUDED.gpa;
        """

        for row in rows:
            cur.execute(
                upsert_sql,
                (
                    row["student_id"],
                    row["first_name"],
                    row["last_name"],
                    row["email"],
                    row["major"],
                    row["enrollment_year"],
                    row["gpa"],
                ),
            )

        conn.commit()
        cur.close()
        conn.close()

    # Apply function to each partition of the RDD.
    rdd.foreachPartition(write_partition)


def load_rejects_rdd(rejects_df: DataFrame) -> None:
    """
    Convert rejects DataFrame -> RDD and insert into stg_rejects.
    Expects rejects_df to have: source_name, raw_payload (JSON string), reason
    """
    rdd = rejects_df.rdd

    def write_partition(rows: Iterable):
        conn = open_database_connection()
        cur = conn.cursor()

        insert_sql = """
        INSERT INTO stg_rejects (source_name, raw_payload, reason)
        VALUES (%s, %s, %s);
        """

        for row in rows:
            # raw_payload is already JSON text from validator_spark.py
            cur.execute(
                insert_sql,
                (
                    row["source_name"],
                    row["raw_payload"],
                    row["reason"],
                ),
            )

        conn.commit()
        cur.close()
        conn.close()

    rdd.foreachPartition(write_partition)
