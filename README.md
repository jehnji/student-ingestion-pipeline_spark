# Student Data Ingestion Pipeline - with Spark

A beginner-friendly student data ingestion pipeline built with Apache Spark.

This project reads a CSV of student records, validates the data, splits it into valid vs rejected rows, and loads:

- Valid rows into `stg_students` (UPSERT by `student_id`)
- Rejected rows into `stg_rejects` (INSERT with `raw_payload` + `reason`)

## Tech Stack

- Python 3.8.10
- Apache Spark (PySpark) 3.5.7
- PostgreSQL
- psycopg (Postgres driver)
- python-dotenv (loads `.env`)

## Project Overview

The pipeline follows these steps:

1. Read configuration from a JSON file
2. Load a CSV file into a Spark DataFrame
3. Validate records using Spark DataFrame logic
4. Split data into valid and rejected rows
5. Convert Spark DataFrames into RDDs
6. Load valid data into PostgreSQL using UPSERT logic
7. Load rejected data into a PostgreSQL rejects table

This project is a Spark-based rewrite of an earlier ingestion pipeline. Spark is used to demonstrate distributed data processing concepts and to replace an earlier pandas-based ingestion pipeline.

## Validation Rules

The following rules are enforced during validation:

- `student_id`, `first_name`, and `last_name` are required
- `email` must contain `@` when present
- `enrollment_year` must be between 2015 and 2030 when present
- `gpa` must be between 0.0 and 4.0 when present
- Duplicate `student_id` values keep the last occurrence

Rows that fail any rule are written to a rejects table with:

- `source_name`
- `raw_payload` (JSON representation of the row)
- `reason` for rejection

## Project Structure

```css
data_ingestion_project_practice/
├── src/
│   ├── __init__.py
│   ├── main.py
│   ├── readers_spark.py
│   ├── validator_spark.py
│   └── loader_spark.py
├── config/
│   └── source.json
├── data/
│   └── students.csv
├── requirements.txt
└── README.md
```

## Configuration

### Source Configuration

The pipeline reads source metadata from `config/source.json`, including:

- Source name
- File path
- Target table
- Primary key

---

## Database Requirements

This project assumes the following PostgreSQL tables already exist:

- `stg_students`

  - Primary key: `student_id`
  - Used for validated student records (UPSERT behavior)

- `stg_rejects`
  - Stores rejected records with raw payload and rejection reason

The rejects table is insert-only. During development, it can be cleared with:

```sql
TRUNCATE stg_rejects;
```

## Setup

### 1) Create and activate a virtual environment

```bash
python3 -m venv venv
source venv/bin/activate
```

### 2) Install Dependencies

```bash
pip install -r requirements.txt
```

### 3) Java and Spark

You need Java available for Spark.
Check:

```bash
java -version
echo $JAVA_HOME
```

### 4) Configure environment variables

Create a `.env` file in the project root:

```env
DB_NAME=student_ingestion_db
DB_USER=your_user
DB_PASSWORD=your_password
DB_HOST=localhost
DB_PORT=5432
```

> Note: The `.env` file contains sensitive database credentials and should not be committed to version control.

## Database Tables

This pipeline expects these tables to already exist:

- stg_students with primary key student_id
- stg_rejects with columns source_name, raw_payload, reason

If you re-run the pipeline:

- stg_students stays stable due to UPSERT
- stg_rejects grows because it is INSERT-only

To reset rejects during testing:

```sql
TRUNCATE stg_rejects;
```

## Run the pipeline

This runs the Spark pipeline locally using local[*] and executes all steps end-to-end.

From the project root:

```bash
python3 -m src.main
```

You will see structured logs for read, validate, and load steps.

## Spark RDD Usage

Spark DataFrames are converted to RDDs during the load step.  
RDDs are used with `foreachPartition` to write data to PostgreSQL efficiently by opening one database connection per partition instead of per row.

## Learning Goals

This project demonstrates:

- Transitioning from pandas-based ingestion to Spark-based ingestion
- Writing validation logic using Spark DataFrames
- Converting Spark DataFrames to RDDs for side-effect operations
- Using `foreachPartition` for efficient database writes
- Designing a modular, readable ingestion pipeline
