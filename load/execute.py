import sys
import os
import time
import psycopg2
from pyspark.sql import SparkSession
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
from utility.utility import setup_logging,format_time

def create_spark_session():
    """Initialize Spark session with PostgreSQL JDBC driver"""
    return SparkSession.builder \
        .appName("TMDBDataLoad") \
        .getOrCreate()

def create_postgres_tables(pg_un, pg_pw, pg_db, pg_host, pg_port):
    """Create PostgreSQL tables if they don't exist using psycopg2."""
    conn = None
    cursor = None
    try:
        conn = psycopg2.connect(
            dbname=pg_db,
            user=pg_un,
            password=pg_pw,
            host=pg_host,
            port=pg_port
        )
        cursor = conn.cursor()
        logger.debug("Successfully connected to PostgreSQL database")

        create_table_queries = [
            """
            CREATE TABLE IF NOT EXISTS movie_metadata (
                id INTEGER PRIMARY KEY,
                title TEXT,
                original_language TEXT,
                release_year INTEGER,
                vote_average FLOAT,
                vote_count INTEGER,
                popularity FLOAT
            );
            """,
            """
            CREATE TABLE IF NOT EXISTS movie_genres (
                id INTEGER,
                title TEXT,
                genre_id INTEGER   -- ✅ changed from TEXT to INTEGER
            );
            """
        ]

        for query in create_table_queries:
            cursor.execute(query)
        conn.commit()
        logger.info("PostgreSQL tables created successfully")

    except Exception as e:
        logger.warning(f"Error creating tables: {e}")
    finally:
        logger.debug("Closing connection and cursor to PostgreSQL")
        if cursor:
            cursor.close()
        if conn:
            conn.close()

def load_to_postgres(spark, input_dir, pg_un, pg_pw, pg_db, pg_host, pg_port):
    """Load Parquet files to PostgreSQL."""
    jdbc_url = f"jdbc:postgresql://{pg_host}:{pg_port}/{pg_db}"  # ✅ use pg_db, pg_host, pg_port
    connection_properties = {
        "user": pg_un,
        "password": pg_pw,
        "driver": "org.postgresql.Driver"
    }

    tables = [
        ("stage2/movie_metadata", "movie_metadata"),
        ("stage2/movie_genres", "movie_genres")
    ]

    for parquet_path, table_name in tables:
        try:
            df = spark.read.parquet(os.path.join(input_dir, parquet_path))

            # ✅ Ensure correct schema for movie_genres
            if table_name == "movie_genres":
                from pyspark.sql.types import IntegerType
                df = df.withColumn("genre_id", df["genre_id"].cast(IntegerType()))

            df.write \
                .mode("overwrite") \
                .jdbc(url=jdbc_url, table=table_name, properties=connection_properties)

            logger.info(f"Loaded {table_name} to PostgreSQL")
        except Exception as e:
            logger.warning(f"Error loading {table_name}: {e}")

if __name__ == "__main__":

    logger = setup_logging("load.log")
    start = time.time()
    logger.info("Load stage started")

    if len(sys.argv) != 7:
        logger.error("Usage: python load/execute.py <input_dir> <pg_un> <pg_pw> <pg_db> <pg_host> <pg_port>")
        sys.exit(1)

    input_dir = sys.argv[1]
    pg_un = sys.argv[2]
    pg_pw = sys.argv[3]
    pg_db = sys.argv[4]
    pg_host = sys.argv[5]
    pg_port = sys.argv[6]

    if not os.path.exists(input_dir):
        logger.error(f"Error: Input directory {input_dir} does not exist")
        sys.exit(1)

    spark = create_spark_session()
    create_postgres_tables(pg_un, pg_pw, pg_db, pg_host, pg_port)
    load_to_postgres(spark, input_dir, pg_un, pg_pw, pg_db, pg_host, pg_port)

    end = time.time()
    logger.info("Load stage completed")
    logger.info(f"Total time taken {format_time(end-start)}")

    spark.stop()
    logger.info("Closing down Spark session")
