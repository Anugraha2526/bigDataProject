import sys
import os
import time
from pyspark.sql import SparkSession
from pyspark.sql import types as T
from pyspark.sql import functions as F

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
from utility.utility import setup_logging,format_time

def create_spark_session():
    """Initialize Spark session."""
    return SparkSession.builder.appName("TMDBDataTransform").getOrCreate()

def load_and_clean(spark, input_dir, output_dir):
    """Stage 1: Load data, keep all rows, save cleaned data."""

    # Use StringType for id to avoid losing rows
    schema = T.StructType([
        T.StructField("id", T.StringType(), True),
        T.StructField("title", T.StringType(), True),
        T.StructField("original_language", T.StringType(), True),
        T.StructField("release_date", T.StringType(), True),
        T.StructField("genre_ids", T.StringType(), True),
        T.StructField("popularity", T.FloatType(), True),
        T.StructField("vote_average", T.FloatType(), True),
        T.StructField("vote_count", T.IntegerType(), True)
    ])

    movies_df = spark.read.schema(schema).csv(
        os.path.join(input_dir, "tmdb_2025.csv"), header=True
    )

    # Extract release year safely using correct format (DD-MM-YYYY)
    movies_df = movies_df.withColumn(
        "release_year",
        F.year(F.to_date(F.col("release_date"), "dd-MM-yyyy"))
    )

    # Save Stage 1
    movies_df.write.mode("overwrite").parquet(
        os.path.join(output_dir, "stage1", "movies")
    )

    logger.info(f"Stage 1: Cleaned movies data saved with {movies_df.count()} rows")
    return movies_df

def create_query_tables(output_dir, movies_df):
    """Stage 2: Create query-optimized tables."""

    # Explode genre_ids safely
    movies_exploded = (
        movies_df.withColumn(
            "genre_id",
            F.explode(
                F.split(
                    F.regexp_replace(F.regexp_replace(F.col("genre_ids"), "\\[", ""), "\\]", ""),
                    ","
                )
            )
        )
        .withColumn("genre_id", F.trim(F.col("genre_id")).cast(T.IntegerType()))
        .select("id", "title", "genre_id")
    )

    movies_exploded.write.mode("overwrite").parquet(
        os.path.join(output_dir, "stage2", "movie_genres")
    )

    # Metadata table
    movies_metadata = movies_df.select(
        "id", "title", "original_language", "release_year",
        "vote_average", "vote_count", "popularity"
    )

    movies_metadata.write.mode("overwrite").parquet(
        os.path.join(output_dir, "stage2", "movie_metadata")
    )

    logger.info(f"Stage 2: Query-optimized tables saved - Metadata rows: {movies_metadata.count()}, Genres rows: {movies_exploded.count()}")

if __name__ == "__main__":
    logger = setup_logging("transform.log")
    start = time.time()
    logger.info("Transform stage started")

    if len(sys.argv) != 3:
        logger.error("Usage: python script.py <input_dir> <output_dir>")
        sys.exit(1)

    input_dir = sys.argv[1]
    output_dir = sys.argv[2]

    spark = create_spark_session()

    movies_df = load_and_clean(spark, input_dir, output_dir)
    create_query_tables(output_dir, movies_df)

    end = time.time()
    logger.info("Transform stage completed")
    logger.info(f"Total time taken {format_time(end-start)}")

    logger.info("Transformation pipeline completed")
