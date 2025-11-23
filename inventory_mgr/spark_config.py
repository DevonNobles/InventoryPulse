from pyspark.sql import SparkSession
from .logging_config import logger

packages = ["org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1",
            "org.postgresql:postgresql:42.7.7"]


def get_spark_session():
    """Create or retrieve a SparkSession.

    Creates a SparkSession configured for Kafka and PostgreSQL integration.

    Returns:
        SparkSession: Configured Spark session

    Raises:
        RuntimeError: If SparkSession creation fails
    """
    try:
        logger.info("Initializing SparkSession...")

        session = SparkSession \
            .builder \
            .appName("inventory_reorder") \
            .config("spark.sql.adaptive.enabled", "false") \
            .config("spark.jars.packages", ",".join(packages)) \
            .getOrCreate()

        logger.info("SparkSession initialized successfully")
        return session

    except Exception as e:
        logger.error(f"Failed to create SparkSession: {e}")
        raise RuntimeError(f"SparkSession creation failed: {e}") from e