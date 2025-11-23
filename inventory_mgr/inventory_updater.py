from .spark_config import get_spark_session
from .kafka_pipeline_utils import consume_kafka_topic, process_messages, upsert_to_postgres
import os
import signal
import sys
from .logging_config import logger

def main():
    """Entry point for the inventory streaming pipeline.

        Runs a Spark Structured Streaming job that continuously consumes inventory
        events from Kafka and upserts them to Postgres. The pipeline aggregates
        events by SKU within each micro-batch and maintains running totals in the
        database.

        The pipeline runs indefinitely until manually stopped (Ctrl+C/SIGTERM) or
        until an error occurs. Streaming state is checkpointed to allow recovery
        from failures.

        Raises:
            SystemExit: If Spark session creation fails, exits with code 1.
            Exception: Re-raises any streaming query failures after logging.

        Example:
            $ inventory_updater

        Note:
            - Consumes from Kafka topic 'inventory' at localhost:9092
            - Writes to PostgreSQL table 'inventory' with SKU as primary key
            - Checkpoint directory: ./checkpoint (relative to module location)
            - Handles SIGINT and SIGTERM for graceful shutdown
        """
    try:
        spark = get_spark_session()
    except RuntimeError as e:
        logger.critical("Cannot start inventory updater without Spark session")
        sys.exit(1)

    checkpoint_dir = os.path.join(os.path.dirname(__file__), "checkpoint")

    kafka_messages = consume_kafka_topic(spark,
                        "inventory",
                        "localhost:9092",
                        startingOffsets="earliest",
                        failOnDataLoss="True")

    processed_messages = process_messages(kafka_messages)

    query = upsert_to_postgres(processed_messages,
                               'inventory',
                               'sku',
                               checkpoint_dir,
                               accumulator_column='quantity'
                               )

    # Signal handler for Spark streaming
    def signal_handler(sig, frame):
        logger.info(f"Shutdown signal received (signal {sig})")
        logger.debug(f"Interrupted at: {frame.f_code.co_filename}:{frame.f_lineno}")
        logger.debug(f"In function: {frame.f_code.co_name}")
        logger.debug(f"Local state: {frame.f_locals}")
        logger.info("Stopping Spark streaming query...")
        query.stop()
        logger.info("Stopping Spark session...")
        spark.stop()
        logger.info("Shutdown complete")
        sys.exit(0)

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    try:
        query.awaitTermination()
    except Exception as e:
        logger.critical(f"Streaming query failed: {e}")
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()