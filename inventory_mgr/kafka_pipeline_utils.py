import pyspark.sql
from pyspark.sql.functions import col, from_json, struct, sum as spark_sum, max as spark_max
from pyspark.sql.types import *
from .postgres_conn_details import postgres_properties as pg_props
from .logging_config import logger
from typing import Any
import psycopg2
from datetime import datetime
import smtplib
from email.message import EmailMessage

value_schema = StructType([
            StructField("event_type", StringType(), True),
            StructField("sku", StringType(), True),
            StructField("quantity", IntegerType(), True),
            StructField("reorder_point", IntegerType(), True),
        ])

def consume_kafka_topic(spark,
                        topic,
                        server,
                        startingOffsets="earliest",
                        failOnDataLoss="True"):
    """Consumes messages from a Kafka topic as a Spark streaming DataFrame.

       Creates a streaming source that continuously reads from the specified
       Kafka topic. Messages are returned in raw Kafka format with columns:
       key, value, topic, partition, offset, timestamp, timestampType.

       Args:
           spark: SparkSession instance for creating the stream.
           topic (str): Name of the Kafka topic to subscribe to.
           server (str): Kafka bootstrap server address (e.g., 'localhost:9092').
           startingOffsets (str, optional): Where to start reading. Defaults to
               "earliest" (start from beginning). Can also be "latest".
           failOnDataLoss (str, optional): Whether to fail the query when data
               loss is detected. Defaults to "True".

       Returns:
           DataFrame: Streaming DataFrame with raw Kafka message data.
       """
    messages = spark \
        .readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", server) \
        .option("subscribe", topic) \
        .option("startingOffsets", startingOffsets) \
        .option("failOnDataLoss", failOnDataLoss) \
        .load()
    return messages


def process_messages(messages):
    """Parses and flattens Kafka messages into a structured format.

       Deserializes JSON message values according to the value_schema and extracts
       relevant fields. Converts Kafka metadata (key, offset, timestamp) into
       properly typed columns with meaningful aliases.

       Args:
           messages (DataFrame): Raw Kafka streaming DataFrame from consume_kafka_topic().

       Returns:
           DataFrame: Processed DataFrame with columns: sku, quantity, reorderPoint,
               lastKey, lastEvent, lastOffset, lastUpdated.
       """
    processed_messages = messages.select(
        col("key").cast("string").alias('lastKey'),
        from_json(col("value").cast("string"), value_schema).alias("data"),
        col("topic"),
        col("partition"),
        col("offset").alias('lastOffset'),
        col("timestamp").alias('lastUpdated'),
        col("timestampType").alias("timestamptype")
    ).select(
        "data.sku",
        "data.quantity",
        col("data.reorder_point").alias('reorderPoint'),
        "lastKey",
        col("data.event_type").alias('lastEvent'),
        "lastOffset",
        "lastUpdated",
    )
    return processed_messages


def aggregate_batch_events(df):
    """Aggregates events by SKU to compute total quantity and latest metadata.

    Groups events by SKU and reorder point, summing quantities and keeping
    the most recent event metadata (determined by lastUpdated timestamp).
    This handles multiple events for the same SKU within a micro-batch.

    Args:
        df (DataFrame): Processed events DataFrame with columns: sku, quantity,
            reorderPoint, lastKey, lastEvent, lastOffset, lastUpdated.

    Returns:
        DataFrame: Aggregated DataFrame with one row per SKU containing total
            quantity and metadata from the most recent event.
    """
    aggregated_df = df.groupBy("sku", "reorderPoint").agg(
        spark_sum("quantity").alias("quantity"),
        spark_max(struct(
            col("lastUpdated"),
            col("lastKey"),
            col("lastEvent"),
            col("lastOffset"),
        )).alias("latest")
    ).select(
        "sku",
        "quantity",
        "reorderPoint",
        col("latest.lastKey").alias("lastKey"),
        col("latest.lastEvent").alias("lastEvent"),
        col("latest.lastOffset").alias("lastOffset"),
        col("latest.lastUpdated").alias("lastUpdated")
    )
    return aggregated_df


def get_tests(df: pyspark.sql.DataFrame) -> dict[str, Any]:
    """Extracts latency test events from a micro-batch for performance measurement.

    Filters the batch DataFrame for rows where 'lastEvent' is 'Latency_Test',
    converts the results to a pandas DataFrame, and returns them in a dictionary.
    This enables measuring the end-to-end latency from Kafka event generation to
    database persistence.

    The function is called within foreachBatch processing to identify test events
    without affecting normal inventory processing.

    Args:
        df (DataFrame): Spark DataFrame from a foreachBatch micro-batch containing
            processed inventory events. Expected to have columns: sku, quantity,
            reorderPoint, lastKey, lastEvent, lastOffset, lastUpdated.

    Returns:
        dict[str, Any]: Dictionary with structure:
            - 'columns': List of column names from the DataFrame
            - 'data': List of rows, where each row is a list of values

            Returns {'columns': [...], 'data': []} if no test events are found.
    """
    # Convert filtered Spark DF to pandas and serialize to dict for logging
    pdf = df.where(df['lastEvent'] == 'Latency_Test').toPandas()
    return pdf.to_dict(index=False, orient='split')



def upsert_to_postgres(df, table_name, key_column, check_point_dir, accumulator_column):
    """Streams data to Postgres with upsert logic for accumulator columns.

       Writes a streaming DataFrame to Postgres using foreachBatch processing.
       For each micro-batch, aggregates events by SKU and performs an upsert
       (INSERT ... ON CONFLICT DO UPDATE). The Accumulator column is summed on
       conflict, while other columns are replaced with new values. Sends a
       Postgres NOTIFY after each batch.

       Args:
           df (DataFrame): Streaming DataFrame to write to Postgres.
           table_name (str): Target Postgres table name.
           key_column (str): Column name to use as the conflict key (e.g., "sku").
           check_point_dir (str): Directory path for Spark streaming checkpoints.
           accumulator_column (str): Column that should be
               summed on conflict rather than replaced (e.g., "quantity").

       Returns:
           StreamingQuery: Active Spark streaming query object. Call .awaitTermination()
               to keep the stream running.
       """
    def process_batch(batch_df, batch_id):
        if batch_df.count() == 0:
            logger.debug(f'batch id: {batch_id} unprocessed - Empty')
            return

        # Aggregate events by SKU
        aggregated_batch_df = aggregate_batch_events(batch_df)

        # Write stream data batch to a temporary table
        temp_table = f"{table_name}_temp"
        aggregated_batch_df.write \
            .format("jdbc") \
            .option("url", pg_props['url']) \
            .option("user", pg_props['user']) \
            .option("driver", pg_props['driver']) \
            .option("password", pg_props['password']) \
            .option("dbtable", temp_table) \
            .mode("overwrite") \
            .save()

        # Declare variables
        conn = None
        cursor = None

        # Connect to postgres inventory database
        try:
            connection_string = (f"host='{pg_props['host']}'" +
                                 f"dbname='{pg_props['dbtable']}'" +
                                 f"user='{pg_props['user']}'" +
                                 f"password='{pg_props['password']}'")

            conn = psycopg2.connect(connection_string)
            cursor = conn.cursor()

            # Collect column names
            columns = df.columns
            columns_str = ", ".join([f'"{i}"' for i in columns])
            logger.debug(f'Columns String: {columns_str}')

            # Create update string
            accumulator_str = f', "{accumulator_column}" = {table_name}."{accumulator_column}" + EXCLUDED."{accumulator_column}"'
            logger.debug(f'Accumulator String: {accumulator_str}')

            columns_to_update = ", ".join([f'"{c}" = EXCLUDED."{c}"'
                                    for c in columns
                                    if c != key_column and
                                    c != accumulator_column])
            logger.debug(f'Columns to Update: {columns_to_update}')

            update_str = columns_to_update + accumulator_str
            logger.debug(f'Update String: {update_str}')

            # Create upsert statement
            sql = f"""
                INSERT INTO {table_name} ({columns_str})
                SELECT {columns_str} FROM {temp_table}
                ON CONFLICT ("{key_column}")
                DO UPDATE SET {update_str}
            """
            logger.debug(f'Final Query: {sql}')

            # Execute query
            cursor.execute(sql)
            cursor.execute("NOTIFY inventory_change, 'Updated'")
            conn.commit()

            # For latency testing
            tests= get_tests(batch_df)
            if len(tests['data']) != 0:
                logger.debug(f"Test Batch: ID={batch_id}, Event={tests['data'][0]}")
                logger.info(f"Test Batch: SKU={tests['data'][0][0]}, Completed={datetime.now().strftime('%Y-%m-%d %H:%M:%S.%f')}")

        except psycopg2.Error as e:
            logger.error(f"Database error in batch {batch_id}: {e}")
            if conn:
                conn.rollback()
            raise
        except Exception as e:
            logger.error(f"Unexpected error processing batch {batch_id}: {e}")
            raise
        finally:
            # Always close resources
            if cursor:
                cursor.close()
            if conn:
                conn.close()

    # Start process_batch writeStream query
    query = df.writeStream \
        .foreachBatch(process_batch) \
        .option("checkpointLocation", check_point_dir) \
        .outputMode("append") \
        .start()

    return query


def delivery_report(err, msg):
    """Callback for per-message delivery confirmation"""
    if err is not None:
        logger.error(f'Message delivery failed: {err}. Key: {msg.key()}')
    else:
        logger.debug(f'Message delivered to {msg.topic()}: [{msg.value()}]')


def send_alert(subject, body):
    """Send email alert for critical inventory events."""
    try:
        msg = EmailMessage()
        msg.set_content(body)
        msg['Subject'] = subject
        msg['From'] = 'inventory-system@inventorypulse.com'
        msg['To'] = 'alerts@inventorypulse.com'

        with smtplib.SMTP('localhost', 1025) as server:  # Local test server
            server.send_message(msg)
        logger.info(f"Alert sent: {subject}")
    except Exception as e:
        logger.error(f"Failed to send alert email: {e}")