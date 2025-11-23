from .kafka_pipeline_utils import delivery_report, send_alert
from .logging_config import logger
import asyncio
import asyncpg
import uuid
import json
import signal
from confluent_kafka import Producer
from inventory_mgr.mgr_utils import Event
from .postgres_conn_details import postgres_properties as pg_props
import socket

conf = {'bootstrap.servers': 'localhost:9092',
        'client.id': socket.gethostname()}

producer = Producer(conf)


async def respond_to_update():
    """Listens for Postgres notifications and automatically reorders low inventory.

        Establishes an async connection to Postgres and listens for notifications
        on the 'inventory_change' channel. Triggers automatic reorder events published
        to Kafka when notified of inventory updates.

        The function runs indefinitely until interrupted with Ctrl+C. Reorder
        quantities are set to 10x the SKU's reorder point.

        Raises:
            KeyboardInterrupt: Caught and handled gracefully during shutdown.

        Note:
            Requires a Kafka producer instance and logger to be available in
            the module scope.
        """
    try:
        logger.info("Connecting to PostgreSQL...")
        conn = await asyncpg.connect(
            host=pg_props['host'],
            database=pg_props['dbtable'],
            user=pg_props['user'],
            password=pg_props['password'],
            timeout=30
        )
        logger.info("Connected to PostgreSQL successfully")
    except Exception as connection_error:
        logger.error(f"Failed to connect to PostgreSQL: {connection_error}")
        raise

    async def notification_handler(connection, pid, channel, payload):
        """Callback function that processes Postgres NOTIFY events.

           Triggered when a notification is received on the 'inventory_change'
           channel. Checks inventory levels and takes action based on stock status:

           - Out of stock (quantity <= 0): Logs affected SKUs and terminates
             the application by running stop.sh
           - Low stock (quantity < reorderPoint): Generates delivery events for
             affected SKUs and publishes them to Kafka for processing

           Args:
               connection: The asyncpg connection object that received the notification.
               pid (int): Process ID of the Postgres backend that sent the notification.
               channel (str): The notification channel name (expected: 'inventory_change').
               payload (str): The notification payload (expected: 'Updated').
           """
        logger.debug(f"Notification received!")
        logger.debug(f"  Channel: {channel}")
        logger.debug(f"  Payload: {payload}")
        logger.debug(f"  From process: {pid}")

        # Check for out-of-stock items
        try:
            out_of_stock_sku = await connection.fetch("""
                SELECT sku FROM inventory
                WHERE quantity <= 0
            """)
        except Exception as fetch_error:
            logger.error(f"Failed to check inventory stock levels: {fetch_error}")
            raise

        # Send email alerts for any out-of-stock items
        out_of_stock_count: int = len(out_of_stock_sku)
        if out_of_stock_count > 0:
            logger.warn(f'ALERT: Out of stock detected!')
            send_alert(
                subject=f"Warning: {out_of_stock_count} items out of stock",
                body=f"Out of stock SKUs: {[i[0] for i in out_of_stock_sku]}"
            )

        # Fetch all SKU's that have dropped below reorder point
        try:
            results = await connection.fetch("""
            SELECT sku, "reorderPoint" FROM inventory
            WHERE quantity < "reorderPoint"
            """)
        except Exception as fetch_error:
            logger.error(f"Failed to retrieve low inventory items: {fetch_error}")
            results = []

        # Generate Delivery event for each below minimum SKU
        for i in results:
            try:
                event = Event('Delivery',
                              i[0],
                              int(i[1]) * 10,
                              reorder_point=int(i[1]))

                producer.produce("inventory",
                                 key=str(uuid.uuid4()),
                                 value=json.dumps(event),
                                 callback=delivery_report)
                logger.info(f'Reorder event queued for {i[0]}')
            except Exception as queue_error:
                logger.error(f"Failed to queue reorder for {i[0]}: {queue_error}")

        producer.poll(0)
        logger.debug(f'Updating {results}')

    # Signal Handling
    shutdown_requested = False

    def signal_handler(sig, frame):
        nonlocal shutdown_requested
        logger.info(f"Shutdown signal received (signal {sig})")
        logger.info(f"Interrupted at: {frame.f_code.co_filename}:{frame.f_lineno}")
        logger.info(f"In function: {frame.f_code.co_name}")
        logger.info(f"Local state: {frame.f_locals}")
        shutdown_requested = True

    # Register signal handlers
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    try:
        # Listen on PostgreSql inventory-change channel
        await conn.add_listener('inventory_change', notification_handler)
        logger.info("Listening for inventory changes...")

        # Check every second for notifications
        while not shutdown_requested:
            await asyncio.sleep(1)
    except KeyboardInterrupt:
        logger.info("\nStopping...")
    finally:
        try:
            await conn.remove_listener('inventory_change', notification_handler)
            logger.info("Listener removed")
        except Exception as e:
            logger.warning(f"Error removing listener: {e}")

        try:
            await conn.close()
            logger.info("Database connection closed")
        except Exception as e:
            logger.warning(f"Error closing connection: {e}")


def main():
    asyncio.run(respond_to_update())