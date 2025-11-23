import argparse
import pickle
from confluent_kafka import Producer
import socket
import json
import os
import signal
import sys
from inventory_mgr.logging_config import logger
import uuid
from inventory_mgr.mgr_utils import initialize_inventory, run_event
from inventory_mgr.kafka_pipeline_utils import delivery_report


conf = {'bootstrap.servers': 'localhost:9092',
        'client.id': socket.gethostname()}

producer = Producer(conf)


def main():
    """Entry point for the inventory management CLI tool.

    Supports two modes of operation:

    1. Initialize mode (--init N): Creates N initial inventory delivery
       events, saves them to init_inv.pkl, and publishes them to Kafka.

    2. Run mode (--run): Continuously generates and publishes random
       inventory events to Kafka in an infinite loop.

    The Kafka topic 'inventory' is used for all events.
    """
    # Configure command line arguments
    parser = argparse.ArgumentParser(description= "Inventory management CLI tool")
    parser.add_argument("--init", type=int)
    parser.add_argument("--run", action="store_true")
    args = parser.parse_args()

    match (args.init, args.run):
        # inventory_mgr with --init flag
        case (int(), False):
            # Get initial inventory delivery events
            output = initialize_inventory(args.init)

            # Save a copy of initial events list obj
            file_path = os.path.join(os.path.dirname(__file__), "init_inv.pkl")
            with open(file_path, "wb") as file:
                pickle.dump(output, file)
            logger.info(f'Initial delivery Events saved to {file_path}')
            logger.debug(f'Initial Inventory: {output}')

            # Send inventory messages to Kafka
            message_count = 0
            failed_count = 0
            for i in output:
                try:
                    producer.produce("inventory",
                                     key=str(uuid.uuid4()),
                                     value=json.dumps(i),
                                     callback=delivery_report)
                    message_count += 1
                except Exception as e:
                    logger.error(f"Failed to queue message: {i}. Error: {e}")
                    failed_count += 1
            producer.flush()
            logger.info(f'{message_count} messages sent, {failed_count} failed to queue')

        # inventory_mgr with --run flag
        case (None, True):
            logger.info(f'Running generated inventory events')

            # Signal Handling
            shutdown_requested = False

            def signal_handler(sig, frame):
                nonlocal shutdown_requested
                logger.info(f"Received signal {sig}, initiating shutdown...")
                logger.debug(f"Interrupted at: {frame.f_code.co_filename}:{frame.f_lineno}")
                logger.debug(f"In function: {frame.f_code.co_name}")
                logger.debug(f"Local state: {frame.f_locals}")
                shutdown_requested = True

            # Register handlers
            signal.signal(signal.SIGINT, signal_handler)
            signal.signal(signal.SIGTERM, signal_handler)

            # Run generated events
            event = None
            while not shutdown_requested:
                try:
                    event = run_event()
                    producer.produce("inventory",
                                     key=str(uuid.uuid4()),
                                     value=json.dumps(event),
                                     callback=delivery_report)
                    logger.info(f'Event sent to Kafka inventory topic: {event}')
                    producer.poll()
                except Exception as e:
                    logger.error(f"Failed to queue message: {event}. Error: {e}")

            # Graceful shutdown
            logger.info("Flushing remaining Kafka messages...")
            producer.flush()
            logger.info("Shutdown complete")
            sys.exit(0)


if __name__ == "__main__":
    main()