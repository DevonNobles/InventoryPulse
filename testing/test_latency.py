from confluent_kafka import Producer
import socket
import json
from datetime import datetime
from inventory_mgr.mgr_utils import Event
import uuid
from inventory_mgr.kafka_pipeline_utils import delivery_report

conf = {'bootstrap.servers': 'localhost:9092',
        'client.id': socket.gethostname()}

producer = Producer(conf)

event = Event("Latency_Test",
              sku = "TEST-0x00-0000",
              quantity = 0,
              reorder_point= 100)

try:
    producer.produce("inventory",
                     key=str(uuid.uuid4()),
                     value=json.dumps(event),
                     callback=delivery_report)
    producer.poll()
    print(f"Test sku generated...")
    print(f'Run the following in the terminal:')
    print(f'cat logs/inventory.log* | grep "Test Batch"')
except Exception as e:
    print(f"Failed to queue message: {event}.")




