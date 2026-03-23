import os
import json
import logging
from confluent_kafka import Producer

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Kafka configuration
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "game_events")

producer_conf = {
    'bootstrap.servers': KAFKA_BROKER,
    'client.id': 'ingestion_api_producer',
    'acks': '1' 
}

try:
    producer = Producer(producer_conf)
except Exception as e:
    logger.error(f"Failed to initialize Kafka producer: {e}")
    producer = None

def delivery_report(err, msg):
    """ Called once for each message produced to indicate delivery result. """
    if err is not None:
        logger.error(f"Message delivery failed: {err}")
    else:
        logger.debug(f"Message delivered to {msg.topic()} [{msg.partition()}]")

def send_event_to_kafka(event_data: dict):
    if not producer:
        logger.error("Kafka producer not initialized.")
        return False
        
    try:
        # Trigger any available delivery report callbacks
        producer.poll(0)
        
        # Asynchronously produce a message
        producer.produce(
            topic=KAFKA_TOPIC,
            value=json.dumps(event_data).encode('utf-8'),
            callback=delivery_report
        )
        return True
    except Exception as e:
        logger.error(f"Error producing message: {e}")
        return False

def flush_producer():
    if producer:
        logger.info("Flushing Kafka producer...")
        producer.flush()
