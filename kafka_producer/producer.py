import os
import json
from confluent_kafka import Producer

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "game_events")

def delivery_report(err, msg):
    if err is not None:
        print(f"Message delivery failed: {err}")

class GameEventProducer:
    def __init__(self):
        conf = {
            'bootstrap.servers': KAFKA_BROKER,
            'client.id': 'game-telemetry-producer',
            'message.timeout.ms': 5000
        }
        self.producer = Producer(conf)

    def send_event(self, event_data: dict):
        try:
            self.producer.produce(
                KAFKA_TOPIC, 
                key=event_data.get('player_id', 'unknown').encode('utf-8'),
                value=json.dumps(event_data).encode('utf-8'),
                callback=delivery_report
            )
            self.producer.poll(0)
        except Exception as e:
            print(f"Error producing event to Kafka: {e}")

    def flush(self):
        self.producer.flush()

# Singleton instance
producer_instance = None

def get_producer():
    global producer_instance
    if producer_instance is None:
        producer_instance = GameEventProducer()
    return producer_instance
