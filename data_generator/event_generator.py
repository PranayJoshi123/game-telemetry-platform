import time
import uuid
import random
import requests
import json
from datetime import datetime
import os

INGESTION_API_URL = os.getenv("INGESTION_API_URL", "http://ingestion_api:8000/event")
EVENTS_PER_SECOND = int(os.getenv("EVENTS_PER_SECOND", "5"))

EVENT_TYPES = ["login", "match_start", "match_end", "purchase", "level_up", "logout"]
PLATFORMS = ["pc", "mobile", "console"]
VERSIONS = ["1.0.0", "1.0.1", "1.1.0"]

def generate_event():
    player_id = f"player_{random.randint(1000, 9999)}"
    session_id = f"sess_{uuid.uuid4().hex[:8]}"
    event_type = random.choice(EVENT_TYPES)
    
    event_data = {}
    if event_type == "match_start":
        event_data = {"map": random.choice(["desert", "snow", "jungle"]), "mode": random.choice(["solo", "squad"])}
    elif event_type == "match_end":
        event_data = {"kills": random.randint(0, 20), "placement": random.randint(1, 100)}
    elif event_type == "purchase":
        event_data = {"item_id": f"item_{random.randint(1, 50)}", "amount": round(random.uniform(0.99, 99.99), 2)}
    elif event_type == "level_up":
        event_data = {"new_level": random.randint(2, 50)}
        
    event = {
        "player_id": player_id,
        "event_type": event_type,
        "timestamp": datetime.utcnow().isoformat() + "Z",
        "session_id": session_id,
        "session_time": round(random.uniform(0.1, 120.0), 2),
        "platform": random.choice(PLATFORMS),
        "version": random.choice(VERSIONS),
        "event_data": event_data
    }
    return event

def main():
    print(f"Starting event generation, targeting {INGESTION_API_URL}")
    while True:
        try:
            event = generate_event()
            response = requests.post(INGESTION_API_URL, json=event, timeout=2)
            if response.status_code == 202:
                print(f"Sent {event['event_type']} for {event['player_id']}")
            else:
                print(f"Failed to send event: {response.status_code} {response.text}")
        except Exception as e:
            print(f"Error connecting to Ingestion API: {e}")
            
        time.sleep(1.0 / EVENTS_PER_SECOND)

if __name__ == "__main__":
    time.sleep(10)  # Wait for API and Kafka to be up
    main()
