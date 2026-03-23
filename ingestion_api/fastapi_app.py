import logging
from fastapi import FastAPI, HTTPException, BackgroundTasks
from pydantic import BaseModel
from typing import Optional, Dict, Any
from kafka_producer.producer import send_event_to_kafka, flush_producer

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(title="Game Telemetry Ingestion API", version="1.0.0")

class GameEvent(BaseModel):
    player_id: str
    event_type: str
    timestamp: str  # ISO 8601 format
    session_id: str
    platform: str
    version: str
    event_data: Dict[str, Any]
    
@app.on_event("shutdown")
def shutdown_event():
    logger.info("Shutting down Ingestion API...")
    flush_producer()

@app.post("/event", status_code=202)
async def ingest_event(event: GameEvent, background_tasks: BackgroundTasks):
    try:
        # We can do quick validation here
        event_dict = event.model_dump()
        
        # We send to Kafka in the background to not block the API response
        background_tasks.add_task(send_event_to_kafka, event_dict)
        
        return {"status": "accepted"}
    except Exception as e:
        logger.error(f"Error ingesting event: {e}")
        raise HTTPException(status_code=500, detail="Internal Server Error")

@app.get("/health")
def health_check():
    return {"status": "healthy"}
