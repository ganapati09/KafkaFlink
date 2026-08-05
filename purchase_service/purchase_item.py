import json
import uvicorn
from fastapi import FastAPI
from pydantic import BaseModel
from datetime import datetime
from utils.kafka_producer import KafkaProducerClient

class Event(BaseModel):
    event_id : str
    device_id: int
    event_type: str
    campaign_id: int
    ad_id: int
    timestamp: str


app = FastAPI(title='purchase service')
obj = KafkaProducerClient('localhost:9092')

producer = obj.get_producer()

@app.get('/')
async def root():
    return """
    Purchase service is up and running
    To get a purchase event
    try:
        PUT http://localhost:8000/purchase/{user_id}
    """

@app.put('/purchase/{user_id}')
async def purchase_item(user_id: int, event: Event):
    # GET product information, place order and return data of the purchase made
    data = {
        "event_id" : event.event_id,
        "user_id": user_id,
        "campaign_id": event.campaign_id,
        "ad_id": event.ad_id,
        "product_id": None, #TODO
        "price" : None, #TODO
        "timestamp": datetime.now()
    }
    producer.send(
            "purchase",
            json.dumps(data, default=str).encode("utf-8")
        )


if __name__ == "__main__":
    uvicorn.run(app=app, host="0.0.0.0", port=8000)