
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from pydantic import BaseModel
from kafka import KafkaProducer
from datetime import datetime
from pathlib import Path
import json

app = FastAPI(title="ShopNow Order API")

# Kafka connection
producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],
    value_serializer=lambda x: json.dumps(x).encode("utf-8")
)

# Round Robin counter
count = 0

# Order details from website
class Order(BaseModel):
    name: str
    item: str
    amt: float


# Website file location
web_file = (
    Path(__file__).resolve().parent.parent
    / "website"
    / "index.html"
)


# Open ShopNow website
@app.get("/")
def home():
    return FileResponse(web_file)


# Health check
@app.get("/health")
def health():
    return {
        "status": "ShopNow API is running",
        "kafka": "connected"
    }


# Receive customer order and send to Kafka
@app.post("/order")
def place_order(order: Order):
    global count

    # Select partition using Round Robin
    part = count % 3
    count += 1

    # Create order event
    data = {
        "order_id": "ORD" + datetime.now().strftime("%Y%m%d%H%M%S%f"),
        "customer": order.name,
        "product": order.item,
        "amount": order.amt,
        "status": "PLACED",
        "order_time": datetime.now().isoformat()
    }

    try:
        # Publish event to Kafka
        result = producer.send(
            "orders",
            value=data,
            partition=part
        ).get(timeout=10)

        return {
            "message": "Order placed successfully!",
            "order": data,
            "kafka": {
                "topic": result.topic,
                "partition": result.partition,
                "offset": result.offset
            }
        }

    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Kafka publishing failed: {str(e)}"
        )


# Close Kafka producer when application shuts down
@app.on_event("shutdown")
def shutdown():
    producer.flush()
    producer.close()

