
from kafka import KafkaProducer
import json
from datetime import datetime

p = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda x: json.dumps(x).encode("utf-8")
)

print("ORDER APPLICATION")

while True:
    oid = input("\nOrder ID (q to quit): ")

    if oid == "q":
        break

    name = input("Customer: ")
    item = input("Product: ")
    amt = float(input("Amount: "))

    data = {
        "id": oid,
        "name": name,
        "item": item,
        "amt": amt,
        "status": "PLACED",
        "time": datetime.now().isoformat()
    }

    msg = p.send("orders", value=data)
    res = msg.get(timeout=10)

    print("\nORDER SENT!")
    print("Order:", data)
    print("Topic:", res.topic)
    print("Partition:", res.partition)
    print("Offset:", res.offset)

p.close()
