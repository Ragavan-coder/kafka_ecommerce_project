
from kafka import KafkaConsumer
import json

c = KafkaConsumer(
    "orders",
    bootstrap_servers="localhost:9092",
    group_id="order_group",
    auto_offset_reset="latest",
    value_deserializer=lambda x: json.loads(x.decode("utf-8"))
)

print("ORDER CONSUMER STARTED")
print("Waiting for new orders...\n")

try:
    for msg in c:
        data = msg.value

        print("\nNEW ORDER RECEIVED")
        print("------------------")
        print("Order ID:", data["id"])
        print("Customer:", data["name"])
        print("Product:", data["item"])
        print("Amount:", data["amt"])
        print("Status:", data["status"])

        with open("orders.jsonl", "a") as f:
            f.write(json.dumps(data) + "\n")

        print("Order saved successfully!")

except KeyboardInterrupt:
    print("\nConsumer stopped")

finally:
    c.close()

