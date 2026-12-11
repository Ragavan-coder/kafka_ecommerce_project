
import json
from kafka import KafkaConsumer
from google.oauth2.credentials import Credentials
from googleapiclient.discovery import build

SPREADSHEET_ID = "1dwACE3mit-wekfQkCF_Y8v0p-P-WNGNHsZr_Yi_l1Ww"

SCOPES = [
    "https://www.googleapis.com/auth/spreadsheets"
]

# Google Sheets authentication
creds = Credentials.from_authorized_user_file(
    "token.json", SCOPES
)

service = build("sheets", "v4", credentials=creds)

# Kafka consumer
consumer = KafkaConsumer(
    "orders",
    bootstrap_servers=["localhost:9092"],
    value_deserializer=lambda x: json.loads(x.decode("utf-8")),
    group_id="shopnow-google-sheets",
    auto_offset_reset="earliest",
    enable_auto_commit=False
)

print("ShopNow Google Sheets Consumer Started!")

for message in consumer:

    order = message.value

    try:
        row = [[
            order.get("order_id"),
            order.get("customer"),
            order.get("product"),
            order.get("amount"),
            order.get("status"),
            order.get("order_time"),
            message.partition,
            message.offset
        ]]

        service.spreadsheets().values().append(
            spreadsheetId=SPREADSHEET_ID,
            range="Orders!A:H",
            valueInputOption="USER_ENTERED",
            insertDataOption="INSERT_ROWS",
            body={"values": row}
        ).execute()

        # Commit only after successful sheet update
        consumer.commit()

        print(
            f"Order {order.get('order_id')} "
            f"added to Google Sheets | "
            f"Partition: {message.partition} | "
            f"Offset: {message.offset}"
        )

    except Exception as error:
        print("Order processing failed:", error)
        break
