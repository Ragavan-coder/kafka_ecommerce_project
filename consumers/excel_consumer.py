
from kafka import KafkaConsumer
from openpyxl import Workbook, load_workbook
from pathlib import Path
from datetime import datetime
import json

file = Path("excel/ShopNow_Orders.xlsx")
file.parent.mkdir(exist_ok=True)

# Create workbook and worksheets
if not file.exists():
    wb = Workbook()

    ws = wb.active
    ws.title = "Orders"
    ws.append([
        "Order ID", "Customer", "Product",
        "Amount", "Status", "Order Time",
        "Partition", "Offset"
    ])

    ws = wb.create_sheet("Customers")
    ws.append([
        "Customer", "Total Orders", "Total Spent"
    ])

    ws = wb.create_sheet("Revenue")
    ws.append([
        "Product", "Units Sold", "Revenue"
    ])

    wb.save(file)
    wb.close()


# Find customer row
def get_row(ws, name):
    for r in range(2, ws.max_row + 1):
        if ws.cell(r, 1).value == name:
            return r
    return None


# Find product row
def get_product_row(ws, item):
    for r in range(2, ws.max_row + 1):
        if ws.cell(r, 1).value == item:
            return r
    return None


# Connect to Kafka
c = KafkaConsumer(
    "orders",
    bootstrap_servers=["localhost:9092"],
    group_id="excel_group",
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    value_deserializer=lambda x: json.loads(
        x.decode("utf-8")
    )
)

print("ShopNow Excel Dashboard Started!")
print("Waiting for orders...\n")


try:
    for msg in c:

        d = msg.value

        # Open workbook
        wb = load_workbook(file)

        orders = wb["Orders"]
        customers = wb["Customers"]
        revenue = wb["Revenue"]

        name = d["customer"]
        item = d["product"]
        amt = float(d["amount"])

        # 1. Update Orders sheet
        orders.append([
            d["order_id"],
            name,
            item,
            amt,
            d["status"],
            d["order_time"],
            msg.partition,
            msg.offset
        ])

        # 2. Update Customers sheet
        row = get_row(customers, name)

        if row:
            customers.cell(row, 2).value += 1
            customers.cell(row, 3).value += amt
        else:
            customers.append([name, 1, amt])

        # 3. Update Revenue sheet
        row = get_product_row(revenue, item)

        if row:
            revenue.cell(row, 2).value += 1
            revenue.cell(row, 3).value += amt
        else:
            revenue.append([item, 1, amt])

        # Save all sheets together
        wb.save(file)
        wb.close()

        # Commit after successful save
        c.commit()

        print("\n========== NEW ORDER ==========")
        print("Customer:", name)
        print("Product:", item)
        print("Amount: ₹", amt)
        print("Partition:", msg.partition)
        print("Offset:", msg.offset)
        print("Orders sheet updated!")
        print("Customers sheet updated!")
        print("Revenue sheet updated!")
        print("================================\n")


except KeyboardInterrupt:
    print("\nConsumer stopped.")

finally:
    c.close()

