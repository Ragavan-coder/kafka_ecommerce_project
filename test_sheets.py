
from google.oauth2.credentials import Credentials
from googleapiclient.discovery import build

SPREADSHEET_ID = "1dwACE3mit-wekfQkCF_Y8v0p-P-WNGNHsZr_Yi_l1Ww"

SCOPES = [
    "https://www.googleapis.com/auth/spreadsheets"
]

# Load Google authentication
creds = Credentials.from_authorized_user_file(
    "token.json", SCOPES
)

# Connect to Google Sheets
service = build("sheets", "v4", credentials=creds)

# Create or access Orders tab
spreadsheet = service.spreadsheets().get(
    spreadsheetId=SPREADSHEET_ID
).execute()

sheet_names = [
    sheet["properties"]["title"]
    for sheet in spreadsheet["sheets"]
]

if "Orders" not in sheet_names:
    service.spreadsheets().batchUpdate(
        spreadsheetId=SPREADSHEET_ID,
        body={
            "requests": [
                {
                    "addSheet": {
                        "properties": {"title": "Orders"}
                    }
                }
            ]
        }
    ).execute()

    print("Orders tab created!")

# Add column headers if the tab is empty
result = service.spreadsheets().values().get(
    spreadsheetId=SPREADSHEET_ID,
    range="Orders!A1:H1"
).execute()

if not result.get("values"):
    service.spreadsheets().values().update(
        spreadsheetId=SPREADSHEET_ID,
        range="Orders!A1:H1",
        valueInputOption="RAW",
        body={
            "values": [[
                "Order ID", "Customer", "Product",
                "Amount", "Status", "Order Time",
                "Partition", "Offset"
            ]]
        }
    ).execute()

# Insert a test order
test_order = [[
    "TEST001",
    "Ragavan",
    "Laptop",
    55000,
    "TEST",
    "2026-12-10 23:00:00",
    0,
    0
]]

service.spreadsheets().values().append(
    spreadsheetId=SPREADSHEET_ID,
    range="Orders!A:H",
    valueInputOption="USER_ENTERED",
    insertDataOption="INSERT_ROWS",
    body={"values": test_order}
).execute()

print("Google Sheets connection successful!")
print("Test order inserted into Orders tab.")
