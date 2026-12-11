
import os

from google_auth_oauthlib.flow import InstalledAppFlow
from google.oauth2.credentials import Credentials
from google.auth.transport.requests import Request

SCOPES = [
    "https://www.googleapis.com/auth/spreadsheets"
]

CREDENTIALS_FILE = "credentials.json"
TOKEN_FILE = "token.json"


def authenticate_google():

    creds = None

    if os.path.exists(TOKEN_FILE):
        creds = Credentials.from_authorized_user_file(
            TOKEN_FILE, SCOPES
        )

    if creds and creds.valid:
        print("Google authentication already valid!")
        return creds

    if creds and creds.expired and creds.refresh_token:
        creds.refresh(Request())

    else:
        flow = InstalledAppFlow.from_client_secrets_file(
            CREDENTIALS_FILE,
            SCOPES
        )

        print("\nStarting Google authentication...")

        creds = flow.run_local_server(
            host="localhost",
            port=0,
            open_browser=False
        )

    with open(TOKEN_FILE, "w") as token:
        token.write(creds.to_json())

    os.chmod(TOKEN_FILE, 0o600)

    print("\nGoogle authentication successful!")
    print("Token saved successfully!")

    return creds


if __name__ == "__main__":

    try:
        authenticate_google()

    except Exception as error:
        print("\nAuthentication failed:", error)

