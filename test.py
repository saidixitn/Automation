import json
import os
from dotenv import load_dotenv
from pymongo import MongoClient

load_dotenv()

# Step 1: Read credentials.json from environment path or working directory
CREDENTIALS_FILE_PATH = os.getenv("GOOGLE_APPLICATION_CREDENTIALS", "credentials.json")

with open(CREDENTIALS_FILE_PATH, 'r') as file:
    credentials = json.load(file)

# Step 2: Connect to MongoDB
REMOTE_MONGO_URI = os.getenv("REMOTE_MONGO_URI")
if not REMOTE_MONGO_URI:
    raise RuntimeError("REMOTE_MONGO_URI environment variable is required")
client = MongoClient(REMOTE_MONGO_URI)

# Step 3: Select the database and collection
google_creds_db = client["google_creds"]
google_creds_col = google_creds_db["creds"]

# Step 4: Create the document to insert
# Assuming you want to insert the entire credentials JSON as a field called "content"
credential_doc = {
    "name": "google_credentials",  # You can use any unique name for the document
    "content": credentials  # This will insert the full credentials JSON into the "content" field
}

# Step 5: Insert the document into MongoDB
google_creds_col.insert_one(credential_doc)

print("Credentials successfully inserted into MongoDB.")
