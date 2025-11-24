import os
import hashlib
from datetime import datetime
from flask import Flask, request, jsonify
from pymongo import MongoClient

app = Flask(__name__)

# Connect to MongoDB on localhost (same pod)
# MongoDB runs as an auxiliary container in this worker's pod.
# All containers in the pod share the same network namespace.
# MongoDB is a private implementation detail, invisible to the platform.
MONGO_URL = os.getenv('MONGO_URL', 'mongodb://localhost:27017/')
client = MongoClient(MONGO_URL)
db = client["workflow_db"]
collection = db["messages"]

@app.route('/', methods=['POST'])
def save_email():
    msg = request.json
    print(f"💾 Saving email from: {msg.get('from')}")

    # 1. Idempotency Key
    unique_string = f"{msg.get('body')}-{msg.get('from')}"
    email_id = hashlib.sha256(unique_string.encode()).hexdigest()

    # 2. Prepare Doc
    doc = {
        "_id": email_id,
        "received_at": datetime.utcnow(),
        **msg # Copy all fields
    }

    # 3. Upsert
    try:
        collection.update_one(
            {"_id": email_id},
            {"$setOnInsert": doc},
            upsert=True
        )
        print(f"✅ Saved: {email_id}")
    except Exception as e:
        print(f"❌ DB Error: {e}")
        return jsonify({"error": str(e)}), 500

    # Return success so Sidecar ACKs the message
    return jsonify({"status": "saved", "id": email_id})

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=80)
