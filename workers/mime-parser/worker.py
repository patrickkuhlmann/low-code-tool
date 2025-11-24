import os
from flask import Flask, request, jsonify
import mailparser
import requests

app = Flask(__name__)

# Sidecar URL (Always localhost because of NetworkMode)
SIDECAR_URL = os.getenv('SIDECAR_URL')

@app.route('/', methods=['POST'])
def process():
    # 1. Receive Data from Sidecar
    msg = request.json
    print(f"Parsing email from {msg.get('from')}")

    raw = msg.get('raw_body')
    if not raw: return "OK"

    # 2. Logic
    mail = mailparser.parse_from_string(raw)
    result = {
        "subject": mail.subject,
        "body": mail.text_plain,
        "from": msg.get('from')
    }

    # 3. Send Result to Sidecar
    try:
        requests.post(SIDECAR_URL, json={"output": "default", "data": result})
    except Exception as e:
        print(f"Sidecar error: {e}")

    return jsonify({"status": "done"})

if __name__ == '__main__':
    # Listen on ALL interfaces (0.0.0.0) so Sidecar can reach us via localhost
    app.run(host='0.0.0.0', port=80)
