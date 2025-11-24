import os
import asyncio
import requests
from aiosmtpd.controller import Controller

# The Sidecar listens here for outgoing messages
SIDECAR_URL = "http://localhost:3500/publish"

class InboundHandler:
    async def handle_DATA(self, server, session, envelope):
        print(f"📧 Email from: {envelope.mail_from}")

        payload = {
            "output": "default", # Wire name
            "data": {
                "from": envelope.mail_from,
                "to": envelope.rcpt_tos,
                "raw_body": envelope.content.decode('utf8', errors='replace')
            }
        }

        try:
            r = requests.post(SIDECAR_URL, json=payload, timeout=10)
            if r.status_code == 200:
                print("   -> Sent to Sidecar (200 OK)")
                return '250 OK'
            else:
                print(f"   ❌ Sidecar Rejected: {r.status_code} - {r.text}")
                return '451 Temporary failure - please retry'
        except requests.exceptions.Timeout:
            print(f"❌ Sidecar timeout")
            return '451 Temporary failure - timeout'
        except Exception as e:
            print(f"❌ Sidecar unreachable: {e}")
            return '451 Temporary failure - service unavailable'

if __name__ == "__main__":
    # Start SMTP Server on internal container port 8025
    # (Mapped to 2525 on Host by Docker)
    handler = InboundHandler()
    controller = Controller(handler, hostname='0.0.0.0', port=8025)
    controller.start()
    
    print("🟢 SMTP Worker running...")
    
    # Keep main thread alive
    loop = asyncio.get_event_loop()
    loop.run_forever()
