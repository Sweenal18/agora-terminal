import os

import requests

RESEND_API_KEY = os.environ["RESEND_API_KEY"]

res = requests.post(
    "https://api.resend.com/emails",
    headers={
        "Authorization": f"Bearer {RESEND_API_KEY}",
        "Content-Type": "application/json",
    },
    json={
        "from": "alerts@agora-terminal.com",
        "to": [os.environ["ALERT_TO_EMAIL"]],
        "subject": "Test from Agora Terminal",
        "html": "<p>Pipeline alerting is working.</p>"
    },
    timeout=15
)
print(f"Status: {res.status_code}")
print(f"Response: {res.text}")