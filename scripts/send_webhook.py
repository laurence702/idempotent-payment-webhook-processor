"""Send one signed synthetic event to a running receiver (manual testing).

    set -a; . ./.env; set +a
    uv run python scripts/send_webhook.py [event_id] [amount_minor] [--url URL]

The secret is read from WEBHOOK_SECRETS (first entry); nothing is stored here.
"""

import argparse
import hashlib
import hmac
import json
import os
import time
import urllib.error
import urllib.request


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("event_id", nargs="?", default="evt_manual_1")
    parser.add_argument("amount", nargs="?", type=int, default=1250, help="minor units")
    parser.add_argument("--url", default="http://127.0.0.1:8000/webhooks/stripe")
    args = parser.parse_args()

    secret = os.environ["WEBHOOK_SECRETS"].split(",")[0].strip()
    now = int(time.time())
    body = json.dumps(
        {
            "id": args.event_id,
            "type": "payment_intent.succeeded",
            "created": now,
            "data": {
                "object": {
                    "id": f"pi_{args.event_id}",
                    "amount": args.amount,
                    "currency": "usd",
                    "customer": "cus_manual",
                }
            },
        }
    ).encode()
    mac = hmac.new(secret.encode(), f"{now}.".encode() + body, hashlib.sha256).hexdigest()
    request = urllib.request.Request(  # noqa: S310
        args.url, data=body, headers={"Stripe-Signature": f"t={now},v1={mac}"}
    )
    try:
        with urllib.request.urlopen(request) as resp:  # noqa: S310
            print(resp.status, resp.read().decode())
    except urllib.error.HTTPError as exc:
        print(exc.code, exc.read().decode())


if __name__ == "__main__":
    main()
