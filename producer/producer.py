import json
import random
import time
from datetime import datetime, timezone

from faker import Faker
from confluent_kafka import Producer

BROKER = "localhost:9092"
TOPIC = "transactions"

fake = Faker()

def make_event():
    user_id = random.randint(1, 5000)
    amount = round(random.uniform(1.0, 500.0), 2)
    merchant = fake.company()
    country = random.choice(["CA", "US", "GB", "NG", "FR"])
    device = random.choice(["ios", "android", "web"])
    is_international = 1 if country != "CA" else 0

    label = 1 if (amount > 250 and is_international and random.random() < 0.35) else 0

    return {
        "event_time": datetime.now(timezone.utc).isoformat(),
        "user_id": user_id,
        "amount": amount,
        "merchant": merchant,
        "country": country,
        "device": device,
        "is_international": is_international,
        "label": label,
    }

def delivery_report(err, msg):
    if err is not None:
        print(f"Delivery failed: {err}")
    # else: you can uncomment for verbose success logging
    # print(f"Delivered to {msg.topic()} [{msg.partition()}] @ offset {msg.offset()}")

def main():
    p = Producer({"bootstrap.servers": BROKER})

    print(f"Producing to {TOPIC} on {BROKER} ... Ctrl+C to stop")
    try:
        while True:
            evt = make_event()
            p.produce(TOPIC, json.dumps(evt).encode("utf-8"), callback=delivery_report)
            p.poll(0)  # serve delivery callbacks
            time.sleep(0.2)
    except KeyboardInterrupt:
        pass
    finally:
        p.flush(5)

if __name__ == "__main__":
    main()
