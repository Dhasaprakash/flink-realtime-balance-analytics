#!/usr/bin/env python3
from kafka import KafkaProducer
import json, time, random, uuid

producer = KafkaProducer(
    bootstrap_servers='localhost:29092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

accounts = ["CUST001","CUST002","CUST003","CUST004","CUST005"]

def send_tx(account):
    tx = {
        "transactionId": str(uuid.uuid4()),
        "accountId": account,
        "txnTs": int(time.time() * 1000),
        "amount": round(random.uniform(-2000, 3000), 2),
        "type": "CREDIT" if random.random() > 0.3 else "DEBIT"
    }
    producer.send("transactions", tx)
    print("sent", tx)

if __name__ == "__main__":
    for i in range(20):
        send_tx(random.choice(accounts))
        time.sleep(0.5)
