import json
from kafka import KafkaProducer
from dataService.generateData import generateClickData

producer = KafkaProducer(bootstrap_servers='localhost:9092')

for data in generateClickData(100000000):
    print(data)
    producer.send(
        "orders",
        json.dumps(data, default=str).encode("utf-8")
    )

producer.flush()