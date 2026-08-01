import json
from kafka import KafkaProducer
from data.generate_data import generate_click_data

producer = KafkaProducer(bootstrap_servers='localhost:9092')

for data in generate_click_data(5):
    print(data)
    producer.send(
        "orders",
        json.dumps(data, default=str).encode("utf-8")
    )

producer.flush()