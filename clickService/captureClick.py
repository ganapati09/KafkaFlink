import json
import threading
from kafka import KafkaProducer
from dataService.generateData import generateClickData


def func(device_id: int):
    for data in generateClickData(10, device_id):
        producer.send(
            "orders",
            json.dumps(data, default=str).encode("utf-8")
        )

    producer.flush()

producer = KafkaProducer(bootstrap_servers='localhost:9092')

threads = []

for device_id in range(1, 5):
    t = threading.Thread(target=func, args=(device_id,))
    t.start()
    threads.append(t)

for t in threads:
    t.join()
