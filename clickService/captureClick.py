import json
import threading
from kafka import KafkaProducer
from dataService.generateData import generateClickData


def func(device_id: int):
    for click_event, impression_event in generateClickData(10, device_id):
        producer.send(
            "clicks",
            json.dumps(click_event, default=str).encode("utf-8")
        )

        producer.send(
            "impressions",
            json.dumps(impression_event, default=str).encode("utf-8")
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
