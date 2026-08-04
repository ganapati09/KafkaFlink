from faker import Faker
from datetime import datetime
import random
import threading
import time

fake = Faker()

def generate_event(device_id):
    return {
        "device_id": device_id,
        "status": random.choice(["ON", "OFF"]),
        "timestamp": datetime.utcnow().isoformat(),
        "event": fake.word()
    }
    

def device(device_id):
    while True:
        event = generate_event(device_id)

        print(event)          # kafka_producer.send(...)

        time.sleep(1)

threads = []

for device_id in range(1, 5000):
    t = threading.Thread(target=device, args=(device_id,))
    t.start()
    threads.append(t)

for t in threads:
    t.join()