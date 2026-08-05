import random
import requests
from datetime import datetime
from faker import Faker

fake = Faker()

TITLES = ["Stranger Things", "The Crown", "Wednesday", "Money Heist", "Dark"]
CHOICES = ['Login', 'Search', 'startPlay', 'pausePlay', 
           'titleClick', 'thumbsUp', 'thumbsDown', 'ProfileAction', 'addToWatchList']

def generateClickData(num_records: int, device_id: int):
    for _ in range(num_records):
        user_id = random.randint(1, 4999)
        event = {
            "event_id": fake.uuid4(),
            "user_id": user_id,
            "device_id": device_id,
            "event_type": random.choice(["click", "start", "pause", "search"]),
            "campaign_id": random.randint(1, 9),
            "ad_id": random.randint(1, 14),
            "timestamp": datetime.now().isoformat(),
        }

        if event["event_type"] == "click":
            response = requests.put(
                f"http://localhost:8000/purchase/{user_id}",
                json=event,
                timeout=5,
            )
            response.raise_for_status()

        yield event
        
        
# def generateUsers():
#     for i in range(1, 10000):
#         customer_id = i
#         customer_name = fake.name()
#         customer_email = f'{customer_name.replace(" ", "").lower()}@{fake.free_email_domain()}'

#         response = requests.put(
#                         f'http://localhost:8000/users/{customer_id}', 
#                         json={
#                             'customer_id' :  customer_id,
#                             'customer_name' : customer_name,
#                             'customer_email' : customer_email

#                         })
