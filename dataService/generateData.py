import random
import requests
from datetime import datetime, timedelta
from faker import Faker

fake = Faker()

TITLES = ["Stranger Things", "The Crown", "Wednesday", "Money Heist", "Dark"]
CHOICES = ['Login', 'Search', 'startPlay', 'pausePlay', 
           'titleClick', 'thumbsUp', 'thumbsDown', 'ProfileAction', 'addToWatchList']

def generateClickData(num_records: int, device_id: int):
    for _ in range(num_records):
        user_id = random.randint(1, 4999)
        campaign_id = random.randint(1, 9)
        ad_id = random.randint(1, 14)
        click_time = datetime.now()
        event_type = random.choice(["click", "start", "pause", "search"])
        click_event = {
            "event_id": fake.uuid4(),
            "user_id": user_id,
            "device_id": device_id,
            "event_type": event_type,
            "campaign_id": campaign_id,
            "ad_id": ad_id,
            "timestamp": click_time.isoformat()
        }

        impression_event = {
            "event_id": fake.uuid4(),
            "user_id": user_id,
            'device_id' : device_id,
            "event_type": random.choice(["ad-show"]),
            "campaign_id": random.randint(1, 9),
            "ad_id": random.randint(1, 14),
            "ad_start_time": click_time - timedelta(seconds=random.choice(range(1, 9))),
            "ad_start_time": click_time if event_type == 'click' else click_time - timedelta(seconds=random.choice(range(10, 30))),
        }

        if click_event["event_type"] == "click":
            response = requests.put(
                f"http://localhost:8000/purchase/{user_id}",
                json=click_event,
                timeout=5,
            )
            response.raise_for_status()

        yield click_event, impression_event
        
        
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
