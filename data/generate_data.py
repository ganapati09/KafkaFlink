import random
import requests
from datetime import datetime
from faker import Faker

fake = Faker()

TITLES = ["Stranger Things", "The Crown", "Wednesday", "Money Heist", "Dark"]
CHOICES = ['Login', 'Search', 'startPlay', 'pausePlay', 
           'titleClick', 'thumbsUp', 'thumbsDown', 'ProfileAction', 'addToWatchList']

def generate_click_data(num_records: int):
    for record in range(num_records):
        user_id = random.choice([i for i in range(1, 10000)])
        yield {
            'user_id' :  user_id,
            'source'  : random.choice(['mobile', 'TV', 'Laptop', 'Tablet']),
            'action'  : random.choice(CHOICES),
            'value' : random.choice(TITLES),
            'url' : f'https://www.netflix.com/{user_id}',
            'timstamp' : datetime.now()
        }

def generate_users():
    for i in range(1, 10000):
        customer_id = i
        customer_name = fake.name()
        customer_email = f'{customer_name.replace(" ", "").lower()}@{fake.free_email_domain()}'

        response = requests.put(
                        f'http://localhost:8000/users/{customer_id}', 
                        json={
                            'customer_id' :  customer_id,
                            'customer_name' : customer_name,
                            'customer_email' : customer_email

                        })
