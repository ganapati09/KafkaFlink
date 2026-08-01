import random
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

