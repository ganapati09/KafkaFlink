from kafka import KafkaProducer

class KafkaProducerClient:
    def __init__(self, bootstrap_servers:str):
        self.producer = KafkaProducer(bootstrap_servers=bootstrap_servers)
    def get_producer(self) -> KafkaProducer:
        return self.producer
    