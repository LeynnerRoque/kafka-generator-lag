import json
from kafka import KafkaProducer
from src.config import settings

class LagProducer:
    def __init__(self):
        self.producer = KafkaProducer(
            bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None,
            # Garantir que a mensagem chegue rápido para gerar o lag
            acks=1 
        )

    def send_message(self, key, data):
        try:
            self.producer.send(settings.KAFKA_TOPIC, key=key, value=data)
        except Exception as e:
            print(f"❌ Erro ao enviar: {e}")

    def flush(self):
        self.producer.flush()

    def close(self):
        self.producer.close()