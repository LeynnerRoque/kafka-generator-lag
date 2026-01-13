import os
from dotenv import load_dotenv

# Busca o arquivo .env no diretório atual
load_dotenv()

class Settings:
    KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    # Agora lendo a chave específica do gerador de lag
    KAFKA_TOPIC = os.getenv("KAFKA_TOPIC_LOAD", "load-test-topic")
    KAFKA_CONSUMER_GROUP = os.getenv("KAFKA_CONSUMER_GROUP", "meu-grupo-test")
    
    LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")

settings = Settings()