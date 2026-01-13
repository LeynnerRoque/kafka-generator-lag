import json
import time
from kafka import KafkaProducer, KafkaConsumer, TopicPartition, OffsetAndMetadata
from src.config import settings

def create_massive_group_lag():
    # 1. Configurações baseadas no seu .env
    topic = settings.KAFKA_TOPIC
    group = settings.KAFKA_CONSUMER_GROUP
    bootstrap = settings.KAFKA_BOOTSTRAP_SERVERS
    num_partitions = 20
    msgs_per_partition = 1000  # Total de 20.000 mensagens

    print(f"🎯 Configurando Lag para Grupo: {group}")

    # --- PASSO 1: Registrar o Grupo no Kafka ---
    consumer = KafkaConsumer(
        bootstrap_servers=bootstrap,
        group_id=group,
        enable_auto_commit=False
    )

    print("📍 Registrando offsets iniciais para o grupo...")
    for p in range(num_partitions):
        tp = TopicPartition(topic, p)
        # Usamos um dicionário simples: { TopicPartition: OffsetAndMetadata }
        # Para evitar o erro do leader_epoch, instanciamos passando None ou omitindo
        try:
            # Tenta a forma mais compatível:
            meta = OffsetAndMetadata(0, b'') # offset 0 e metadata vazia
            consumer.commit({tp: meta})
        except TypeError:
            # Se ainda der erro de argumento, o Python 3.12 exige o leader_epoch
            # No nosso caso, 0 ou -1 resolve
            meta = OffsetAndMetadata(0, leader_epoch=0, metadata=b'')
            consumer.commit({tp: meta})
    
    consumer.close()
    print("✅ Grupo registrado no offset zero.")
    # --- PASSO 2: Inundar o tópico ---
    # Agora enviamos as mensagens pesadas. Como o grupo está no 0, 
    # tudo o que enviarmos agora virará LAG.
    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        key_serializer=lambda k: k.encode('utf-8'),
        acks=1
    )

    print(f"🔥 Inundando {num_partitions} partições com {msgs_per_partition} msgs cada...")
    for p in range(num_partitions):
        key = f"CHAVE_PARTICAO_{p}"
        for i in range(msgs_per_partition):
            payload = {
                "id": i,
                "msg": "Simulando atraso no processamento do Spring Batch",
                "timestamp": time.time()
            }
            producer.send(topic, key=key, value=payload)
        
        if p % 5 == 0:
            print(f"📈 Partição {p} inundada...")
            producer.flush()

    producer.flush()
    producer.close()
    print(f"\n🚀 SUCESSO! Verifique o Kafdrop.")
    print(f"Vá em: Consumer Groups -> {group} -> {topic}")

if __name__ == "__main__":
    create_massive_group_lag()