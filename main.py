import time
from src.producer import LagProducer
from src.config import settings

def run_simulation():
    producer = LagProducer()
    print("🔥 Gerando LAG MASSIVO em 20 partições...")

    # Criamos uma lista de 20 chaves diferentes para garantir que 
    # caiam em partições diferentes (o Kafka faz o hash da chave)
    for p in range(20):
        key = f"CHAVE_PARTICAO_{p}"
        
        # Vamos alternar o volume para simular o desequilíbrio:
        # Algumas partições com 15k, outras com 5k, outras com 100
        if p % 3 == 0:
            amount = 15000  # Muito pesada
        elif p % 2 == 0:
            amount = 5000   # Média
        else:
            amount = 100    # Leve

        print(f"📦 Enviando {amount} mensagens para a {key} (Partição provável: {p})")
        
        for i in range(amount):
            payload = {
                "id": i,
                "particao_alvo": p,
                "data": "X" * 500 # Payload maior para gerar mais volume de dados (MB)
            }
            producer.send_message(key, payload)
        
        # Flush a cada lote para não estourar a memória do buffer do Python
        producer.flush() 

    producer.close()
    print("\n🏁 Inundação concluída! Verifique o Kafdrop agora.")

if __name__ == "__main__":
    run_simulation()