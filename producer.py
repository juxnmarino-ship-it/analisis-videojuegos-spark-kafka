from kafka import KafkaProducer
import json
import time
import random

# Conexión al servidor de Kafka
producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda x: json.dumps(x).encode('utf-8')
)

# Lista de géneros
generos = ["Action", "Sports", "RPG", "Shooter", "Adventure"]

print("Productor iniciado. Enviando datos a Kafka...")

try:
    while True:
        data = {
            "Name": f"Juego_{random.randint(1,100)}",
            "Genre": random.choice(generos),
            "Sales": round(random.uniform(0.1, 5.0), 2)
        }

        producer.send('videojuegos', value=data)
        print("Enviado:", data)

        time.sleep(2)

except KeyboardInterrupt:
    print("\nProductor detenido.")

finally:
    producer.close()
