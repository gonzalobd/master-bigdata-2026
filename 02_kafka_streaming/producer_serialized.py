import json
import time
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
)

personas = [
    {"nombre": "Ana",    "edad": 28, "ciudad": "Madrid"},
    {"nombre": "Luis",   "edad": 35, "ciudad": "Barcelona"},
    {"nombre": "María",  "edad": 42, "ciudad": "Sevilla"},
    {"nombre": "Carlos", "edad": 23, "ciudad": "Madrid"},
    {"nombre": "Lucía",  "edad": 31, "ciudad": "Valencia"},
    {"nombre": "Javier", "edad": 50, "ciudad": "Barcelona"},
    {"nombre": "Elena",  "edad": 27, "ciudad": "Sevilla"},
    {"nombre": "Pablo",  "edad": 39, "ciudad": "Madrid"},
    {"nombre": "Sara",   "edad": 45, "ciudad": "Valencia"},
    {"nombre": "Diego",  "edad": 33, "ciudad": "Barcelona"},
]

for persona in personas:
    producer.send("personas", persona)
    print(f"Enviado: {json.dumps(persona, ensure_ascii=False)}")
    time.sleep(1)  # 1 mensaje por segundo para que se vea el streaming

producer.flush()
producer.close()