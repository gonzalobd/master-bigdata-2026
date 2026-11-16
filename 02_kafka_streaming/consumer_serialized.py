import json
from kafka import KafkaConsumer

consumer = KafkaConsumer(
    "personas",
    bootstrap_servers="localhost:9092",
    group_id="grupo-personas",
    auto_offset_reset="earliest",
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
)

print("Esperando mensajes... (Ctrl+C para salir)")
for msg in consumer:
    print(f"Recibido: {msg.value}")