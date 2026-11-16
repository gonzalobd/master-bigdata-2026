from kafka import KafkaConsumer

consumer = KafkaConsumer(
    "mi_topic",
    bootstrap_servers="localhost:9092",
    group_id="grupo-ejemplo",
    auto_offset_reset="earliest",   # lee desde el principio si el grupo es nuevo
)

print("Esperando mensajes... (Ctrl+C para salir)")
for msg in consumer:
    print(f"Recibido: {msg.value.decode('utf-8')} (partición={msg.partition}, offset={msg.offset})")