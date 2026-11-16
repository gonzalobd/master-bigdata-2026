from kafka import KafkaProducer
import time

producer = KafkaProducer(bootstrap_servers="localhost:9092")

for i in range(10):
    mensaje = f"Hola Kafka {i}"
    producer.send("mi_topic", mensaje.encode("utf-8"))
    print(f"Enviado: {mensaje}")
    time.sleep(1)

producer.flush()
producer.close()