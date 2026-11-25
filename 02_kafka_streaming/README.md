## Instalación

#### Descarga y descomprime Kafka
```
cd ~/Downloads

wget https://archive.apache.org/dist/kafka/4.1.0/kafka_2.13-4.1.0.tgz 
```

#### Descomprime el tgz
```
tar -xzf kafka_2.13-4.1.0.tgz

cd kafka_2.13-4.1.0
```
## Arrancar un broker en local (modo KRaft)
Todo se ejecuta desde la carpeta kafka_2.13-4.1.0.

```
# 1) Genera un ID de clúster
KAFKA_CLUSTER_ID="$(bin/kafka-storage.sh random-uuid)"
# 2) Formatea el directorio de logs (solo la primera vez)
bin/kafka-storage.sh format --standalone -t $KAFKA_CLUSTER_ID -c config/server.properties
# 3) Arranca el broker (deja esta terminal abierta)
bin/kafka-server-start.sh config/server.properties
````

El broker escucha en localhost:9092.
Nos vamos a otra terminal, primero chequeamos que el servicio está corriendo:
```
ps aux | grep kafka
```
Crea un topic de prueba:

```
cd ~/Downloads/kafka_2.13-4.1.0
bin/kafka-topics.sh --create --topic mi_topic --bootstrap-server localhost:9092
```

Vemos que el topic se ha creado
```
bin/kafka-topics.sh --list --bootstrap-server localhost:9092
```

## Entorno de Python
Creamos un entorno virtual de python e instalamos la librería kafka para python:

```
cd ~ 
mkdir ~/kafka-python-demo && cd ~/kafka-python-demo
sudo apt install -y python3.14-venv
python3 -m venv venv
source venv/bin/activate
pip install kafka-python
```

## Código de ejemplo

Fichero producer.py
```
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
```


Fichero consumer.py
```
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
```

### Ejecutarlo
Con el broker arrancado y el entorno virtual activado en ambas terminales (`source venv/bin/activate`):

```
# Terminal A
python consumer.py
# Terminal B
python producer.py
``` 

Para cerrar el broker o el consumidor, basta con cerrar las terminales o pulsar `ctrl + c`
Al re-arrancar el broker, debemos eliminar los logs para empezar de forma limpia:

`rm -rf /tmp/kraft-combined-logs/`


# Pyspark streaming

Para arrancar los jobs de spark streaming, arrancar el broker de Kafka y ejecutar el productor serializado según las instrucciones, y en otra ventana ejecutar los jobs de pyspark con `spark-submit` indicando el package spark-sql-kafka:

```
cd <path de apache spark>

bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0 /<ruta al fichero>/pyspark_ventanas.py 
```


Más ejemplos en el repo oficial del máster:

https://github.com/gonzalobd/master-bigdata-2026/tree/main
