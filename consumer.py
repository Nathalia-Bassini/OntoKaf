from confluent_kafka import Consumer, KafkaError
from config import Config
import json


def create_consumer() -> Consumer:
    conf = {
        "bootstrap.servers": getattr(Config, "KAFKA_BOOTSTRAP_SERVERS", "10.145.80.61:9092"),
        "group.id": getattr(Config, "KAFKA_GROUP_ID", "calma-nathalia-reader"),
        "auto.offset.reset": "latest",
        "enable.auto.commit": False,
    }
    consumer = Consumer(conf)
    consumer.subscribe([Config.KAFKA_EVENTS_TOPIC])
    return consumer


def parse_message(msg) -> dict | None:
    try:
        raw_value = msg.value()
        if not raw_value:
            return None
        payload = json.loads(raw_value.decode("utf-8"))
        return payload if isinstance(payload, dict) else None
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        print(f"Mensagem JSON inválida descartada: {exc}")
        return None


def handle_frame_event(data: dict) -> None:
    cam_id = data.get("camera_id")
    timestamp_in = data.get("timestamp_in")
    people_count = data.get("people_in_camera")
    global_id = data.get("global_id")
    obj_class = data.get("object_class")
    deepsort_info = data.get("deepsort") or {}
    speed = deepsort_info.get("speed_px_per_sec")

    # Depois ligar aqui a geração de instâncias RDF/OWL e a gravação no Neo4j
    print(
        f"[Cam: {cam_id}] Pessoas: {people_count} | "
        f"ID Global: {global_id} | Classe: {obj_class} | "
        f"Vel DeepSort: {speed} px/s | Momento: {timestamp_in}"
    )


def run() -> None:
    consumer = create_consumer()
    print(f"A aguardar mensagens do tópico '{Config.KAFKA_EVENTS_TOPIC}'...")

    try:
        while True:
            msg = consumer.poll(timeout=2.0)
            if msg is None:
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                print(f"Erro no Kafka: {msg.error()}")
                continue

            data = parse_message(msg)
            if data is None:
                consumer.commit(message=msg, asynchronous=False)
                continue

            handle_frame_event(data)
            consumer.commit(message=msg, asynchronous=False)

    except KeyboardInterrupt:
        print("Encerrando consumidor...")
    finally:
        consumer.close()

def main():
    run()
    return 0

if __name__ == "__main__":
    run()
