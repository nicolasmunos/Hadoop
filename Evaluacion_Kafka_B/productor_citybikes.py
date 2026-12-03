import json
import os
import time
from datetime import datetime, timezone
import requests
from kafka import KafkaProducer

CITYBIKES_URL = "https://api.citybik.es/gbfs/2/bicing/station_status.json"
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
GITHUB_USER = os.getenv("GITHUB_USER", "nicolasmunos")
TOPIC = os.getenv("KAFKA_TOPIC", f"bicing_abastecimiento_{GITHUB_USER}")
POLL_INTERVAL_SEC = int(os.getenv("POLL_INTERVAL_SEC", "15"))
MAX_ITERATIONS = int(os.getenv("MAX_ITERATIONS", "2"))


def build_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=[s.strip() for s in BOOTSTRAP_SERVERS.split(",") if s.strip()],
        key_serializer=lambda k: str(k).encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        acks="all",
        retries=3,
    )


def fetch_and_publish(producer: KafkaProducer, cycle: int) -> int:
    resp = requests.get(CITYBIKES_URL, timeout=20)
    resp.raise_for_status()
    payload = resp.json()

    stations = payload.get("data", {}).get("stations", [])
    poll_ts = datetime.now(timezone.utc).isoformat()

    sent_count = 0
    for st in stations:
        station_id = st.get("station_id")
        if station_id is None:
            continue

        msg = {
            "station_id": str(station_id),
            "num_bikes_available": int(st.get("num_bikes_available", 0)),
            "num_docks_available": int(st.get("num_docks_available", 0)),
            "last_reported": int(st.get("last_reported", 0)),
            "ingested_at_utc": poll_ts,
            "cycle": cycle,
        }

        meta = producer.send(TOPIC, key=str(station_id), value=msg).get(timeout=15)
        if sent_count < 3 or sent_count % 150 == 0:
            print(
                f"[ciclo={cycle}] station_id={station_id} "
                f"bikes={msg['num_bikes_available']} last_reported={msg['last_reported']} "
                f"-> topic={meta.topic} partition={meta.partition} offset={meta.offset}"
            )
        sent_count += 1

    producer.flush()
    return sent_count


def main() -> None:
    producer = build_producer()
    print(f"Publicando en tópico='{TOPIC}' desde '{CITYBIKES_URL}' ({BOOTSTRAP_SERVERS})")
    try:
        iteration = 0
        while MAX_ITERATIONS <= 0 or iteration < MAX_ITERATIONS:
            iteration += 1
            count = fetch_and_publish(producer, iteration)
            print(f"Ciclo {iteration} completado: {count} estaciones publicadas.")
            if MAX_ITERATIONS > 0 and iteration >= MAX_ITERATIONS:
                break
            time.sleep(POLL_INTERVAL_SEC)
    finally:
        producer.close()


if __name__ == "__main__":
    main()
