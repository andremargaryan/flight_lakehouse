from __future__ import annotations

import argparse
import json
import os
import signal
import sys
import time
from datetime import datetime, timezone

import requests
from confluent_kafka import Producer
from dotenv import load_dotenv

load_dotenv()

OPENSKY_URL = "https://opensky-network.org/api/states/all"

STATE_FIELDS = [
    "icao24",
    "callsign",
    "origin_country",
    "time_position",
    "last_contact",
    "longitude",
    "latitude",
    "baro_altitude",
    "on_ground",
    "velocity",
    "true_track",
    "vertical_rate",
    "sensors",
    "geo_altitude",
    "squawk",
    "spi",
    "position_source",
]


def get_bbox() -> dict[str, float]:
    return {
        "lamin": float(os.getenv("OPENSKY_BBOX_LAMIN", "41.0")),
        "lomin": float(os.getenv("OPENSKY_BBOX_LOMIN", "-5.5")),
        "lamax": float(os.getenv("OPENSKY_BBOX_LAMAX", "51.5")),
        "lomax": float(os.getenv("OPENSKY_BBOX_LOMAX", "9.8")),
    }


def fetch_states(session: requests.Session) -> tuple[int, list[list]]:
    resp = session.get(OPENSKY_URL, params=get_bbox(), timeout=30)
    resp.raise_for_status()
    payload = resp.json()
    return payload.get("time", 0), payload.get("states") or []


def to_record(state: list, server_time: int) -> dict:
    record = dict(zip(STATE_FIELDS, state, strict=False))
    callsign = record.get("callsign")
    record["callsign"] = callsign.strip() if isinstance(callsign, str) else None
    record["server_time"] = server_time
    record["ingestion_ts"] = datetime.now(timezone.utc).isoformat()
    return record


def build_producer() -> Producer:
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
    return Producer(
        {
            "bootstrap.servers": bootstrap,
            "client.id": "opensky-producer",
            "linger.ms": 50,
            "compression.type": "snappy",
        }
    )


def _delivery_report(err, msg) -> None:
    if err is not None:
        print(f"echec livraison: {err}", file=sys.stderr)


def produce_cycle(producer: Producer, session: requests.Session, topic: str) -> int:
    server_time, states = fetch_states(session)
    count = 0
    for state in states:
        record = to_record(state, server_time)
        key = record.get("icao24") or ""
        producer.produce(
            topic,
            key=key.encode(),
            value=json.dumps(record).encode(),
            callback=_delivery_report,
        )
        count += 1
    producer.flush(10)
    return count


def main() -> None:
    parser = argparse.ArgumentParser(description="Producer OpenSky -> Kafka")
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--interval", type=int, default=15)
    args = parser.parse_args()

    topic = os.getenv("KAFKA_TOPIC_POSITIONS", "flight-positions")
    producer = build_producer()
    session = requests.Session()

    stop = {"flag": False}
    signal.signal(signal.SIGINT, lambda *_: stop.__setitem__("flag", True))
    signal.signal(signal.SIGTERM, lambda *_: stop.__setitem__("flag", True))

    print(f"Producer demarre -> topic '{topic}'")
    while not stop["flag"]:
        try:
            n = produce_cycle(producer, session, topic)
            print(f"  [{datetime.now():%H:%M:%S}] {n} avions publies")
        except requests.RequestException as exc:
            print(f"  erreur API OpenSky: {exc}", file=sys.stderr)
        if args.once:
            break
        time.sleep(args.interval)

    producer.flush(10)
    print("Producer arrete.")


if __name__ == "__main__":
    main()
