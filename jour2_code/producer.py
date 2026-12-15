#!/usr/bin/env python3
"""Récupère les flux GBFS Vélib', les affiche et les publie dans Kafka."""

from datetime import datetime, timezone
import json
import os
import time

from confluent_kafka import Producer
import requests

KAFKA_CONFIG = {
    # Adresse du broker Kafka (à adapter si ton port exposé sur OrbStack est différent)
    "bootstrap.servers": "localhost:9092",
    "client.id": "tp-bigdata-api-collector",
    "acks": "all",
}

TOPIC_STATUS = "velib-station-status"
TOPIC_INFO = "velib-station-information"

BASE_URL = "https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole"
STATUS_URL = f"{BASE_URL}/station_status.json"
INFO_URL = f"{BASE_URL}/station_information.json"

REFRESH_SECONDS = 60
MAX_STATIONS = 20
TIMEOUT_SECONDS = 20


def fetch_json(url):
    response = requests.get(url, timeout=TIMEOUT_SECONDS)
    response.raise_for_status()
    return response.json()


def as_int(value, default=0):
    try:
        return int(value or 0)
    except (TypeError, ValueError):
        return default


def bike_types(station):
    """Retourne les nombres de vélos électriques et mécaniques."""
    electric = mechanical = 0
    for item in station.get("num_bikes_available_types", []) or []:
        electric += as_int(item.get("ebike"))
        mechanical += as_int(item.get("mechanical"))
    return electric, mechanical


def clear_screen():
    os.system("cls" if os.name == "nt" else "clear")


def publish_stations(producer, topic, source_name, stations, feed_last_updated):
    """Envoie chaque station dans le topic Kafka indiqué."""
    if producer is None:
        return

    for station in stations:
        station_id = station.get("station_id")
        if station_id is None:
            continue

        payload = {
            "source": source_name,
            "ingested_at": datetime.now(timezone.utc).isoformat(),
            "feed_last_updated": feed_last_updated,
            "station": station,
        }

        producer.produce(
            topic=topic,
            key=str(station_id).encode("utf-8"),
            value=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        )
        producer.poll(0)

    producer.flush()


def display(status_payload, info_payload):
    status_stations = status_payload.get("data", {}).get("stations", [])
    info_stations = info_payload.get("data", {}).get("stations", [])

    # Jointure d'affichage uniquement : aucune transformation ou sauvegarde.
    info_by_id = {str(s.get("station_id")): s for s in info_stations}

    total_bikes = sum(as_int(s.get("num_bikes_available")) for s in status_stations)
    total_docks = sum(as_int(s.get("num_docks_available")) for s in status_stations)
    total_electric = sum(bike_types(s)[0] for s in status_stations)
    total_mechanical = sum(bike_types(s)[1] for s in status_stations)

    clear_screen()
    print("=" * 112)
    print("                 VÉLIB' MÉTROPOLE — CONSULTATION DES API OPEN DATA")
    print("=" * 112)
    print("Date de consultation :", datetime.now().strftime("%d/%m/%Y %H:%M:%S"))
    print(f"Stations dans station_status.json      : {len(status_stations)}")
    print(f"Stations dans station_information.json : {len(info_stations)}")
    print()
    print("INDICATEURS GLOBAUX (flux station_status)")
    print("-" * 112)
    print(f"Vélos disponibles       : {total_bikes}")
    print(f"  Électriques           : {total_electric}")
    print(f"  Mécaniques            : {total_mechanical}")
    print(f"Bornettes disponibles  : {total_docks}")
    print()
    print(f"APERÇU DES {min(MAX_STATIONS, len(status_stations))} STATIONS")
    print("-" * 112)
    print(
        f"{'STATION ID':<15}{'NOM':<39}{'VÉLOS':>7}"
        f"{'ÉLECT.':>8}{'MÉCA.':>8}{'BORN.':>8}{'CAPACITÉ':>10}"
    )
    print("-" * 112)

    # Tri par nombre de vélos disponibles pour faciliter la lecture de l'aperçu.
    ordered = sorted(
        status_stations,
        key=lambda s: as_int(s.get("num_bikes_available")),
        reverse=True,
    )
    for station in ordered[:MAX_STATIONS]:
        station_id = str(station.get("station_id", "N/A"))
        info = info_by_id.get(station_id, {})
        name = str(info.get("name", "Nom non disponible")).replace("\n", " ")
        if len(name) > 37:
            name = name[:34] + "..."
        electric, mechanical = bike_types(station)
        print(
            f"{station_id:<15}{name:<39}"
            f"{as_int(station.get('num_bikes_available')):>7}"
            f"{electric:>8}{mechanical:>8}"
            f"{as_int(station.get('num_docks_available')):>8}"
            f"{as_int(info.get('capacity')):>10}"
        )

    print("-" * 112)
    print("Source 1 :", STATUS_URL)
    print("Source 2 :", INFO_URL)
    print(f"Actualisation dans {REFRESH_SECONDS} secondes — CTRL+C pour arrêter.")


def main(producer=None):
    print("Démarrage de la consultation des API Vélib'...")
    while True:
        try:
            status_payload = fetch_json(STATUS_URL)
            info_payload = fetch_json(INFO_URL)

            publish_stations(
                producer=producer,
                topic=TOPIC_STATUS,
                source_name="station_status",
                stations=status_payload.get("data", {}).get("stations", []),
                feed_last_updated=status_payload.get("last_updated"),
            )
            publish_stations(
                producer=producer,
                topic=TOPIC_INFO,
                source_name="station_information",
                stations=info_payload.get("data", {}).get("stations", []),
                feed_last_updated=info_payload.get("last_updated"),
            )

            display(status_payload, info_payload)
            time.sleep(REFRESH_SECONDS)
        except requests.RequestException as exc:
            print(f"\nErreur lors de l'appel à l'API : {exc}")
            print("Nouvelle tentative dans 15 secondes...")
            time.sleep(15)
        except (KeyError, TypeError, ValueError) as exc:
            print(f"\nErreur lors de la lecture du JSON : {exc}")
            print("Nouvelle tentative dans 15 secondes...")
            time.sleep(15)
        except KeyboardInterrupt:
            print("\nArrêt de la consultation.")
            break
    if producer is not None:
        producer.flush()


if __name__ == "__main__":
    try:
        main(producer=Producer(KAFKA_CONFIG))
    except KeyboardInterrupt:
        print("\nArrêt de la consultation.")