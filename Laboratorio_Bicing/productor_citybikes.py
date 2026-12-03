"""
productor_citybikes.py - Productor Kafka para el sistema Bicing de Barcelona.

Consulta periodicamente la API Citybikes (GBFS station_status) y publica cada
estacion como un mensaje JSON independiente, usando station_id como clave.
Muestra la particion y el offset de cada publicacion.

Uso (en la EC2, con el entorno virtual activo):
    python productor_citybikes.py                # 3 consultas, cada 60 s
    RONDAS=5 INTERVALO=90 python productor_citybikes.py

Variables de entorno opcionales:
    KAFKA_BOOTSTRAP_HOST  broker Kafka (por defecto 172.27.1.16:9092)
    KAFKA_TOPIC           topico (por defecto bicing_saturacion_<usuario>)
    RONDAS / INTERVALO    numero de consultas y segundos entre ellas
    KAFKA_ADV_NAME / KAFKA_IP
        Solo para este laboratorio: el broker anuncia el hostname interno de su
        contenedor, que la EC2 no resuelve. Si se definen, ese nombre se resuelve
        a la IP del contenedor SOLO dentro de este proceso (no toca /etc/hosts):
            export KAFKA_ADV_NAME=$(sudo docker exec kafka hostname)
            export KAFKA_IP=$(sudo docker inspect kafka --format '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}')
"""
import json
import os
import socket
import time
from datetime import datetime, timezone

import requests
from kafka import KafkaProducer

URL = "https://api.citybik.es/gbfs/2/bicing/station_status.json"
BROKER = os.getenv("KAFKA_BOOTSTRAP_HOST", "172.27.1.16:9092")
TOPICO = os.getenv("KAFKA_TOPIC", "bicing_saturacion_blopa-imtho")
RONDAS = int(os.getenv("RONDAS", "3"))
INTERVALO = int(os.getenv("INTERVALO", "60"))

# Resolucion local del hostname anunciado por el broker (ver docstring).
_ADV_NAME, _ADV_IP = os.getenv("KAFKA_ADV_NAME"), os.getenv("KAFKA_IP")
if _ADV_NAME and _ADV_IP:
    _original = socket.getaddrinfo

    def _resolver(host, *args, **kwargs):
        return _original(_ADV_IP if host == _ADV_NAME else host, *args, **kwargs)

    socket.getaddrinfo = _resolver
    print("[red] %s -> %s (solo en este proceso)" % (_ADV_NAME, _ADV_IP), flush=True)


def consultar_api():
    """Devuelve la lista de estaciones de la API Citybikes."""
    respuesta = requests.get(URL, timeout=20)
    respuesta.raise_for_status()
    return respuesta.json().get("data", {}).get("stations", [])


def a_registro(estacion, fecha_captura):
    """Extrae los campos requeridos; descarta estaciones incompletas."""
    station_id = estacion.get("station_id")
    docks = estacion.get("num_docks_available")
    reportado = estacion.get("last_reported")
    if station_id is None or docks is None or reportado is None:
        return None
    return {
        "station_id": str(station_id),
        "num_bikes_available": estacion.get("num_bikes_available"),
        "num_docks_available": int(docks),
        "last_reported": int(reportado),
        "fecha_captura": fecha_captura,
    }


def main():
    productor = KafkaProducer(
        bootstrap_servers=BROKER,
        key_serializer=lambda clave: clave.encode("utf-8"),
        value_serializer=lambda valor: json.dumps(valor, ensure_ascii=False).encode("utf-8"),
        acks="all",
    )
    total = 0
    try:
        for ronda in range(1, RONDAS + 1):
            fecha_captura = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            estaciones = consultar_api()
            print("=== Ronda %d/%d | %s | estaciones recibidas: %d | topico: %s ==="
                  % (ronda, RONDAS, fecha_captura, len(estaciones), TOPICO), flush=True)
            publicados = 0
            for estacion in estaciones:
                registro = a_registro(estacion, fecha_captura)
                if registro is None:
                    continue
                meta = productor.send(TOPICO, key=registro["station_id"], value=registro).get(timeout=20)
                publicados += 1
                print("Publicado: estacion=%s | docks=%d | last_reported=%d | particion=%d | offset=%d"
                      % (registro["station_id"], registro["num_docks_available"],
                         registro["last_reported"], meta.partition, meta.offset), flush=True)
            total += publicados
            print("Ronda %d: %d mensajes publicados" % (ronda, publicados), flush=True)
            if ronda < RONDAS:
                time.sleep(INTERVALO)
    finally:
        productor.flush()
        productor.close()
    print("Publicacion finalizada. Total de mensajes: %d" % total, flush=True)


if __name__ == "__main__":
    main()
