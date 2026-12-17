"""Operaciones de la ingesta como funciones normales, para orquestadores.

Airflow no funciona en Windows y arrastra una instalación pesada, así que el DAG
no puede ser el sitio donde viva la lógica: si estuviera ahí, no habría forma de
probarla en desarrollo. Este módulo contiene el trabajo real, sin depender de
Airflow, y `dags/lol_ingest_dag.py` solo encadena estas funciones.

Cada función devuelve un dict serializable: eso es lo que Airflow pasa entre
tareas (XCom) sin sorpresas.
"""
from __future__ import annotations

from pathlib import Path

from . import warehouse as wh
from .pipeline import Endpoints, run_direct

SILVER_VIEWS = [
    "silver_matches",
    "silver_participants",
    "silver_timeline_frames",
    "silver_timeline_events",
    "silver_pro_matches",
    "silver_videos",
]


def api_health(base_url: str, timeout: int = 30) -> dict:
    """Comprueba que la fuente responde antes de gastar peticiones en la ingesta.

    Un `/health` caído no se reintenta aquí: quien llama (el orquestador) decide
    cuántas veces y con qué espera.
    """
    from dlt.sources.helpers import requests

    try:
        r = requests.get(f"{base_url}/health", timeout=timeout)
    except requests.HTTPError as e:
        status = e.response.status_code if e.response is not None else "?"
        raise RuntimeError(f"{base_url}/health respondió {status}") from e
    return {"base_url": base_url, "status": r.status_code}


def advance_clock(base_url: str, minutes: int, admin_token: str, timeout: int = 30) -> dict:
    """Adelanta el reloj simulado de la API para que la siguiente pasada tenga datos nuevos.

    Contra una fuente real esto no existiría: el tiempo pasa solo. Aquí es lo que
    hace que una ejecución programada encuentre partidas que antes no estaban.
    """
    from dlt.sources.helpers import requests

    if minutes <= 0:
        return {"advanced_minutes": 0}
    try:
        r = requests.post(
            f"{base_url}/admin/clock/advance",
            params={"minutes": minutes},
            headers={"X-Admin-Token": admin_token},
            timeout=timeout,
        )
    except requests.HTTPError as e:
        status = e.response.status_code if e.response is not None else "?"
        raise RuntimeError(f"no se pudo avanzar el reloj ({status}); revisa el admin token") from e
    return {"advanced_minutes": minutes, **(r.json() or {})}


def ingest_direct(base_url: str, lake: str, state: str, page_size: int = 50,
                  max_timelines: int | None = None, sources=("riot", "provider", "video"),
                  riot_token: str | None = None, provider_token: str | None = None,
                  video_key: str | None = None) -> dict:
    """Una pasada de la ingesta dlt (modo directo) y un resumen de lo escrito.

    Los tokens se pasan explícitos y no se leen de `.dlt/secrets.toml`: mezclar
    una `base_url` local con las credenciales de Render daba 401 sin explicación.
    """
    ep = Endpoints(base_url=base_url)
    ep.riot_token = riot_token or ep.riot_token
    ep.provider_token = provider_token or ep.provider_token
    ep.video_key = video_key or ep.video_key
    run_direct(ep, lake, f"{state}/dlt", sources=sources, page_size=page_size,
               max_timelines=max_timelines)
    return {"lake": str(lake), "base_url": base_url, "sources": list(sources)}


def lake_digest(lake: str) -> dict:
    """Filas por vista silver. Sirve para comprobar el resultado, no para calcularlo."""
    con = wh.connect()
    views = wh.build_views(con, lake)
    counts = {v: con.execute(f"select count(*) from {v}").fetchall()[0][0]
              for v in SILVER_VIEWS if v in views}
    return {"lake": str(lake), "views": views, "counts": counts}


def verify_ingest(digest: dict, min_matches: int = 1) -> dict:
    """Falla si la pasada no dejó datos. Sin esto, un DAG verde puede no haber cargado nada.

    Es la diferencia entre "la tarea terminó" y "la ingesta funcionó".
    """
    counts = digest.get("counts", {})
    matches = counts.get("silver_matches", 0)
    if matches < min_matches:
        raise ValueError(
            f"la ingesta no cargó partidas: {matches} < {min_matches} en {digest.get('lake')}"
        )
    return {"ok": True, "matches": matches, "counts": counts}


def lake_exists(lake: str) -> bool:
    return Path(lake).exists()
