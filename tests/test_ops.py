"""PASO 6 - Operaciones que orquesta Airflow, probadas sin Airflow.

La lógica del DAG vive en `ingestion.ops` justamente para poder probarla aquí:
estas pruebas corren con la API sintética real, igual que el resto del proyecto.
"""
import pytest

from ingestion import ops


def test_api_health_reports_the_source_is_up(api):
    assert ops.api_health(api.url)["status"] == 200


def test_api_health_fails_on_a_dead_source():
    with pytest.raises(Exception):
        ops.api_health("http://127.0.0.1:1", timeout=2)


def test_advance_clock_moves_the_simulated_time(api):
    before = api.state()["sim_now_ms"]
    ops.advance_clock(api.url, 120, admin_token=api.settings.admin_token)
    assert api.state()["sim_now_ms"] - before == 120 * 60 * 1000


def test_advance_clock_with_zero_minutes_does_nothing(api):
    before = api.state()["sim_now_ms"]
    assert ops.advance_clock(api.url, 0, admin_token=api.settings.admin_token)["advanced_minutes"] == 0
    assert api.state()["sim_now_ms"] == before


def test_advance_clock_surfaces_a_bad_token(api):
    with pytest.raises(RuntimeError):
        ops.advance_clock(api.url, 10, admin_token="token-equivocado")


def test_ingest_then_digest_sees_the_rows(api, tmp_path):
    lake, state = tmp_path / "lake", str(tmp_path / "state")
    ops.ingest_direct(api.url, lake, state, sources=("riot",), max_timelines=0)
    digest = ops.lake_digest(str(lake))
    assert digest["counts"]["silver_matches"] == api.state()["visible_matches"]
    assert digest["counts"]["silver_participants"] == 10 * api.state()["visible_matches"]


def test_verify_ingest_rejects_an_empty_lake(tmp_path):
    """Una tarea verde no basta: si no hay datos, la verificación debe fallar."""
    digest = ops.lake_digest(str(tmp_path / "vacio"))
    with pytest.raises(ValueError, match="no cargó partidas"):
        ops.verify_ingest(digest)


def test_verify_ingest_accepts_a_load_with_data(api, tmp_path):
    lake = tmp_path / "lake"
    ops.ingest_direct(api.url, lake, str(tmp_path / "state"), sources=("riot",), max_timelines=0)
    result = ops.verify_ingest(ops.lake_digest(str(lake)))
    assert result["ok"] is True
    assert result["matches"] == api.state()["visible_matches"]


def test_full_dag_sequence_is_runnable(api, tmp_path):
    """La secuencia exacta del DAG, sin Airflow: si esto funciona, las tareas existen
    y hacen lo que dicen. (Airflow no se instala en Windows, así que el DAG en sí
    solo se valida en el lint de CI.)"""
    lake, state = tmp_path / "lake", str(tmp_path / "state")
    ops.api_health(api.url)
    ops.advance_clock(api.url, 120, admin_token=api.settings.admin_token)
    ops.ingest_direct(api.url, lake, state, sources=("riot",), max_timelines=0)
    result = ops.verify_ingest(ops.lake_digest(str(lake)))
    assert result["matches"] > 0
