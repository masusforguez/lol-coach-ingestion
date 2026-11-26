import json

from ingestion import run


def test_status_command_on_empty_lake(tmp_path, capsys):
    lake = tmp_path / "lake"
    state = tmp_path / "state"
    run.main(["status", "--lake", str(lake), "--state", str(state)])
    out = capsys.readouterr().out
    assert "lake_exists: False" in out
    assert "(sin datos)" in out
    assert '"exists": false' in out.lower()


def test_status_command_reports_fetcher_state(tmp_path, capsys):
    lake = tmp_path / "lake"
    state = tmp_path / "state"
    state.mkdir()
    (state / "fetcher.json").write_text(json.dumps({
        "matches": 123, "matches_id": "EUW1_1", "pro": 10, "video": 20, "pending_timelines": ["a", "b"]
    }))
    run.main(["status", "--lake", str(lake), "--state", str(state)])
    out = capsys.readouterr().out
    assert '"pending_timelines": 2' in out
    assert '"matches_cursor": 123' in out
