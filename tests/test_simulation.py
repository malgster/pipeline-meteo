import json
from datetime import datetime, timezone

import pytest

from pipeline import raw, simulation
from pipeline.cleaning import InvalidMeasure, parse_message

NOW = datetime(2026, 12, 14, 12, 0, tzinfo=timezone.utc)
TEMPLATES = {
    "paris": [{"station_id": "paris", "measured_at": "2026-12-01T00:00:00Z", "temperature_c": 5.0,
               "humidity_pct": 90, "precipitation_mm": 0.0, "wind_speed_kmh": 10.0}],
    "lyon": [{"station_id": "lyon", "measured_at": "2026-12-01T00:00:00Z", "temperature_c": 3.0,
              "humidity_pct": 70, "precipitation_mm": 0.1, "wind_speed_kmh": 4.0}],
}


def test_tick_messages_are_valid_and_stamped_now():
    messages = simulation.tick_messages(TEMPLATES, tick=3, now=NOW)
    assert [key for key, _ in messages] == ["lyon", "paris"]
    for key, value in messages:
        measure = parse_message(json.dumps(value).encode())
        assert measure.station_id == key
        assert measure.measured_at == NOW


@pytest.mark.parametrize("variant", range(simulation.INVALID_VARIANT_COUNT))
def test_every_injected_message_is_rejected(variant):
    payload = simulation.corrupt(TEMPLATES["paris"][0], variant)
    with pytest.raises(InvalidMeasure):
        parse_message(payload.encode())


def test_templates_fall_back_to_the_sample(tmp_path):
    response = {
        "utc_offset_seconds": 0,
        "hourly_units": {"temperature_2m": "°C", "relative_humidity_2m": "%",
                         "precipitation": "mm", "wind_speed_10m": "km/h"},
        "hourly": {"time": ["2026-12-01T01:00", "2026-12-01T00:00"], "temperature_2m": [4.0, 5.0],
                   "relative_humidity_2m": [90, 91], "precipitation": [0.0, 0.0], "wind_speed_10m": [3.0, 2.0]},
    }
    sample_dir = tmp_path / "sample"
    raw.write_records(sample_dir, [{"station_id": "paris", "response": response}], filename="history.jsonl")

    templates = simulation.load_templates(tmp_path / "raw", sample_dir)

    assert list(templates) == ["paris"]
    assert [c["measured_at"] for c in templates["paris"]] == ["2026-12-01T00:00:00Z", "2026-12-01T01:00:00Z"]


def test_no_history_at_all_is_an_error(tmp_path):
    with pytest.raises(RuntimeError, match="aucun historique"):
        simulation.load_templates(tmp_path / "raw", tmp_path / "sample")
