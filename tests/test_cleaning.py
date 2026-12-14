from datetime import datetime, timezone

import pytest

from pipeline.cleaning import (
    InvalidMeasure,
    InvalidResponse,
    deduplicate,
    from_current_response,
    from_hourly_response,
    parse_message,
    validate,
)

NOW = datetime(2026, 12, 14, 12, 0, tzinfo=timezone.utc)
UNITS = {
    "time": "iso8601",
    "temperature_2m": "°C",
    "relative_humidity_2m": "%",
    "precipitation": "mm",
    "wind_speed_10m": "km/h",
}


def candidate(**overrides) -> dict:
    base = {
        "station_id": "paris",
        "measured_at": "2026-12-14T10:00:00Z",
        "temperature_c": 11.1,
        "humidity_pct": 86,
        "precipitation_mm": 0.0,
        "wind_speed_kmh": 8.9,
    }
    return {**base, **overrides}


def hourly_response(**unit_overrides) -> dict:
    return {
        "utc_offset_seconds": 0,
        "hourly_units": {**UNITS, **unit_overrides},
        "hourly": {
            "time": ["2026-12-14T09:00", "2026-12-14T10:00", "2026-12-14T13:00"],
            "temperature_2m": [10.0, 11.0, 12.0],
            "relative_humidity_2m": [80, 81, 82],
            "precipitation": [0.0, 0.2, 0.0],
            "wind_speed_10m": [5.0, 6.0, 7.0],
        },
    }


def test_timestamps_are_normalized_to_utc():
    measure = validate(candidate(measured_at="2026-12-14T11:00:00+01:00"), NOW)
    assert measure.measured_at == datetime(2026, 12, 14, 10, 0, tzinfo=timezone.utc)
    assert measure.to_message()["measured_at"] == "2026-12-14T10:00:00Z"


def test_naive_timestamp_is_read_as_utc():
    assert validate(candidate(measured_at="2026-12-14T10:00"), NOW).measured_at.hour == 10


def test_missing_value_is_kept_as_null():
    assert validate(candidate(humidity_pct=None), NOW).humidity_pct is None


@pytest.mark.parametrize(
    ("overrides", "reason"),
    [
        ({"station_id": "atlantide"}, "station inconnue"),
        ({"station_id": ["paris"]}, "station inconnue"),
        ({"measured_at": "hier soir"}, "horodatage illisible"),
        ({"measured_at": None}, "horodatage absent"),
        ({"measured_at": "2026-12-15T10:00:00Z"}, "futur"),
        ({"humidity_pct": 150}, "hors plage"),
        ({"temperature_c": "chaud"}, "pas un nombre"),
        ({"temperature_c": True}, "pas un nombre"),
        ({"temperature_c": float("nan")}, "nombre fini"),
        ({"temperature_c": None, "humidity_pct": None, "precipitation_mm": None, "wind_speed_kmh": None},
         "aucune valeur"),
    ],
)
def test_invalid_measures_are_rejected_with_their_reason(overrides, reason):
    with pytest.raises(InvalidMeasure, match=reason):
        validate(candidate(**overrides), NOW)


def test_non_json_message_is_rejected():
    with pytest.raises(InvalidMeasure, match="non JSON"):
        parse_message(b"{pas du json")


def test_json_array_message_is_rejected():
    with pytest.raises(InvalidMeasure, match="objet JSON"):
        parse_message(b"[1, 2]")


def test_hourly_response_is_flattened_and_future_hours_dropped():
    candidates = from_hourly_response(hourly_response(), "paris", until=NOW)
    assert [c["measured_at"] for c in candidates] == ["2026-12-14T09:00:00Z", "2026-12-14T10:00:00Z"]
    assert candidates[1]["precipitation_mm"] == 0.2


def test_units_are_converted():
    first = from_hourly_response(hourly_response(temperature_2m="°F", wind_speed_10m="m/s"), "paris")[0]
    assert first["temperature_c"] == pytest.approx(-12.22, abs=0.01)
    assert first["wind_speed_kmh"] == pytest.approx(18.0)


def test_unknown_unit_rejects_the_whole_response():
    with pytest.raises(InvalidResponse, match="unité inconnue"):
        from_hourly_response(hourly_response(temperature_2m="K"), "paris")


def test_response_outside_utc_is_rejected():
    response = {**hourly_response(), "utc_offset_seconds": 3600}
    with pytest.raises(InvalidResponse, match="hors UTC"):
        from_hourly_response(response, "paris")


def test_current_response_becomes_a_valid_measure():
    response = {
        "utc_offset_seconds": 0,
        "current_units": UNITS,
        "current": {"time": "2026-12-14T10:30", "interval": 900, "temperature_2m": 11.1,
                    "relative_humidity_2m": 86, "precipitation": 0.0, "wind_speed_10m": 8.9},
    }
    measure = validate(from_current_response(response, "paris"), NOW)
    assert measure.measured_at == datetime(2026, 12, 14, 10, 30, tzinfo=timezone.utc)
    assert measure.temperature_c == 11.1


def test_duplicates_are_removed():
    measure = validate(candidate(), NOW)
    unique, duplicates = deduplicate([measure, measure])
    assert unique == [measure]
    assert duplicates == 1
