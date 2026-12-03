"""Open-Meteo plugin: forecast and past kept apart, one request for all locations."""

import datetime as dt
from pathlib import Path

import pytest

from src.plugins.base_plugin import TimeSeriesDefinition
from src.plugins.data_sources import openmeteo_plugin
from src.plugins.data_sources.openmeteo_plugin import OpenMeteoPlugin, location_points
from src.scheduler.plugin_loader import PluginLoader

UTC = dt.timezone.utc
SOURCES = Path(__file__).resolve().parents[1] / "src/plugins/configs/sources.yaml"
NOW = dt.datetime(2026, 12, 3, 9, 6, 31, tzinfo=UTC)
T0 = int(dt.datetime(2026, 12, 3, 9, tzinfo=UTC).timestamp())

HELSINKI = (60.17, 24.94)
ALBANY = (42.65, -73.76)


def _payload(block, values, start=T0, step=3600):
    n = max((len(v) for v in values.values()), default=0)
    return {block: {"time": [start + i * step for i in range(n)], **values}}


def _series(uid, location, field):
    return TimeSeriesDefinition(
        unique_id=uid, name=uid, description="", frequency="1 hour", unit="",
        domain="weather", category="x",
        extract_filter={"latitude": location[0], "longitude": location[1], "field": field},
    )


def _plugin(kind, **params):
    series = [
        _series("t_h", HELSINKI, "temperature_2m"),
        _series("w_h", HELSINKI, "wind_speed_100m"),
        _series("t_a", ALBANY, "temperature_2m"),
    ]
    return OpenMeteoPlugin("g", {"kind": kind, **params}, series, "30 minutes")


def _record_calls(plugin, payloads):
    calls = []

    def fake_fetch(locations, fields, past, ahead):
        calls.append((locations, fields, past, ahead))
        return payloads

    plugin._fetch_locations = fake_fetch
    return calls


class _Response:
    def __init__(self, body, status=200):
        self._body, self.status_code, self.text = body, status, str(body)

    def json(self):
        return self._body


class _Session:
    def __init__(self, response):
        self.response, self.requests = response, []

    def get(self, url, params, timeout):
        self.requests.append((url, params))
        return self.response


def test_points_carry_utc_timestamps_and_drop_nulls():
    payload = _payload("hourly", {"temperature_2m": [1.5, None, 3], "shortwave_radiation": [None, 0, 12.0]})
    points = location_points(payload, ["temperature_2m", "shortwave_radiation"])
    assert points["temperature_2m"] == [
        {"ts": "2026-12-03T09:00:00+00:00", "value": 1.5},
        {"ts": "2026-12-03T11:00:00+00:00", "value": 3.0},
    ]
    assert [p["value"] for p in points["shortwave_radiation"]] == [0.0, 12.0]


def test_points_of_a_missing_field_or_block_are_empty():
    payload = _payload("hourly", {"temperature_2m": [1.5]})
    assert location_points(payload, ["wind_speed_100m"]) == {"wind_speed_100m": []}
    assert location_points(payload, ["temperature_2m"], "minutely_15") == {"temperature_2m": []}


@pytest.mark.parametrize("params", [
    {"kind": "nowcast"},
    {"kind": "forecast", "resolution": "daily"},
    {"kind": "forecast", "horizon_hours": 385},
    {"kind": "forecast", "horizon_hours": 0},
    {"kind": "past", "lookback_hours": 2233},
])
def test_invalid_parameters_are_rejected(params):
    with pytest.raises(ValueError):
        OpenMeteoPlugin("g", params, [], "30 minutes")


def test_forecast_asks_for_the_horizon_from_this_hour_once_for_all_locations():
    plugin = _plugin("forecast", horizon_hours=48)
    calls = _record_calls(plugin, [
        _payload("hourly", {"temperature_2m": [7.0], "wind_speed_100m": [30.0]}),
        _payload("hourly", {"temperature_2m": [-2.0], "wind_speed_100m": [11.0]}),
    ])
    result = plugin._fetch_all(NOW, "2026-11-01T00:00:00")
    assert calls == [([HELSINKI, ALBANY], ["temperature_2m", "wind_speed_100m"], 0, 49)]
    assert result == {
        "t_h": [{"ts": "2026-12-03T09:00:00+00:00", "value": 7.0}],
        "w_h": [{"ts": "2026-12-03T09:00:00+00:00", "value": 30.0}],
        "t_a": [{"ts": "2026-12-03T09:00:00+00:00", "value": -2.0}],
    }


def test_past_reaches_back_to_start_date():
    plugin = _plugin("past", lookback_hours=72)
    calls = _record_calls(plugin, [_payload("hourly", {}), _payload("hourly", {})])
    plugin._fetch_all(NOW, "2026-11-03T09:06:31")
    assert calls[0][2:] == (720, 0)


def test_past_reaches_back_at_least_the_lookback():
    plugin = _plugin("past", lookback_hours=72)
    calls = _record_calls(plugin, [_payload("hourly", {}), _payload("hourly", {})])
    plugin._fetch_all(NOW, "2026-12-02T09:06:31")
    assert calls[0][2:] == (72, 0)


def test_past_is_capped_at_what_the_api_serves():
    plugin = _plugin("past")
    calls = _record_calls(plugin, [_payload("hourly", {}), _payload("hourly", {})])
    plugin._fetch_all(NOW, "2025-01-01T00:00:00")
    assert calls[0][2:] == (2232, 0)


def test_quarter_hour_resolution_counts_steps_and_reads_its_block():
    plugin = _plugin("forecast", horizon_hours=24, resolution="minutely_15")
    block = _payload("minutely_15", {"temperature_2m": [1.0, 2.0], "wind_speed_100m": [5.0, 6.0]}, step=900)
    calls = _record_calls(plugin, [block, block])
    result = plugin._fetch_all(NOW)
    assert calls[0][2:] == (0, 97)
    assert [p["ts"] for p in result["t_h"]] == ["2026-12-03T09:00:00+00:00", "2026-12-03T09:15:00+00:00"]
    assert _plugin("past", lookback_hours=6, resolution="minutely_15")._steps(NOW, None) == (24, 0)


def test_request_parameters():
    plugin = _plugin("past", lookback_hours=72)
    plugin.session = _Session(_Response([_payload("hourly", {}), _payload("hourly", {})]))
    plugin._fetch_locations([HELSINKI, ALBANY], ["temperature_2m", "wind_speed_100m"], 72, 0)
    url, params = plugin.session.requests[0]
    assert url == "https://api.open-meteo.com/v1/forecast"
    assert params["latitude"] == "60.17,42.65"
    assert params["longitude"] == "24.94,-73.76"
    assert params["hourly"] == "temperature_2m,wind_speed_100m"
    assert (params["past_hours"], params["forecast_hours"]) == (72, 0)
    assert (params["timeformat"], params["timezone"]) == ("unixtime", "UTC")

    plugin = _plugin("forecast", resolution="minutely_15")
    plugin.session = _Session(_Response(_payload("minutely_15", {})))
    plugin._fetch_locations([HELSINKI], ["temperature_2m"], 0, 193)
    params = plugin.session.requests[0][1]
    assert params["minutely_15"] == "temperature_2m"
    assert (params["past_minutely_15"], params["forecast_minutely_15"]) == (0, 193)


def test_single_location_answer_is_an_object():
    plugin = _plugin("forecast")
    plugin.session = _Session(_Response(_payload("hourly", {"temperature_2m": [1.0]})))
    payloads = plugin._fetch_locations([HELSINKI], ["temperature_2m"], 0, 49)
    assert len(payloads) == 1


def test_api_error_carries_the_reason():
    plugin = _plugin("forecast")
    plugin.session = _Session(_Response({"error": True, "reason": "Daily API request limit exceeded."}, 429))
    with pytest.raises(RuntimeError, match="429.*limit exceeded"):
        plugin._fetch_locations([HELSINKI], ["temperature_2m"], 0, 49)


def test_answer_with_a_different_number_of_locations_is_rejected():
    plugin = _plugin("forecast")
    plugin.session = _Session(_Response([_payload("hourly", {})]))
    with pytest.raises(RuntimeError):
        plugin._fetch_locations([HELSINKI, ALBANY], ["temperature_2m"], 0, 49)


def test_failed_request_is_skipped_and_the_rest_is_kept(monkeypatch):
    monkeypatch.setattr(openmeteo_plugin, "MAX_LOCATIONS_PER_REQUEST", 1)
    plugin = _plugin("forecast")

    def fake_fetch(locations, fields, past, ahead):
        if locations == [HELSINKI]:
            raise ConnectionError("boom")
        return [_payload("hourly", {"temperature_2m": [3.0]})]

    plugin._fetch_locations = fake_fetch
    assert set(plugin._fetch_all(NOW)) == {"t_a"}


def test_all_requests_failing_raises_for_the_retry():
    plugin = _plugin("past")

    def fake_fetch(locations, fields, past, ahead):
        raise ConnectionError("boom")

    plugin._fetch_locations = fake_fetch
    with pytest.raises(RuntimeError):
        plugin._fetch_all(NOW)


def test_shipped_config_pairs_past_with_forecasts():
    plugins = PluginLoader(str(SOURCES)).load_multi_series_plugins()
    past = plugins["openmeteo-past"]
    fc = plugins["openmeteo-forecast"]
    assert (past.kind, fc.kind) == ("past", "forecast")
    assert past.lookback_hours >= 48
    assert all(s.imputation_policy == "none" for s in past.get_series_definitions())

    def keys(group, prefix):
        out = {}
        for s in group.get_series_definitions():
            assert s.unique_id.startswith(prefix + "_") and s.unique_id.endswith("_1h")
            assert s.domain == "weather"
            assert s.frequency == "1 hour"
            assert "Open-Meteo.com, CC BY 4.0" in s.description
            f = s.extract_filter
            assert -90 <= f["latitude"] <= 90 and -180 <= f["longitude"] <= 180
            out[s.unique_id[len(prefix):]] = (f["latitude"], f["longitude"], f["field"])
        assert len(out) == len(group.get_series_definitions())
        return out

    past_keys = keys(past, "openmeteo_past")
    assert past_keys == keys(fc, "fc_openmeteo")
    assert len(past_keys) == 78
    assert {f for _, _, f in past_keys.values()} == {"temperature_2m", "wind_speed_100m", "shortwave_radiation"}
    assert all("not a station measurement" in s.description for s in past.get_series_definitions())
