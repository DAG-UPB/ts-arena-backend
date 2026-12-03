"""Open-Meteo plugin: model weather at points, as a forecast or for the recent past.

Source: Open-Meteo (https://open-meteo.com), CC BY 4.0.
`kind: forecast` stores the latest forecast from this hour to `horizon_hours`; older
forecasts are not served, so the history of those series is what this plugin has archived.
`kind: past` stores the model values for the hours before now, re-reading at least
`lookback_hours` so that values revised by later model runs are replaced. They are model
output, not station measurements.
"""

import asyncio
import logging
import math
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

import requests

from src.plugins.base_plugin import MultiSeriesPlugin, TimeSeriesDefinition
from src.repositories.time_series_scd2_repository import MAX_PUBLISH_LEAD

logger = logging.getLogger(__name__)

DEFAULT_BASE_URL = "https://api.open-meteo.com"
DEFAULT_HORIZON_HOURS = 48
DEFAULT_LOOKBACK_HOURS = 72
KINDS = ("forecast", "past")
# Response block per resolution, and its steps per hour.
RESOLUTIONS = {"hourly": 1, "minutely_15": 4}
# Limits of the API.
MAX_HORIZON_HOURS = 384
MAX_PAST_HOURS = 2232
MAX_LOCATIONS_PER_REQUEST = 50

Location = Tuple[float, float]


def location_points(
    payload: Dict[str, Any], fields: List[str], resolution: str = "hourly"
) -> Dict[str, List[Dict[str, Any]]]:
    """Per field, the points of one location in a /v1/forecast response. Nulls are dropped."""
    block = payload.get(resolution) or {}
    stamps = [
        datetime.fromtimestamp(t, timezone.utc).isoformat() for t in block.get("time", [])
    ]
    points: Dict[str, List[Dict[str, Any]]] = {}
    for f in fields:
        values = block.get(f) or []
        points[f] = [
            {"ts": ts, "value": float(v)} for ts, v in zip(stamps, values) if v is not None
        ]
    return points


def _as_utc(value: str) -> datetime:
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


class OpenMeteoPlugin(MultiSeriesPlugin):
    """One request for many locations; each series is one field at one location."""

    def __init__(
        self,
        group_id: str,
        request_params: Dict[str, Any],
        series_definitions: List[TimeSeriesDefinition],
        schedule: str,
    ):
        super().__init__(group_id, request_params, series_definitions, schedule)
        self.kind = request_params.get("kind", "forecast")
        if self.kind not in KINDS:
            raise ValueError(f"kind must be one of {KINDS}, got {self.kind!r}")
        self.resolution = request_params.get("resolution", "hourly")
        if self.resolution not in RESOLUTIONS:
            raise ValueError(f"resolution must be one of {tuple(RESOLUTIONS)}, got {self.resolution!r}")
        self.base_url = request_params.get("base_url", DEFAULT_BASE_URL).rstrip("/")
        self.horizon_hours = int(request_params.get("horizon_hours", DEFAULT_HORIZON_HOURS))
        if not 0 < self.horizon_hours <= MAX_HORIZON_HOURS:
            raise ValueError(f"horizon_hours must be within 1..{MAX_HORIZON_HOURS}")
        if timedelta(hours=self.horizon_hours) > MAX_PUBLISH_LEAD:
            # The SCD2 upsert only finds current versions written within MAX_PUBLISH_LEAD of ts.
            raise ValueError(f"horizon_hours must not exceed {MAX_PUBLISH_LEAD}")
        self.lookback_hours = int(request_params.get("lookback_hours", DEFAULT_LOOKBACK_HOURS))
        if not 0 < self.lookback_hours <= MAX_PAST_HOURS:
            raise ValueError(f"lookback_hours must be within 1..{MAX_PAST_HOURS}")
        self.session = requests.Session()

    def _steps(self, now: datetime, start_date: Optional[str]) -> Tuple[int, int]:
        """Number of steps to request before now and from now on."""
        per_hour = RESOLUTIONS[self.resolution]
        if self.kind == "forecast":
            return 0, self.horizon_hours * per_hour + 1
        hours = self.lookback_hours
        if start_date:
            hours = max(hours, math.ceil((now - _as_utc(start_date)) / timedelta(hours=1)))
        return min(hours, MAX_PAST_HOURS) * per_hour, 0

    def _fetch_locations(
        self, locations: List[Location], fields: List[str], past: int, ahead: int
    ) -> List[Dict[str, Any]]:
        suffix = "hours" if self.resolution == "hourly" else self.resolution
        response = self.session.get(
            f"{self.base_url}/v1/forecast",
            params={
                "latitude": ",".join(str(lat) for lat, _ in locations),
                "longitude": ",".join(str(lon) for _, lon in locations),
                self.resolution: ",".join(fields),
                f"past_{suffix}": past,
                f"forecast_{suffix}": ahead,
                "timeformat": "unixtime",
                "timezone": "UTC",
                "temperature_unit": "celsius",
                "wind_speed_unit": "kmh",
            },
            timeout=60,
        )
        if response.status_code >= 400:
            try:
                reason = response.json().get("reason")
            except ValueError:
                reason = response.text[:200]
            raise RuntimeError(f"Open-Meteo answered {response.status_code}: {reason}")
        payload = response.json()
        # A single location comes back as an object, several as a list in request order.
        payloads = payload if isinstance(payload, list) else [payload]
        if len(payloads) != len(locations):
            raise RuntimeError(f"asked for {len(locations)} locations, got {len(payloads)}")
        return payloads

    def _fetch_all(
        self, now: datetime, start_date: Optional[str] = None
    ) -> Dict[str, List[Dict[str, Any]]]:
        past, ahead = self._steps(now, start_date)

        by_location: Dict[Location, List[TimeSeriesDefinition]] = {}
        for series in self._series_definitions:
            f = series.extract_filter
            by_location.setdefault((float(f["latitude"]), float(f["longitude"])), []).append(series)
        fields = sorted({s.extract_filter["field"] for s in self._series_definitions})
        locations = list(by_location)

        result: Dict[str, List[Dict[str, Any]]] = {}
        for i in range(0, len(locations), MAX_LOCATIONS_PER_REQUEST):
            chunk = locations[i:i + MAX_LOCATIONS_PER_REQUEST]
            try:
                payloads = self._fetch_locations(chunk, fields, past, ahead)
            except Exception as e:
                logger.warning(f"[{self._group_id}] Request for {len(chunk)} locations failed: {e}")
                continue
            for location, payload in zip(chunk, payloads):
                points = location_points(payload, fields, self.resolution)
                for series in by_location[location]:
                    result[series.unique_id] = points[series.extract_filter["field"]]
        if locations and not result:
            raise RuntimeError("all requests failed")
        return result

    async def get_historical_data_multi(
        self, start_date: str, end_date: Optional[str] = None
    ) -> Dict[str, List[Dict[str, Any]]]:
        # Forecasts ignore start_date: only the latest forecast is served.
        loop = asyncio.get_event_loop()
        return await loop.run_in_executor(
            None, self._fetch_all, datetime.now(timezone.utc), start_date
        )
