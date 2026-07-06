"""Pandera schemas enforcing the staging-zone contracts.

Records failing these checks are never dropped silently: callers catch
`pandera.errors.SchemaErrors` (lazy validation) and route the offending rows
to `staging/_rejects/` with the failure reason attached (see
`lake.quality.reject`).

Île-de-France bounding box used for lat/lon sanity checks: metropolitan
Paris and its inner suburbs sit roughly within lat [48.0, 49.5] and
lon [1.0, 4.0] — generous enough to tolerate GPS jitter without accepting
obviously wrong coordinates (e.g. swapped lat/lon, null-island 0,0).
"""

from __future__ import annotations

import pandera as pa
from pandera.typing import Series

_LAT_BOUNDS = (48.0, 49.5)
_LON_BOUNDS = (1.0, 4.0)


class VelibStatusSchema(pa.DataFrameModel):
    station_id: Series[str] = pa.Field(nullable=False)
    name: Series[str] = pa.Field(nullable=False)
    lat: Series[float] = pa.Field(ge=_LAT_BOUNDS[0], le=_LAT_BOUNDS[1])
    lon: Series[float] = pa.Field(ge=_LON_BOUNDS[0], le=_LON_BOUNDS[1])
    capacity: Series[int] = pa.Field(ge=0, le=200)
    bikes_mechanical: Series[int] = pa.Field(ge=0)
    bikes_ebike: Series[int] = pa.Field(ge=0)
    docks_available: Series[int] = pa.Field(ge=0)
    is_renting: Series[bool]
    is_returning: Series[bool]
    last_reported: Series["datetime64[ns, UTC]"] = pa.Field(nullable=False)  # noqa: F821, UP037

    class Config:
        coerce = True
        strict = False


class CounterCountsSchema(pa.DataFrameModel):
    counter_id: Series[str] = pa.Field(nullable=False)
    site_name: Series[str] = pa.Field(nullable=False)
    observed_at: Series["datetime64[ns, UTC]"] = pa.Field(nullable=False)  # noqa: F821, UP037
    count: Series[int] = pa.Field(ge=0, le=100_000)
    lat: Series[float] = pa.Field(ge=_LAT_BOUNDS[0], le=_LAT_BOUNDS[1], nullable=True)
    lon: Series[float] = pa.Field(ge=_LON_BOUNDS[0], le=_LON_BOUNDS[1], nullable=True)

    class Config:
        coerce = True
        strict = False
