"""Timezone helpers.

Timestamps are stored as UTC-aware `datetime`s everywhere (Postgres,
Parquet) — the standard, DST-proof choice for storage. `Europe/Paris` is
only used to decide which *calendar day* a record belongs to when computing
a staging partition, since that's the human-meaningful day boundary for
this domain (a 23:45 Paris reading and a 00:15 Paris reading are "different
days" to an analyst even though they're close in UTC).
"""

from __future__ import annotations

from datetime import date, datetime
from zoneinfo import ZoneInfo

PARIS_TZ = ZoneInfo("Europe/Paris")
UTC_TZ = ZoneInfo("UTC")


def to_paris_date(moment: datetime) -> date:
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=UTC_TZ)
    return moment.astimezone(PARIS_TZ).date()
