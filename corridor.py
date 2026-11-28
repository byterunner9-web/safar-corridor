"""safar-corridor — stateful Condense custom transform.

SAFAR SYNC's core stream logic. A raw road/parking/breakdown report is useless
on its own; what a driver needs is "does this affect the road I am actually
driving on, ahead of me, and is it corroborated?"

This transform keeps a small state table of open trips and a sliding window of
reports, and emits a targeted `route_alert` per affected trip. Nothing is
broadcast platform-wide — that is the whole point.

Contract
--------
process(event) -> list[dict]     one input event, zero or more output events
State lives in memory and is rebuilt from `trip_status` events on startup.
"""
from __future__ import annotations

import time
from dataclasses import dataclass, field

from geoutils import cell_id, project_on_corridor

# --- tunables (overridable through transform ENVs) -------------------------
MAX_PERPENDICULAR_KM = 12.0     # how far off the polyline a report may sit
LOOKAHEAD_FRACTION = 0.02       # ignore reports just behind the truck
CORROBORATION_WINDOW_S = 900    # 15 minutes
CORROBORATION_MIN = 3           # 3 independent reports => confirmed
DEDUP_TTL_S = 3600
REPORT_TYPES = {"road_report", "parking_update", "breakdown", "warehouse_queue"}
SEVERITY_WEIGHT = {"low": 1, "medium": 2, "high": 3, "critical": 4}


@dataclass
class TripState:
    trip_id: int
    org_id: int | None
    driver_id: int | None
    corridor: list[list[float]]
    progress: float = 0.0
    status: str = "active"
    updated_at: float = field(default_factory=time.time)


class CorridorEngine:
    def __init__(self) -> None:
        self.trips: dict[int, TripState] = {}
        self._report_times: dict[str, list[float]] = {}
        self._seen: dict[str, float] = {}
        self.processed = 0
        self.emitted = 0

    # -- state maintenance -------------------------------------------------
    def _gc(self, now: float) -> None:
        for key, ts in list(self._seen.items()):
            if now - ts > DEDUP_TTL_S:
                del self._seen[key]
        for key, stamps in list(self._report_times.items()):
            fresh = [t for t in stamps if now - t <= CORROBORATION_WINDOW_S]
            if fresh:
                self._report_times[key] = fresh
            else:
                del self._report_times[key]

    def _upsert_trip(self, event: dict) -> None:
        trip_id = int(event.get("trip_id") or 0)
        if not trip_id:
            return
        corridor = event.get("corridor") or []
        if not isinstance(corridor, list) or len(corridor) < 2:
            return
        existing = self.trips.get(trip_id)
        self.trips[trip_id] = TripState(
            trip_id=trip_id,
            org_id=event.get("org_id", existing.org_id if existing else None),
            driver_id=event.get("driver_id", existing.driver_id if existing else None),
            corridor=corridor,
            progress=float(event.get("progress", existing.progress if existing else 0.0)),
            status=event.get("status", "active"),
        )

    # -- main entry point --------------------------------------------------
    def process(self, event: dict) -> list[dict]:
        now = time.time()
        self.processed += 1
        self._gc(now)

        event_type = event.get("event_type", "")
        outputs: list[dict] = []

        # 1. Trip state updates (origin, destination, live progress)
        if event_type in {"trip_status", "gps"} and event.get("corridor"):
            self._upsert_trip(event)
            if event_type == "trip_status" and event.get("status") == "completed":
                self.trips.pop(int(event.get("trip_id") or 0), None)
            outputs.append(
                {
                    "event_type": "telemetry",
                    "trip_id": event.get("trip_id"),
                    "org_id": event.get("org_id"),
                    "driver_id": event.get("driver_id"),
                    "lat": event.get("lat"),
                    "lng": event.get("lng"),
                    "progress": event.get("progress", 0.0),
                    "source_event_id": event.get("event_id"),
                }
            )
            return self._finish(outputs)

        # 2. Reports: dedup, corroborate, then match against open trips
        if event_type in REPORT_TYPES:
            event_id = str(event.get("event_id") or "")
            if event_id and event_id in self._seen:
                return []  # duplicate delivery — Kafka is at-least-once
            if event_id:
                self._seen[event_id] = now

            lat, lng = event.get("lat"), event.get("lng")
            if lat is None or lng is None:
                return []

            category = event.get("category") or event_type
            cell = cell_id(float(lat), float(lng))
            stamps = self._report_times.setdefault(cell, [])
            stamps.append(now)
            corroborations = len(stamps)
            confirmed = corroborations >= CORROBORATION_MIN

            affected = self._match_trips(float(lat), float(lng), event)
            for trip, distance_km, ahead_km, along in affected:
                severity = str(event.get("severity", "medium")).lower()
                if confirmed and SEVERITY_WEIGHT.get(severity, 2) < 4:
                    # Corroborated by several drivers inside the window.
                    severity = "high" if corroborations == CORROBORATION_MIN else "critical"

                outputs.append(
                    {
                        "event_type": "route_alert",
                        "event_id": event_id,
                        "source_event_id": event_id,
                        "alert_id": f"{event_id}-t{trip.trip_id}",
                        "trip_id": trip.trip_id,
                        "org_id": trip.org_id,
                        "driver_id": trip.driver_id,
                        "category": category,
                        "severity": severity,
                        "corroborations": corroborations,
                        "confirmed": confirmed,
                        "distance_from_route_km": round(distance_km, 2),
                        "ahead_km": round(ahead_km, 1),
                        "along_route_fraction": round(along, 4),
                        "lat": lat,
                        "lng": lng,
                        "title": _title(category, confirmed),
                        "message": _message(category, ahead_km, distance_km, confirmed),
                        "ts": event.get("ts"),
                    }
                )

            # A report nobody drives through still matters for the corridor heatmap,
            # so it is forwarded once with no trip attached.
            if not affected:
                outputs.append(
                    {
                        "event_type": "corridor_report",
                        "event_id": event_id,
                        "category": category,
                        "lat": lat,
                        "lng": lng,
                        "corroborations": corroborations,
                        "confirmed": confirmed,
                        "severity": event.get("severity", "medium"),
                        "ts": event.get("ts"),
                    }
                )
            return self._finish(outputs)

        return []

    # -- corridor matching -------------------------------------------------
    def _match_trips(
        self, lat: float, lng: float, event: dict
    ) -> list[tuple[TripState, float, float, float]]:
        matches: list[tuple[TripState, float, float, float]] = []
        for trip in list(self.trips.values()):
            if trip.status not in {"active", "delayed", "planned"}:
                continue
            # A report only affects its own fleet's trips plus the reporting
            # driver's own trip; never cross-organisation leakage.
            org_id = event.get("org_id")
            if org_id is not None and trip.org_id is not None and int(org_id) != int(trip.org_id):
                if int(event.get("driver_id") or 0) != int(trip.driver_id or -1):
                    continue

            distance_km, along = project_on_corridor(lat, lng, trip.corridor)
            if distance_km > MAX_PERPENDICULAR_KM:
                continue
            if along < trip.progress - LOOKAHEAD_FRACTION:
                continue  # already passed it
            length_km = _corridor_length(trip.corridor)
            ahead_km = max(0.0, (along - trip.progress) * length_km)
            matches.append((trip, distance_km, ahead_km, along))
        return matches

    def _finish(self, outputs: list[dict]) -> list[dict]:
        self.emitted += len(outputs)
        return outputs

    # -- introspection for the /pipeline/stats endpoint --------------------
    def snapshot(self) -> dict:
        return {
            "open_trips": len(self.trips),
            "tracked_cells": len(self._report_times),
            "events_processed": self.processed,
            "events_emitted": self.emitted,
            "trips": [
                {"trip_id": t.trip_id, "progress": round(t.progress, 3), "status": t.status}
                for t in self.trips.values()
            ],
        }


def _corridor_length(corridor: list[list[float]]) -> float:
    from geoutils import haversine_km

    return sum(
        haversine_km(a[0], a[1], b[0], b[1]) for a, b in zip(corridor, corridor[1:])
    )


def _title(category: str, confirmed: bool) -> str:
    label = {
        "closure": "Road closure",
        "congestion": "Heavy congestion",
        "obstruction": "Obstruction on road",
        "breakdown": "Breakdown ahead",
        "parking": "Parking full",
        "parking_update": "Parking availability",
        "fuel_price": "Fuel price change",
        "warehouse": "Warehouse queue",
    }.get(category, category.replace("_", " ").title())
    return f"{label} — confirmed" if confirmed else label


def _message(category: str, ahead_km: float, distance_km: float, confirmed: bool) -> str:
    trust = "confirmed by multiple drivers" if confirmed else "single driver report"
    return (
        f"{ahead_km:.0f} km ahead on your route "
        f"({distance_km:.1f} km from the corridor), {trust}."
    )
