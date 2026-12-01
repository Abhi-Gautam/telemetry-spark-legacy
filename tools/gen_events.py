#!/usr/bin/env python3
"""Deterministic synthetic telemetry generator.

All vehicles, campaigns and orders are fake. No location is tied to a real VIN.
Writes fixtures/<JOB>.jsonl (each job's own cases) and fixtures/all-events.jsonl
(the concatenation, in job order, that is seeded into Kafka).
"""
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "fixtures"
BASE = datetime(2026, 11, 2, 8, 0, 0, tzinfo=timezone.utc)
JOB_ORDER = ["M01"] + [f"R{i:02d}" for i in range(1, 11)] + [f"H{i:02d}" for i in range(1, 11)]


def ts(minutes: float) -> str:
    return (BASE + timedelta(minutes=minutes)).strftime("%Y-%m-%dT%H:%M:%SZ")


class Case:
    def __init__(self, job: str, seed: int):
        self.job = job
        self.rng = random.Random(seed)
        self.events = []
        self.n = 0
        self.seq = {}

    def vid(self, i: int) -> str:
        return f"SYN-{self.job}-V{i:03d}"

    def emit(self, vehicle: str, event_type: str, minute: float, **payload):
        self.n += 1
        self.seq[vehicle] = self.seq.get(vehicle, 0) + 1
        ev = {
            "event_id": f"{self.job.lower()}-e{self.n:04d}",
            "vehicle_id": vehicle,
            "event_type": event_type,
            "event_time": ts(minute),
            "seq": self.seq[vehicle],
            "payload": {k: v for k, v in payload.items() if v is not None},
        }
        self.events.append(ev)
        return ev

    def redeliver(self, ev):
        self.events.append(json.loads(json.dumps(ev)))


def m01(c: Case):
    v = c.vid(1)
    c.emit(v, "ota_status", 0, campaign_id="ota-42", status="started")
    c.emit(v, "ota_status", 5, campaign_id="ota-42", status="installing")
    done = c.emit(v, "ota_status", 9, campaign_id="ota-42", status="succeeded")
    c.emit(v, "ota_status", 1, campaign_id="ota-42", status="started")  # late, older
    c.redeliver(done)  # identical retry
    v2 = c.vid(2)  # independent key: catches key leakage
    c.emit(v2, "ota_status", 2, campaign_id="ota-42", status="started")
    c.emit(v2, "ota_status", 7, campaign_id="ota-42", status="failed", failure_code="E200")
    c.emit(c.vid(1), "ota_status", 20, campaign_id="ota-43", status="started")
    for i in range(3, 9):
        v = c.vid(i)
        t = c.rng.randint(0, 30)
        c.emit(v, "ota_status", t, campaign_id="ota-42", status="started")
        c.emit(v, "ota_status", t + 4, campaign_id="ota-42",
               status=c.rng.choice(["succeeded", "failed", "installing"]), failure_code="E100")


def r01(c: Case):
    codes = ["E100", "E200", "E300", "E400", "E999", None]
    for i in range(1, 13):
        code = codes[i % len(codes)]
        ev = c.emit(c.vid(i), "ota_status", i, campaign_id=f"ota-{40 + i % 2}", status="failed", failure_code=code)
        if i == 3:
            c.redeliver(ev)
    c.emit(c.vid(20), "ota_status", 30, campaign_id="ota-41", status="succeeded")


def r02(c: Case):
    v = c.vid(1)
    c.emit(v, "charge_session", 0, session_id="chg-1001", phase="start", charger_type="DC Fast")
    c.emit(v, "charge_session", 10, session_id="chg-1001", phase="energy", energy_wh=1000.0)
    second = c.emit(v, "charge_session", 20, session_id="chg-1001", phase="energy", energy_wh=2000.0)
    c.redeliver(second)  # same event id delivered again: Spark and fixture expect 3000 Wh
    c.emit(v, "charge_session", 25, session_id="chg-1001", phase="stop")
    for i in range(2, 8):
        s = f"chg-{1000 + i}"
        for k in range(c.rng.randint(1, 4)):
            c.emit(c.vid(i), "charge_session", 5 * k, session_id=s, phase="energy",
                   energy_wh=float(c.rng.randint(2, 40) * 125))


def r03(c: Case):
    raws = ["DC Fast", "dcfc", "CCS1", "L2", "level 2", "Level2 ", "J1772", "NACS", "supercharger",
            "120V", "wall outlet", "mystery-plug"]
    for i, raw in enumerate(raws, 1):
        ev = c.emit(c.vid(i), "charge_session", i, session_id=f"chg-3{i:03d}", phase="start", charger_type=raw)
        if i == 2:
            c.redeliver(ev)


def r04(c: Case):
    c.emit(c.vid(1), "charge_session", 0, session_id="chg-4001", phase="start", charger_type="L2")
    c.emit(c.vid(1), "charge_session", 95, session_id="chg-4001", phase="stop")
    c.emit(c.vid(2), "charge_session", 10, session_id="chg-4002", phase="start", charger_type="dcfc")
    c.emit(c.vid(2), "charge_session", 12, session_id="chg-4002", phase="start", charger_type="dcfc")
    c.emit(c.vid(2), "charge_session", 40, session_id="chg-4002", phase="stop")
    c.emit(c.vid(2), "charge_session", 42, session_id="chg-4002", phase="stop")
    c.emit(c.vid(3), "charge_session", 5, session_id="chg-4003", phase="start", charger_type="L2")  # no stop
    c.emit(c.vid(4), "charge_session", 50, session_id="chg-4004", phase="stop")  # no start
    c.emit(c.vid(5), "charge_session", 60, session_id="chg-4005", phase="start", charger_type="L2")
    c.emit(c.vid(5), "charge_session", 55, session_id="chg-4005", phase="stop")  # stop before start


def r05(c: Case):
    for i in range(1, 5):
        for k in range(6):
            minute = k * 300 + i  # spans two UTC days
            volt = round(11.4 + c.rng.randint(0, 18) * 0.1, 1)
            ev = c.emit(c.vid(i), "battery_12v", minute, voltage=volt)
            if i == 1 and k == 2:
                c.redeliver(ev)


def r06(c: Case):
    v = c.vid(1)
    for m, odo in [(0, 1000.0), (10, 1004.5), (20, 1010.25), (30, 1009.0), (40, 1015.0)]:
        c.emit(v, "odometer", m, trip_id="trip-601", odometer_km=odo)
    c.emit(v, "odometer", 15, trip_id="trip-601", odometer_km=1007.0)  # late arrival, ordered by time
    for i in range(2, 6):
        odo = float(c.rng.randint(5000, 9000))
        for k in range(4):
            odo += c.rng.randint(1, 30) / 4
            c.emit(c.vid(i), "odometer", k * 7, trip_id=f"trip-6{i:02d}", odometer_km=odo)


def r07(c: Case):
    rows = [("FL", 245.0, "kPa"), ("FR", 35.5, "psi"), ("RL", 2.4, "bar"), ("RR", 36.0, "PSI"),
            ("FL", 230.0, "kpa"), ("FR", 33.0, "psi"), ("RL", 41.0, "inHg"), ("RR", 2.55, "bar")]
    for i, (pos, val, unit) in enumerate(rows, 1):
        ev = c.emit(c.vid(1 + i // 4), "tire_pressure", i, position=pos, value=val, unit=unit)
        if i == 2:
            c.redeliver(ev)


def r08(c: Case):
    codes = ["P0A80", "P0AFA", "U0100", "B1000", "C0035", "P0420", "P0A80"]
    for i, code in enumerate(codes, 1):
        c.emit(c.vid(i), "diagnostic", i * 3, dtc_code=code, payload_version="v2")


def r09(c: Case):
    for i in range(1, 4):
        for k in range(10):
            ev = c.emit(c.vid(i), "heartbeat", k * 17 + i)
            if k == 4:
                c.redeliver(ev)


def r10(c: Case):
    versions = ["2.4.1", "2.4.1", "2.5.0", "2.5.0", "2.5.1", "2.3.9"]
    for i, ver in enumerate(versions, 1):
        c.emit(c.vid(i), "software_version", 0, version="2.3.9")
        c.emit(c.vid(i), "software_version", 60 + i, version=ver)
    c.emit(c.vid(1), "software_version", 30, version="2.2.0")  # late, older


def h01(c: Case):
    v = c.vid(1)
    c.emit(v, "ota_status", 0, campaign_id="ota-77", attempt_id="att-1", status="started")
    c.emit(v, "ota_status", 6, campaign_id="ota-77", attempt_id="att-1", status="failed", failure_code="E300")
    c.emit(v, "ota_status", 30, campaign_id="ota-77", status="started")  # restart without attempt id
    c.emit(v, "ota_status", 38, campaign_id="ota-77", status="succeeded")
    v2 = c.vid(2)
    c.emit(v2, "ota_status", 3, campaign_id="ota-77", attempt_id="att-9", status="started")
    c.emit(v2, "ota_status", 9, campaign_id="ota-77", attempt_id="att-9", status="succeeded")


def h02(c: Case):
    for i, soh in enumerate([92.0, 70.0, 69.9, 74.2, 65.5], 1):
        c.emit(c.vid(i), "battery_health", 0, soh_pct=soh + 3, in_service_date="2023-03-01", odometer_km=40000.0)
        c.emit(c.vid(i), "battery_health", 100, soh_pct=soh, in_service_date="2023-03-01", odometer_km=52000.0)


def h03(c: Case):
    v = c.vid(1)
    for m in [0, 60, 600, 1500, 1600]:
        c.emit(v, "diagnostic", m, dtc_code="P0A80", payload_version="v2")
    c.emit(v, "diagnostic", 90, dtc_code="U0100", payload_version="v2")
    c.emit(c.vid(2), "diagnostic", 10, dtc_code="P0A80", payload_version="v2")


def h04(c: Case):
    temps = [-25.0, -10.0, -9.5, 4.0, -18.0]
    for i, t in enumerate(temps, 1):
        c.emit(c.vid(i), "charge_session", i, session_id=f"chg-h4{i:02d}", phase="start",
               charger_type="dcfc" if i % 2 else "L2", ambient_temp_c=t)


def h05(c: Case):
    rows = [(41000.0, 20000.0), (39500.0, 20000.0), (38500.0, 20000.0), (12000.0, 0.0)]
    for i, (odo, last) in enumerate(rows, 1):
        c.emit(c.vid(i), "maintenance", 0, odometer_km=odo - 500, last_service_km=last)
        c.emit(c.vid(i), "maintenance", 50, odometer_km=odo, last_service_km=last)


def h06(c: Case):
    rows = [("2019-12-01", 60000.0, 81.0), ("2024-06-01", 150000.0, 88.0), ("2025-01-15", 9000.0, 97.0),
            ("2018-10-01", 120000.0, 72.0)]
    for i, (svc, odo, soh) in enumerate(rows, 1):
        c.emit(c.vid(i), "battery_health", 200, soh_pct=soh, in_service_date=svc, odometer_km=odo)


def h07(c: Case):
    for i in range(1, 9):
        lat = 37.2 + (i % 2) * 0.3 if i <= 5 else 47.6
        lon = -121.9 - (i % 3) * 0.2 if i <= 5 else -122.3
        c.emit(c.vid(i), "location", i * 10, lat=round(lat, 3), lon=round(lon, 3))
    c.emit(c.vid(1), "location", 1500, lat=37.25, lon=-121.95)


def h08(c: Case):
    cohorts = ["employee", "beta", None, "fleet", "beta"]
    for i, cohort in enumerate(cohorts, 1):
        c.emit(c.vid(i), "software_version", 0, version="2.5.0")
        if cohort:
            c.emit(c.vid(i), "cohort", 1, cohort=cohort)
    c.emit(c.vid(2), "cohort", 5, cohort="employee")


def h09(c: Case):
    c.emit(c.vid(1), "diagnostic", 0, payload_version="v1", dtc_code="P0A80", sev=4)
    c.emit(c.vid(2), "diagnostic", 1, payload_version="v1", dtc_code="B1000", sev=1)
    c.emit(c.vid(3), "diagnostic", 2, payload_version="v1", dtc_code="C0035", sev=0)
    c.emit(c.vid(4), "diagnostic", 3, payload_version="v2", dtc="U0100", severity="high")
    c.emit(c.vid(5), "diagnostic", 4, payload_version="v3", dtc="P0AFA", severity="critical")


def h10(c: Case):
    c.emit(c.vid(1), "delivery", 0, order_id="ord-9001", delivered_at="2026-10-30")
    c.emit(c.vid(1), "delivery", 300, order_id="ord-9001", delivered_at="2026-10-31")  # replayed correction
    c.emit(c.vid(2), "delivery", 10, order_id="ord-9002", delivered_at="2026-10-29")
    ev = c.emit(c.vid(3), "delivery", 20, order_id="ord-9003", delivered_at="2026-10-28")
    c.redeliver(ev)
    c.emit(c.vid(3), "delivery", 400, order_id="ord-9003", delivered_at="2026-10-28")


BUILDERS = {"M01": m01, "R01": r01, "R02": r02, "R03": r03, "R04": r04, "R05": r05, "R06": r06,
            "R07": r07, "R08": r08, "R09": r09, "R10": r10, "H01": h01, "H02": h02, "H03": h03,
            "H04": h04, "H05": h05, "H06": h06, "H07": h07, "H08": h08, "H09": h09, "H10": h10}


def main():
    OUT.mkdir(exist_ok=True)
    everything = []
    for idx, job in enumerate(JOB_ORDER):
        c = Case(job, seed=1000 + idx)
        BUILDERS[job](c)
        lines = [json.dumps(e, sort_keys=True) for e in c.events]
        (OUT / f"{job}.jsonl").write_text("\n".join(lines) + "\n")
        everything.extend(lines)
    (OUT / "all-events.jsonl").write_text("\n".join(everything) + "\n")
    print(f"wrote {len(everything)} events across {len(JOB_ORDER)} jobs")


if __name__ == "__main__":
    main()
