"""Démonstration : décisions du vérificateur et relais TCP, sans Docker."""
import asyncio
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pytest

from src.demo import relay, verify

ROOT = Path(__file__).resolve().parents[2]
STATIONS = ["annecy", "geneve", "lille", "lyon", "paris"]
EXPECTED = {"stations": STATIONS, "total": 3840, "replay": 240, "per_station": 768, "average": 6.48}
T = datetime(2026, 12, 13, 23, tzinfo=UTC)
TEMPS = {"annecy": 5.4, "geneve": 4.6, "lille": 5.9, "lyon": 8.4, "paris": 8.1}


def redis_view(count=768, total=3840, average=6.48):
    return {"stations": [{"station_id": s, "observed_at": T, "source": "archive", "temperature_c": TEMPS[s],
                          "humidity_pct": 80.0, "wind_speed_kmh": 5.0, "measurement_count": count} for s in STATIONS],
            "total_count": total, "average_latest_temperature_c": average, "stations_with_measurements": 5,
            "ranking": sorted(((s, s.title(), TEMPS[s]) for s in STATIONS), key=lambda r: -r[2])}


def facts(**changes):
    base = {"stations": 5, "total": 3840, "distinct": 3840, "per_station": dict.fromkeys(STATIONS, 768),
            "batch_rejects": 0, "redis": redis_view(), "mismatches": [], "topics": (True, "ok"),
            "produced": 240, "lag": 0, "stream_rejects": 0,
            "producer": {"status": "completed", "published": 240, "expected": 240, "duration_seconds": 94.0}}
    return base | changes


def test_expectations_come_from_versioned_manifest_and_replay_file():
    assert verify.expectations(ROOT / "data" / "replay") == EXPECTED


def test_complete_demo_is_conforming():
    code, checks = verify.evaluate(facts(), EXPECTED)
    assert code == verify.OK and all(c.passed for c in checks) and len(checks) == 15


@pytest.mark.parametrize("changes", [
    {"producer": None, "distinct": 3600, "total": 3600},             # rejeu pas encore terminé
    {"lag": 12, "distinct": 3800, "total": 3800},                     # consommateur en retard
    {"producer": None, "distinct": 0, "total": 0},                    # chargement initial
])
def test_running_demo_is_reported_in_progress(changes):
    assert verify.evaluate(facts(**changes), EXPECTED)[0] == verify.IN_PROGRESS


@pytest.mark.parametrize("changes", [
    {"producer": {"status": "failed", "published": 10, "expected": 240}},
    {"producer": {"status": "interrupted", "published": 20, "expected": 240}},
    {"total": 3841},                                                  # doublon
    {"batch_rejects": 1},
    {"stream_rejects": 2},
    {"mismatches": ["compteur paris"]},
    {"redis": redis_view(average=6.1)},
    {"topics": (False, "Topic indisponible")},
    {"per_station": dict.fromkeys(STATIONS, 768) | {"paris": 767}},
])
def test_wrong_results_fail(changes):
    code, checks = verify.evaluate(facts(**changes), EXPECTED)
    assert code == verify.FAILED and not all(c.passed for c in checks)


def test_compare_detects_redis_drift():
    projection = {"stations": [{"station_id": s, "observed_at": T, "source": "archive",
                                "temperature_c": Decimal(str(TEMPS[s])), "humidity_pct": Decimal("80.00"),
                                "wind_speed_kmh": Decimal("5.0"), "measurement_count": 768} for s in STATIONS],
                  "total_count": 3840, "average_latest_temperature_c": Decimal("6.48")}
    assert verify.compare(projection, redis_view()) == []
    drift = redis_view(count=767, total=3839)
    assert set(verify.compare(projection, drift)) >= {"compteur paris", "compteur global"}


def test_relay_forwards_both_directions(monkeypatch):
    async def scenario():
        async def echo(reader, writer):
            writer.write(b"pong:" + await reader.read(100))
            await writer.drain()
            writer.close()

        target = await asyncio.start_server(echo, "127.0.0.1", 0)
        monkeypatch.setattr(relay, "TARGET_HOST", "127.0.0.1")
        monkeypatch.setattr(relay, "TARGET_PORT", target.sockets[0].getsockname()[1])
        front = await asyncio.start_server(relay.handle, "127.0.0.1", 0)
        reader, writer = await asyncio.open_connection("127.0.0.1", front.sockets[0].getsockname()[1])
        writer.write(b"ping")
        await writer.drain()
        answer = await asyncio.wait_for(reader.read(100), 5)
        writer.close()
        front.close()
        target.close()
        return answer

    assert asyncio.run(scenario()) == b"pong:ping"


def test_relay_closes_client_when_dashboard_is_down(monkeypatch):
    async def scenario():
        monkeypatch.setattr(relay, "TARGET_HOST", "127.0.0.1")
        monkeypatch.setattr(relay, "TARGET_PORT", 9)  # aucun service
        front = await asyncio.start_server(relay.handle, "127.0.0.1", 0)
        reader, writer = await asyncio.open_connection("127.0.0.1", front.sockets[0].getsockname()[1])
        data = await asyncio.wait_for(reader.read(10), 10)
        front.close()
        return data

    assert asyncio.run(scenario()) == b""


IPV4_HEADER = "Iface\tDestination\tGateway \tFlags\tRefCnt\tUse\tMetric\tMask\t\tMTU\tWindow\tIRTT\n"
IPV4_LOCAL = "eth0\t000018AC\t00000000\t0001\t0\t0\t0\t0000FFFF\t0\t0\t0\n"
IPV6_LO = ("00000000000000000000000000000000 00 00000000000000000000000000000000 00 "
           "00000000000000000000000000000000 ffffffff 00000001 00000000 00200200       lo\n"
           "00000000000000000000000000000001 80 00000000000000000000000000000000 00 "
           "00000000000000000000000000000000 00000000 00000004 00000000 80200001       lo\n")
IPV6_DEFAULT = ("00000000000000000000000000000000 00 00000000000000000000000000000000 00 "
                "fe800000000000000000000000000001 00000400 00000001 00000000 00000003     eth1\n")


@pytest.mark.parametrize(("ipv4", "ipv6", "expected"), [
    (IPV4_LOCAL, IPV6_LO, False),                                       # état observé du relais isolé
    (IPV4_LOCAL + "eth1\t00000000\t010019AC\t0003\t0\t0\t0\t00000000\t0\t0\t0\n", IPV6_LO, True),
    (IPV4_LOCAL, IPV6_LO + IPV6_DEFAULT, True),                         # route IPv6 par défaut
    (IPV4_LOCAL, None, False),                                          # noyau sans IPv6
])
def test_relay_detects_default_routes(tmp_path, ipv4, ipv6, expected):
    (tmp_path / "route").write_text(IPV4_HEADER + ipv4, encoding="ascii")
    if ipv6 is not None:
        (tmp_path / "ipv6_route").write_text(ipv6, encoding="ascii")
    assert relay.has_default_route(str(tmp_path / "route"), str(tmp_path / "ipv6_route")) is expected


def test_verifier_requires_kafka_evidence_even_with_old_status():
    assert verify.evaluate(facts(produced=0), EXPECTED)[0] == verify.FAILED
    assert verify.evaluate(facts(produced=480), EXPECTED)[0] == verify.OK
