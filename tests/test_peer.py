"""Sites as separate processes: the wire format, one site's HTTP endpoints, and a full run."""

from __future__ import annotations

import json
import threading
import time
import urllib.error
import urllib.request
from collections.abc import Iterator
from typing import Any

import pytest

from water.cluster import free_ports, run_cluster
from water.federation import Job, Offer, Result, Telemetry
from water.intents import WorkflowIntent
from water.peer import HttpTransport, PeerConfig, PeerProcess
from water.telemetry import NodeReport
from water.wire import WIRE_VERSION, WireError, decode, encode, envelope, open_envelope


def _job(privacy: str | None = "any", workflow: str = "cohort-stats") -> Job:
    intent = WorkflowIntent("j1", "hospital-b", "cpu-heavy", 2000.0, privacy, "batch", ("x",))
    return Job("j1", "hospital-b", workflow, intent, seed=7, submitted_at=3, attempts=1)


def _report() -> NodeReport:
    return NodeReport("a-edge-1", "hospital-a", "edge", 0.5, 4000.0, False, {"cloud": 90.0}, 12.0)


# ---- wire format ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "msg",
    [
        Telemetry(_report()),
        Offer(_job(), "a-edge-1"),
        Offer(_job(privacy=None), "a-edge-1"),  # a missing label must survive the trip
        Result("j1", "a-edge-1", "ok", {"records": 500, "general": {"n": 3}}, ""),
        Result("j1", "a-edge-1", "refused", {}, "strict-local job from another site"),
    ],
)
def test_every_message_survives_a_json_round_trip(msg: Telemetry | Offer | Result) -> None:
    assert decode(json.loads(json.dumps(encode(msg)))) == msg


def test_decode_rejects_what_it_cannot_trust() -> None:
    good = encode(Offer(_job(), "a-edge-1"))
    bad_cases: list[dict[str, Any]] = [
        {**good, "kind": "Launch"},
        {**good, "job": {**good["job"], "workflow": "mine-bitcoin"}},
        {**good, "job": {**good["job"], "seed": "7"}},
        {**good, "job": {**good["job"], "attempts": True}},  # a bool is not an int here
        {**good, "job": {**good["job"], "intent": {**good["job"]["intent"], "tags": "x"}}},
    ]
    no_label = json.loads(json.dumps(good))
    del no_label["job"]["intent"]["privacy"]  # absent, not null: refuse rather than guess
    bad_cases.append(no_label)
    tel = encode(Telemetry(_report()))
    bad_cases.append({**tel, "report": {**tel["report"], "cpu_free": "lots"}})
    for raw in bad_cases:
        with pytest.raises(WireError):
            decode(raw)


def test_envelope_must_be_for_us_from_a_known_peer_in_our_version() -> None:
    env = envelope("hospital-b", "hospital-a", Telemetry(_report()), 5)
    peers = frozenset({"hospital-b", "cloud"})
    src, msg = open_envelope(env, "hospital-a", peers)
    assert src == "hospital-b" and isinstance(msg, Telemetry)
    with pytest.raises(WireError):
        open_envelope(env, "clinic-c", peers)  # addressed to someone else
    with pytest.raises(WireError):
        open_envelope(env, "hospital-a", frozenset({"cloud"}))  # stranger
    with pytest.raises(WireError):
        open_envelope({**env, "v": WIRE_VERSION + 1}, "hospital-a", peers)


def test_transport_counts_messages_to_an_unreachable_peer_as_lost() -> None:
    (port,) = free_ports(1)  # nothing listens here
    t = HttpTransport("hospital-a", {"cloud": f"http://127.0.0.1:{port}"}, timeout_s=0.2)
    try:
        with pytest.raises(ValueError):
            t.send("hospital-a", "clinic-c", Telemetry(_report()), 1)  # not a peer
        t.send("hospital-a", "cloud", Telemetry(_report()), 1)
        deadline = time.time() + 3
        while not t.counters()["lost"] and time.time() < deadline:
            time.sleep(0.05)
        assert t.counters()["sent"] == {"Telemetry": 1}
        assert t.counters()["lost"] == {"Telemetry": 1}
    finally:
        t.close()


# ---- one site over HTTP --------------------------------------------------------------------


@pytest.fixture
def site_a() -> Iterator[tuple[str, PeerProcess]]:
    (dead,) = free_ports(1)
    cfg = PeerConfig(
        name="hospital-a",
        port=0,
        peers={"hospital-b": f"http://127.0.0.1:{dead}"},
        epoch=time.time(),
        tick_s=0.05,
        seed=None,
        echo=False,
    )
    proc = PeerProcess(cfg)
    th = threading.Thread(target=proc.run, daemon=True)
    th.start()
    url = f"http://127.0.0.1:{proc.server.server_port}"
    yield url, proc
    proc.stop()
    th.join(timeout=5)


def _post(url: str, body: Any) -> tuple[int, Any]:
    req = urllib.request.Request(
        url, json.dumps(body).encode(), {"Content-Type": "application/json"}, method="POST"
    )
    try:
        with urllib.request.urlopen(req, timeout=2) as r:
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


def _status_when(url: str, ok: Any, timeout: float = 3.0) -> dict[str, Any]:
    deadline = time.time() + timeout
    while True:
        with urllib.request.urlopen(url + "/status", timeout=2) as r:
            st: dict[str, Any] = json.loads(r.read())
        if ok(st) or time.time() > deadline:
            return st
        time.sleep(0.05)


def test_a_site_refuses_a_strict_local_job_that_arrives_over_http(
    site_a: tuple[str, PeerProcess],
) -> None:
    url, _ = site_a
    with urllib.request.urlopen(url + "/health", timeout=2) as r:
        assert json.loads(r.read()) == {"site": "hospital-a", "ok": True}
    offer = Offer(_job(privacy="strict-local", workflow="risk-scoring"), "a-edge-1")
    code, body = _post(url + "/messages", [envelope("hospital-b", "hospital-a", offer, 1)])
    assert code == 202 and body["accepted"] == 1
    st = _status_when(url, lambda s: s.get("stats", {}).get("refused_offers") == 1)
    assert st["stats"]["refused_offers"] == 1
    assert st["hosted_for_peers_by_privacy"] == {}
    assert st["transport"]["sent"].get("Result") == 1  # the refusal went back to the sender


def test_a_site_rejects_bad_envelopes_and_strangers(site_a: tuple[str, PeerProcess]) -> None:
    url, _ = site_a
    code, _ = _post(url + "/messages", {"not": "a list"})
    assert code == 400
    stranger = envelope("mallory", "hospital-a", Telemetry(_report()), 1)
    code, body = _post(url + "/messages", [stranger])
    assert code == 400 and "not a known peer" in body["rejected"][0]
    st = _status_when(url, lambda s: s.get("inbox", {}).get("rejected") == 1)
    assert st["inbox"] == {"accepted": 0, "rejected": 1}


def test_an_operator_can_submit_a_job_and_it_runs(site_a: tuple[str, PeerProcess]) -> None:
    url, _ = site_a
    code, body = _post(url + "/submit", {"workflow": "risk-scoring"})
    assert code == 202 and body["job_id"].startswith("hospital-a/risk-scoring/")
    st = _status_when(url, lambda s: s.get("stats", {}).get("completed") == 1)
    assert st["stats"]["completed"] == 1 and st["outputs"] == 1
    code, _ = _post(url + "/submit", {"workflow": "mine-bitcoin"})
    assert code == 400


# ---- the whole federation, four processes ---------------------------------------------------


def test_four_processes_survive_a_killed_hospital_and_every_check_holds() -> None:
    r = run_cluster(tick_s=0.1, ticks=30, crash="hospital-a", crash_at=15, drain=25)
    failed = [f"{c.name}: {c.detail}" for c in r.checks if not c.ok]
    assert not failed, failed
    assert {c.name for c in r.checks} == {
        "separate processes",
        "privacy",
        "nothing lost",
        "crash detected",
        "no false alarms",
    }
    assert len(set(r.pids.values())) == 4
