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
from water.peer import HttpTransport, LinkProbe, PeerConfig, PeerProcess, fastapi_available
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


SERVERS = [
    "stdlib",
    pytest.param(
        "fastapi",
        marks=pytest.mark.skipif(not fastapi_available(), reason='pip install -e ".[api]"'),
    ),
]


@pytest.fixture(params=SERVERS)
def site_a(request: pytest.FixtureRequest) -> Iterator[tuple[str, PeerProcess]]:
    (dead,) = free_ports(1)
    cfg = PeerConfig(
        name="hospital-a",
        port=0,
        peers={"hospital-b": f"http://127.0.0.1:{dead}"},
        epoch=time.time(),
        tick_s=0.05,
        seed=None,
        echo=False,
        server=request.param,
    )
    proc = PeerProcess(cfg)
    th = threading.Thread(target=proc.run, daemon=True)
    th.start()
    url = f"http://127.0.0.1:{proc.port}"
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


def test_a_reply_cut_short_is_a_lost_batch_not_a_dead_sender() -> None:
    """A peer killed while answering leaves a reply that promises 31 bytes and sends none."""
    import socket

    with socket.socket() as srv:
        srv.bind(("127.0.0.1", 0))
        srv.listen(4)
        port = srv.getsockname()[1]

        def cut_short() -> None:
            conn, _ = srv.accept()
            with conn:
                conn.recv(65536)
                conn.sendall(b"HTTP/1.1 202 Accepted\r\nContent-Length: 31\r\n\r\n")

        server = threading.Thread(target=cut_short, daemon=True)
        server.start()
        t = HttpTransport("hospital-b", {"hospital-a": f"http://127.0.0.1:{port}"}, timeout_s=1)
        t.send("hospital-b", "hospital-a", Telemetry(_report()), 1)
        server.join(timeout=3)
        deadline = time.time() + 3
        while t.counters()["lost"].get("Telemetry", 0) < 1 and time.time() < deadline:
            time.sleep(0.02)
    # the listener is gone now: the next message is refused, and still counted
    t.send("hospital-b", "hospital-a", Telemetry(_report()), 2)
    deadline = time.time() + 3
    while t.counters()["lost"].get("Telemetry", 0) < 2 and time.time() < deadline:
        time.sleep(0.02)
    c = t.counters()
    t.close()
    # the second loss is the proof: the sender thread survived the first reply
    assert c["lost"] == {"Telemetry": 2} and c["queued"] == 0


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


def test_both_servers_refuse_a_version_sent_as_text(site_a: tuple[str, PeerProcess]) -> None:
    url, proc = site_a
    env = {**envelope("hospital-b", "hospital-a", Telemetry(_report()), 1), "v": "1"}
    code, _ = _post(url + "/messages", [env])
    assert code == 400  # never coerced into the right type
    code, _ = _post(url + "/submit", {"workflow": "cohort-stats", "privacy": None})
    assert code == 202  # an explicit null is a real (unlabelled) submission
    st = _status_when(url, lambda s: s.get("stats", {}).get("review") == 1)
    assert st["stats"]["review_reasons"] == {"INVALID_OR_UNLABELLED_INTENT": 1}
    assert st["runtime"]["server"] == proc.frontend.kind


@pytest.mark.skipif(not fastapi_available(), reason='pip install -e ".[api]"')
def test_the_fastapi_server_documents_its_own_api() -> None:
    (dead,) = free_ports(1)
    cfg = PeerConfig(
        name="cloud",
        port=0,
        peers={"hospital-a": f"http://127.0.0.1:{dead}"},
        epoch=time.time(),
        seed=None,
        echo=False,
        server="fastapi",
    )
    proc = PeerProcess(cfg)
    th = threading.Thread(target=proc.run, daemon=True)
    th.start()
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{proc.port}/openapi.json", timeout=2) as r:
            spec = json.loads(r.read())
        assert spec["info"]["title"] == "WATER site: cloud"
        assert {"/health", "/status", "/messages", "/submit"} <= set(spec["paths"])
    finally:
        proc.stop()
        th.join(timeout=5)


def test_link_probe_measures_a_real_tcp_round_trip() -> None:
    import socket

    with socket.socket() as srv:
        srv.bind(("127.0.0.1", 0))
        srv.listen(8)
        port = srv.getsockname()[1]
        (dead,) = free_ports(1)
        probe = LinkProbe(
            {"up": f"http://127.0.0.1:{port}", "down": f"http://127.0.0.1:{dead}"},
            every_s=0.05,
            timeout_s=0.2,
        )
        assert probe.measure("up") >= 0.0
        probe.start()
        deadline = time.time() + 3
        while time.time() < deadline:
            s = probe.summary()
            if s["up"]["samples"] >= 2 and s["down"]["last_error"]:
                break
            time.sleep(0.05)
        probe.stop()
    s = probe.summary()
    assert s["up"]["samples"] >= 2 and s["up"]["median_ms"] is not None
    assert s["down"]["samples"] == 0 and s["down"]["last_error"]


def test_a_result_names_the_attempt_it_answers() -> None:
    r = Result("hospital-a/risk-scoring/0001", "b-edge-1", "ok", {"n": 1}, attempt=2)
    assert decode(encode(r)) == r
    for bad in ("2", -1, True, None):
        with pytest.raises(WireError, match="attempt"):
            decode({**encode(r), "attempt": bad})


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
        "no job ran twice",
        "no errors logged",
    }
    assert len(set(r.ids.values())) == 4
