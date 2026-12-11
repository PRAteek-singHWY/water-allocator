"""Step 2: link delays, the container entrypoint, and the checks for a container run.

The parts that need Docker and Linux (``tc``) run in CI as ``python -m water.cluster --docker``;
set WATER_DOCKER_TESTS=1 to run them here too.
"""

from __future__ import annotations

import os
import subprocess
import time
from pathlib import Path
from typing import Any

import pytest

from water import links, node
from water.cluster import _ENV_FOR, SITES, _checks, _link_check, free_ports, run_cluster
from water.federation import CLOUD, Job, Offer, link_rtt_ms
from water.intents import WorkflowIntent
from water.peer import PeerConfig, PeerProcess, _effective_capabilities
from water.workflows import CATALOG

ROOT = Path(__file__).resolve().parents[1]

# ---- link delays --------------------------------------------------------------------------


def test_the_plan_applies_half_of_each_demo_round_trip() -> None:
    plan = links.plan("hospital-a", {"hospital-b": "10.0.0.2", CLOUD: "10.0.0.9"})
    assert [(x.peer, x.rtt_ms, x.one_way_ms, x.jitter_ms) for x in plan] == [
        (CLOUD, 90.0, 45.0, 4.5),
        ("hospital-b", 40.0, 20.0, 2.0),
    ]
    assert link_rtt_ms("hospital-a", CLOUD) == link_rtt_ms(CLOUD, "hospital-a")
    assert links.plan("hospital-a", {"hospital-b": "10.0.0.2"}, "none") == []
    with pytest.raises(ValueError, match="unknown link profile"):
        links.plan("hospital-a", {}, "satellite")


def test_tc_gives_each_peer_its_own_band_and_leaves_other_traffic_alone() -> None:
    plan = links.plan("hospital-b", {"hospital-a": "10.77.0.11", CLOUD: "10.77.0.20"})
    cmds = [" ".join(c) for c in links.tc_commands(plan, "eth0")]
    assert cmds[0] == (
        "tc qdisc replace dev eth0 root handle 1: prio bands 3 priomap " + " ".join(["0"] * 16)
    )  # band 1:1, the default for everything else, has no delay
    assert cmds[1:] == [
        "tc qdisc add dev eth0 parent 1:2 handle 20: netem delay 45.0ms 4.5ms",
        (
            "tc filter add dev eth0 parent 1: protocol ip prio 1 u32 match ip dst 10.77.0.20/32 "
            "flowid 1:2"
        ),
        "tc qdisc add dev eth0 parent 1:3 handle 30: netem delay 20.0ms 2.0ms",
        (
            "tc filter add dev eth0 parent 1: protocol ip prio 1 u32 match ip dst 10.77.0.11/32 "
            "flowid 1:3"
        ),
    ]
    assert links.tc_commands([]) == []


def test_tc_band_numbers_are_hexadecimal_and_capped() -> None:
    many = [links.Link(f"p{i}", f"10.0.0.{i}", 40.0, 20.0, 2.0) for i in range(14)]
    cmds = links.tc_commands(many)
    assert any("parent 1:a handle a0:" in " ".join(c) for c in cmds)  # band 10
    assert any("flowid 1:f" in " ".join(c) for c in cmds)  # band 15, the last
    with pytest.raises(ValueError, match="at most 14"):
        links.tc_commands([*many, many[0]])


def test_apply_runs_tc_and_reports_what_it_applied() -> None:
    ran: list[list[str]] = []
    applied = links.apply(
        "clinic-c",
        {"hospital-a": "http://10.77.0.11:8000", CLOUD: "http://10.77.0.20:8000"},
        run=ran.append,
    )
    assert len(ran) == 1 + 2 * 2
    assert {a["peer"]: (a["ip"], a["rtt_ms"]) for a in applied} == {
        "hospital-a": ("10.77.0.11", 40.0),
        CLOUD: ("10.77.0.20", 90.0),
    }


def test_apply_with_no_delays_touches_nothing_and_resolves_nothing() -> None:
    ran: list[list[str]] = []
    out = links.apply("clinic-c", {"x": "http://no-such-host.invalid:1"}, "none", run=ran.append)
    assert out == [] and ran == []


def test_apply_reports_tc_errors_plainly() -> None:
    def refuse(cmd: list[str]) -> None:
        raise subprocess.CalledProcessError(
            2, cmd, stderr="RTNETLINK answers: Operation not permitted\n"
        )

    with pytest.raises(RuntimeError, match="Operation not permitted"):
        links.apply("clinic-c", {"hospital-a": "http://10.77.0.11:8000"}, run=refuse)


# ---- the container entrypoint -------------------------------------------------------------


def test_shared_options_come_from_the_environment_unless_given() -> None:
    env = {"WATER_TICK": "0.2", "WATER_SEED": "7", "WATER_STOP_AFTER": "", "WATER_LOG": "text"}
    argv = node.with_env_options(["--name", "cloud", "--seed=3"], env)
    assert argv == ["--name", "cloud", "--seed=3", "--tick", "0.2", "--log", "text"]


def test_the_clock_writes_one_agreed_start_time(tmp_path: Path) -> None:
    out = tmp_path / "epoch"
    assert node.clock(out, 4.0, {"WATER_EPOCH": "1765000000.5"}) == 1765000000.5
    assert node.read_epoch(out) == 1765000000.5
    before = time.time()
    epoch = node.clock(out, 4.0, {})
    assert before + 4.0 <= epoch <= time.time() + 4.0
    assert not out.with_suffix(".tmp").exists()


def test_a_missing_start_time_is_an_error_not_a_guess(tmp_path: Path) -> None:
    with pytest.raises(RuntimeError, match="no start time"):
        node.read_epoch(tmp_path / "never-written", wait_s=0.2)


def test_dropping_privileges_is_a_no_op_for_a_normal_user() -> None:
    if os.getuid() == 0:
        pytest.skip("running as root")
    node.drop_privileges("nobody")
    assert os.getuid() != 0


def test_capabilities_are_reported_on_linux_only() -> None:
    caps = _effective_capabilities()
    if Path("/proc/self/status").exists():
        assert caps is not None and all(c in "0123456789abcdef" for c in caps)
    else:
        assert caps is None


def test_the_text_log_is_one_readable_line_per_event(capsys: pytest.CaptureFixture[str]) -> None:
    cfg = PeerConfig(
        name="cloud", port=0, peers={}, epoch=time.time(), seed=None, log="text", server="stdlib"
    )
    proc = PeerProcess(cfg)
    try:
        proc._emit({"site": "cloud", "tick": 3, "event": "t=3 cloud suspects hospital-a is down"})
        proc._emit(
            {
                "site": "cloud",
                "listening": "http://0.0.0.0:8000",
                "server": "stdlib",
                "peers": {"hospital-a": "http://10.77.0.11:8000"},
                "jobs_scheduled": 0,
            }
        )
    finally:
        proc.frontend.stop()
        proc.transport.close()
    lines = capsys.readouterr().out.splitlines()
    assert lines == [
        "t=3 cloud suspects hospital-a is down",
        "cloud listening on http://0.0.0.0:8000 (stdlib), 0 jobs to submit, peers: hospital-a",
    ]


def test_events_from_received_messages_reach_the_log(capsys: pytest.CaptureFixture[str]) -> None:
    (dead,) = free_ports(1)
    cfg = PeerConfig(
        name="hospital-a",
        port=0,
        peers={"hospital-b": f"http://127.0.0.1:{dead}"},
        epoch=time.time(),
        seed=None,
        server="stdlib",
    )
    proc = PeerProcess(cfg)
    spec = CATALOG["risk-scoring"]
    intent = WorkflowIntent(
        "hospital-b/risk-scoring/0001",
        "hospital-b",
        spec.compute,
        spec.data_size_mb,
        "strict-local",
    )
    job = Job(intent.workflow_id, "hospital-b", "risk-scoring", intent, seed=1, submitted_at=0)
    try:
        proc.inbox.q.put(("hospital-b", Offer(job, "a-edge-1")))
        proc._one_tick(1)
    finally:
        proc.frontend.stop()
        proc.transport.close()
    out = capsys.readouterr().out
    assert "refused hospital-b/risk-scoring/0001 from hospital-b" in out


def test_compose_runs_every_site_with_its_own_address_and_port() -> None:
    text = (ROOT / "compose.yaml").read_text()
    for site in SITES:
        assert f'"--name", "{site}"' in text
        assert f"WATER_PORT_{site.upper().replace('-', '_')}" in text
    assert text.count("ipv4_address") == len(SITES)
    assert "127.0.0.1:${WATER_PORT" in text  # never published beyond this machine


def test_every_launcher_setting_reaches_the_containers() -> None:
    sent = {"--tick", "--seed", "--ticks", "--rate", "--start", "--trust-model", "--detector"}
    assert sent | {"--stop-after", "--hop"} <= set(_ENV_FOR)


# ---- the checks for a container run -------------------------------------------------------


def _site(
    rtts: dict[str, float], applied: dict[str, float], host: str = "h", uid: int = 10001
) -> dict[str, Any]:
    return {
        "runtime": {"hostname": host, "uid": uid, "capabilities": "0"},
        "measured_rtt_ms": {p: {"median_ms": ms, "samples": 9} for p, ms in rtts.items()},
        "link_delays": {"links": [{"peer": p, "rtt_ms": ms} for p, ms in applied.items()]},
    }


def test_link_check_passes_near_the_applied_delay_and_fails_far_from_it() -> None:
    near = {"a": _site({"b": 43.0}, {"b": 40.0}), "b": _site({"a": 41.5}, {"a": 40.0})}
    ok = _link_check(near, ["a", "b"])
    assert ok.ok and "2 links measured, each within 8%" in ok.detail
    far = {"a": _site({"b": 0.2}, {"b": 40.0}), "b": _site({"a": 41.5}, {"a": 40.0})}
    bad = _link_check(far, ["a", "b"])
    assert not bad.ok and "a->b: 0.2 ms measured, 40.0 ms applied" in bad.detail
    none = {"a": _site({}, {}), "b": _site({}, {})}
    assert not _link_check(none, ["a", "b"]).ok


def test_a_site_left_running_as_root_fails_the_container_check() -> None:
    st = {s: _site({}, {}, host=f"container-{s}") for s in SITES}
    ids = {s: f"c{i}" for i, s in enumerate(SITES)}
    urls = {s: f"http://127.0.0.1:{9000 + i}" for i, s in enumerate(SITES)}
    healthy = dict.fromkeys(SITES, True)
    first = _checks(st, ids, urls, healthy, None, None, "docker")[0]
    assert first.name == "separate containers" and first.ok
    st["cloud"]["runtime"]["uid"] = 0
    again = _checks(st, ids, urls, healthy, None, None, "docker")[0]
    assert not again.ok and "3 running as a non-root user" in again.detail


def test_a_traceback_in_any_log_fails_the_run() -> None:
    st = {s: _site({}, {}, host=f"container-{s}") for s in SITES}
    ids = {s: f"c{i}" for i, s in enumerate(SITES)}
    urls = {s: f"http://127.0.0.1:{9000 + i}" for i, s in enumerate(SITES)}
    healthy = dict.fromkeys(SITES, True)
    clean = {c.name: c for c in _checks(st, ids, urls, healthy, None, None, "processes", {})}
    assert clean["no errors logged"].ok
    noisy = _checks(st, ids, urls, healthy, None, None, "processes", {"cloud": 1})
    bad = {c.name: c for c in noisy}["no errors logged"]
    assert not bad.ok and bad.detail == "cloud: 1 traceback(s)"


@pytest.mark.skipif(os.environ.get("WATER_DOCKER_TESTS") != "1", reason="set WATER_DOCKER_TESTS=1")
def test_four_containers_survive_a_killed_hospital(tmp_path: Path) -> None:
    r = run_cluster(runtime="docker", ticks=30, crash_at=15, logs=tmp_path)
    failed = [f"{c.name}: {c.detail}" for c in r.checks if not c.ok]
    assert not failed, failed
    assert [c.name for c in r.checks][-1] == "link delays"
