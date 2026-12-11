"""Real network delays between site containers, with Linux traffic control (``tc netem``).

Each site delays its own outgoing packets to each peer by half the round trip the demo assumes
for that link (``water.federation.link_rtt_ms``: 40 ms between hospitals, 90 ms to the cloud), so
the round trip between two containers is the whole of it. Public RIPE Atlas measurements from
Anchorage, Palmer and Fairbanks bracket these numbers (31-60 ms to Seattle, 100-114 ms to
Washington DC; see the README); only those summary numbers are quoted, no RIPE Atlas data is
stored here.

How, for a site with three peers on interface eth0::

    tc qdisc replace dev eth0 root handle 1: prio bands 4 priomap 0 0 ... 0   # 1:1 = no delay
    tc qdisc add dev eth0 parent 1:2 handle 20: netem delay 20.0ms 2.0ms     # one band per peer
    tc filter add dev eth0 parent 1: protocol ip prio 1 u32 match ip dst 10.77.0.12/32 flowid 1:2

Anything not addressed to a peer (replies to the host, DNS) takes band 1:1 and is not delayed.
Applying needs the NET_ADMIN capability, which the container entrypoint (``water/node.py``) uses
once and then gives up, with every other privilege, before the site starts.
"""

from __future__ import annotations

import socket
import subprocess
import urllib.parse
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass
from typing import Any

from water.federation import link_rtt_ms

PROFILES = ("demo", "none")
JITTER = 0.1  # +/- 10% of each one-way delay


@dataclass(frozen=True)
class Link:
    peer: str
    ip: str
    rtt_ms: float
    one_way_ms: float
    jitter_ms: float


def plan(me: str, peers: dict[str, str], profile: str = "demo") -> list[Link]:
    """The delay this site applies towards each peer; ``peers`` maps a name to an IP address."""
    if profile not in PROFILES:
        raise ValueError(f"unknown link profile {profile!r}; choose from {PROFILES}")
    if profile == "none":
        return []
    links = []
    for peer, ip in sorted(peers.items()):
        rtt = link_rtt_ms(me, peer)
        one_way = round(rtt / 2, 3)
        links.append(Link(peer, ip, rtt, one_way, round(one_way * JITTER, 3)))
    return links


def tc_commands(links: Sequence[Link], dev: str = "eth0") -> list[list[str]]:
    if not links:
        return []
    if len(links) > 14:
        raise ValueError("at most 14 peers per site (a prio qdisc has 16 bands)")
    cmds = [
        ["tc", "qdisc", "replace", "dev", dev, "root", "handle", "1:", "prio"]
        + ["bands", str(len(links) + 1), "priomap", *["0"] * 16]
    ]
    for band, link in enumerate(links, start=2):
        cmds.append(
            ["tc", "qdisc", "add", "dev", dev, "parent", f"1:{band:x}", "handle", f"{band:x}0:"]
            + ["netem", "delay", f"{link.one_way_ms}ms", f"{link.jitter_ms}ms"]
        )
        cmds.append(
            ["tc", "filter", "add", "dev", dev, "parent", "1:", "protocol", "ip", "prio", "1"]
            + ["u32", "match", "ip", "dst", f"{link.ip}/32", "flowid", f"1:{band:x}"]
        )
    return cmds


def peer_ips(peers: dict[str, str]) -> dict[str, str]:
    """Peer name -> IPv4 address, from each peer's URL."""
    out = {}
    for name, url in peers.items():
        host = urllib.parse.urlsplit(url).hostname or ""
        out[name] = socket.gethostbyname(host)
    return out


Runner = Callable[[list[str]], Any]


def _run(cmd: list[str]) -> Any:
    return subprocess.run(cmd, check=True, capture_output=True, text=True)


def apply(
    me: str,
    peers: dict[str, str],
    profile: str = "demo",
    dev: str = "eth0",
    run: Runner = _run,
) -> list[dict[str, Any]]:
    """Apply the delays (``peers`` maps a name to its URL) and return what was applied."""
    links = plan(me, peer_ips(peers) if profile != "none" else {}, profile)
    for cmd in tc_commands(links, dev):
        try:
            run(cmd)
        except subprocess.CalledProcessError as e:
            raise RuntimeError(f"{' '.join(cmd)}: {e.stderr.strip()}") from e
        except FileNotFoundError as e:
            raise RuntimeError("tc not found: link delays need Linux with iproute2") from e
    return [asdict(link) for link in links]
