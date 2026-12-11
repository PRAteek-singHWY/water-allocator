"""The container entrypoint for one site: agree a start time, apply real link delays, give up
every privilege, then run the site.

  python -m water.node clock --out /run/water/epoch       # one-shot: write the agreed start time
  python -m water.node site [--links demo] -- --name hospital-a --port 8000 --peer ...

``site`` takes ``water.peer``'s options after ``--``. Options shared by every site come from the
environment, so ``compose.yaml`` states them once (an option given after ``--`` wins)::

  WATER_TICK, WATER_SEED, WATER_TICKS, WATER_RATE, WATER_START, WATER_STOP_AFTER,
  WATER_TRUST_MODEL, WATER_DETECTOR, WATER_SERVER, WATER_LOG, WATER_HOP

The start time comes from ``--epoch``, or else from the file the ``clock`` service wrote. The
clock writes ``WATER_EPOCH`` when it is set (the launcher sets it, so it knows the tick of the
crash), otherwise "now + a few seconds". Every container reads the same kernel clock here;
sites on separate machines would need their clocks synchronised (NTP).

Least privilege: the container starts as root with only NET_ADMIN, SETUID and SETGID. NET_ADMIN
is used once, to set the delays; then the process switches to the unprivileged ``water`` user,
which clears its capabilities, before it opens any socket. ``/status`` shows the result
(``runtime.uid`` and ``runtime.capabilities``, which is ``0`` when none are left).
"""

from __future__ import annotations

import argparse
import json
import os
import pwd
import sys
import time
from pathlib import Path

from water import links, peer

ENV_OPTIONS = {
    "WATER_TICK": "--tick",
    "WATER_SEED": "--seed",
    "WATER_TICKS": "--ticks",
    "WATER_RATE": "--rate",
    "WATER_START": "--start",
    "WATER_STOP_AFTER": "--stop-after",
    "WATER_TRUST_MODEL": "--trust-model",
    "WATER_DETECTOR": "--detector",
    "WATER_SERVER": "--server",
    "WATER_LOG": "--log",
    "WATER_HOP": "--hop",
}


def with_env_options(argv: list[str], env: dict[str, str]) -> list[str]:
    """Add each shared option the environment sets and ``argv`` does not."""
    given = {a.split("=", 1)[0] for a in argv if a.startswith("--")}
    out = list(argv)
    for var, opt in ENV_OPTIONS.items():
        value = env.get(var, "").strip()
        if value and opt not in given:
            out += [opt, value]
    return out


def read_epoch(path: Path, wait_s: float = 30.0) -> float:
    deadline = time.time() + wait_s
    while True:
        try:
            return float(path.read_text().strip())
        except (OSError, ValueError):
            if time.time() > deadline:
                raise RuntimeError(f"no start time in {path} after {wait_s:.0f} s") from None
            time.sleep(0.1)


def drop_privileges(user: str) -> None:
    """Switch to ``user``; for a process that was root this also clears every capability."""
    if os.getuid() != 0:
        return
    pw = pwd.getpwnam(user)
    os.setgroups([])
    os.setgid(pw.pw_gid)
    os.setuid(pw.pw_uid)
    if os.getuid() == 0 or os.geteuid() == 0:
        raise RuntimeError("could not leave root")


def clock(out: Path, lead_s: float, env: dict[str, str]) -> float:
    epoch = float(env.get("WATER_EPOCH") or time.time() + lead_s)
    tmp = out.with_suffix(".tmp")
    tmp.write_text(repr(epoch))
    tmp.replace(out)  # readers never see half a number
    return epoch


def main(argv: list[str] | None = None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    ap = argparse.ArgumentParser(description="Container entrypoint for one WATER site")
    sub = ap.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("clock", help="write the agreed start time and exit")
    c.add_argument("--out", type=Path, default=Path("/run/water/epoch"))
    c.add_argument("--lead", type=float, default=4.0, help="seconds from now, if no WATER_EPOCH")
    s = sub.add_parser("site", help="apply link delays, drop privileges, run water.peer")
    s.add_argument("--links", default="demo", choices=links.PROFILES)
    s.add_argument("--dev", default="eth0", help="network interface to shape")
    s.add_argument("--user", default="water", help="unprivileged user to run the site as")
    s.add_argument("--epoch-file", type=Path, default=Path("/run/water/epoch"))
    s.add_argument("peer_args", nargs=argparse.REMAINDER, help="-- then water.peer options")
    a = ap.parse_args(argv)

    if a.cmd == "clock":
        epoch = clock(a.out, a.lead, dict(os.environ))
        print(json.dumps({"epoch": epoch, "in_s": round(epoch - time.time(), 2)}), flush=True)
        return 0

    peer_argv = a.peer_args[1:] if a.peer_args[:1] == ["--"] else a.peer_args
    peer_argv = with_env_options(peer_argv, dict(os.environ))
    if not any(x.split("=", 1)[0] == "--epoch" for x in peer_argv):
        peer_argv += ["--epoch", repr(read_epoch(a.epoch_file))]
    cfg = peer.build_parser().parse_args(peer_argv)
    applied = links.apply(cfg.name, dict(cfg.peer), a.links, a.dev)
    os.environ["WATER_LINKS_APPLIED"] = json.dumps(
        {"profile": a.links, "links": applied}, separators=(",", ":")
    )
    drop_privileges(a.user)
    return peer.main(peer_argv)


if __name__ == "__main__":
    sys.exit(main())
