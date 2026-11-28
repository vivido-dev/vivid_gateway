"""Run the ignored gateway outage fixture across two private Linux veth links."""

import argparse
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

TEST = (
    "transport::loss::routed::"
    "control_and_track_recover_together_or_cancel_with_an_independent_peer"
)


def run(*args, script=None):
    return subprocess.run(
        args, input=script, text=True, stdout=subprocess.PIPE, check=True, timeout=5
    ).stdout


def configure(router, rtt_ms):
    """NAT through a second link so the presenter replies through the router."""
    enter = ["nsenter", "-t", str(router.pid), "-n"]
    deadline = time.monotonic() + 3
    while (
        os.stat(f"/proc/{router.pid}/ns/net").st_ino
        == os.stat("/proc/self/ns/net").st_ino
    ):
        if router.poll() is not None or time.monotonic() >= deadline:
            raise RuntimeError("router did not enter its own network namespace")
        time.sleep(0.01)
    for dev, peer, subnet in [("client", "from_client", 0), ("server", "to_server", 1)]:
        run(
            "ip",
            "link",
            "add",
            dev,
            "type",
            "veth",
            "peer",
            "name",
            peer,
            "netns",
            str(router.pid),
        )
        run("ip", "addr", "add", f"198.18.{subnet}.2/30", "dev", dev)
        run("ip", "link", "set", dev, "up")
        run(*enter, "ip", "addr", "add", f"198.18.{subnet}.1/30", "dev", peer)
        run(*enter, "ip", "link", "set", peer, "up")
        if rtt_ms:
            run(
                *enter,
                "tc",
                "qdisc",
                "add",
                "dev",
                peer,
                "root",
                "netem",
                "delay",
                f"{rtt_ms // 2}ms",
            )
    run(*enter, "sysctl", "-q", "-w", "net.ipv4.ip_forward=1")
    # Deliver the final hop to the fixture's ordinary loopback-only listener.
    run("sysctl", "-q", "-w", "net.ipv4.conf.server.route_localnet=1")
    run(
        "nft",
        "-f",
        "-",
        script="""
table ip endpoint {
    chain incoming {
        type nat hook prerouting priority dstnat;
        iifname "server" ip daddr 198.18.1.2 dnat to 127.0.0.1
    }
}
""",
    )
    run(
        *enter,
        "nft",
        "-f",
        "-",
        script="""
table ip g01 {
    chain incoming {
        type nat hook prerouting priority dstnat;
        iifname "from_client" ip daddr 198.18.0.1 dnat to 198.18.1.2
    }
    chain outgoing {
        type nat hook postrouting priority srcnat;
        oifname "to_server" ip daddr 198.18.1.2 snat to 198.18.1.1
    }
    chain outage { type filter hook forward priority filter; policy accept; }
}
""",
    )
    # These echo requests follow the same two forwarding/NAT hops as the TCP flows.
    print(
        run("ping", "-n", "-c", "3", "-i", "0.25", "-W", "2", "198.18.0.1"), flush=True
    )
    return enter


def counters(enter):
    rules = json.loads(run(*enter, "nft", "-j", "list", "chain", "ip", "g01", "outage"))
    return {
        rule["comment"]: expr["counter"]["packets"]
        for item in rules["nftables"]
        if (rule := item.get("rule"))
        for expr in rule["expr"]
        if "counter" in expr
    }


def retransmit_timer(port):
    """Read the established client flow immediately before lifting its drop rule."""
    client = int.from_bytes(socket.inet_aton("198.18.0.2"), sys.byteorder)
    router = int.from_bytes(socket.inet_aton("198.18.0.1"), sys.byteorder)
    for row in Path("/proc/net/tcp").read_text().splitlines()[1:]:
        _, local, remote, state, queues, timer, retries, *_ = row.split()
        if (
            state != "01"
            or local != f"{client:08X}:{port:04X}"
            or remote.split(":")[0] != f"{router:08X}"
        ):
            continue
        kind, ticks = (int(value, 16) for value in timer.split(":"))
        return {
            "unacknowledged_or_unsent_bytes": int(queues.split(":")[0], 16),
            "timer_kind": kind,
            "timer_remaining_ms": round(ticks * 1000 / os.sysconf("SC_CLK_TCK")),
            "unrecovered_rto_count": int(retries, 16),
        }
    raise RuntimeError(
        "established gateway socket disappeared before route restoration"
    )


def trial(binary, address, enter):
    with socket.socket(socket.AF_UNIX) as listener:
        listener.bind(str(address))
        os.chown(address, 65534, 65534)
        os.chmod(address, 0o600)
        listener.listen(1)
        listener.settimeout(10)
        test = subprocess.Popen(
            [binary, "--exact", TEST, "--ignored", "--nocapture"],
            env={"PATH": os.defpath, "HOME": "/tmp", "G01_ROUTER_SOCKET": str(address)},
            user=65534,
            group=65534,
            extra_groups=[],
        )
        try:
            conn, _ = listener.accept()
            with conn, conn.makefile("rb") as requests:
                conn.settimeout(30)
                for expected in [
                    "arm",
                    "observe",
                    "restore",
                    "arm",
                    "observe",
                    "complete",
                ]:
                    words = requests.readline(64).split()
                    if not words or words[0].decode() != expected:
                        raise RuntimeError(
                            f"gateway exited or missed router phase {expected}"
                        )
                    if expected == "arm":
                        ports = [int(word) for word in words[1:]]
                        if (
                            len(set(ports)) != 2
                            or len(ports) != 2
                            or not all(0 < p <= 65535 for p in ports)
                        ):
                            raise ValueError("expected two distinct TCP ports")
                        rules = [
                            f'add rule ip g01 outage iifname "from_client" oifname "to_server" '
                            f'tcp sport {port} counter drop comment "{name}"'
                            for port, name in zip(ports, ("control", "track"))
                        ]
                        run(*enter, "nft", "-f", "-", script="\n".join(rules) + "\n")
                    elif expected == "observe":
                        deadline = time.monotonic() + 3
                        while True:
                            dropped = counters(enter)
                            if all(
                                dropped.get(k, 0) >= 2 for k in ("control", "track")
                            ):
                                timers = {
                                    name: retransmit_timer(port)
                                    for name, port in zip(("control", "track"), ports)
                                }
                                if all(
                                    t["unrecovered_rto_count"] > 0
                                    for t in timers.values()
                                ):
                                    break
                            if time.monotonic() >= deadline:
                                raise RuntimeError(
                                    f"router drops or client retransmission timeout missing: {dropped}"
                                )
                            time.sleep(0.02)
                        print(
                            json.dumps(
                                {"dropped_packets": dropped, "at_outage": timers}
                            ),
                            flush=True,
                        )
                    elif expected == "restore":
                        print(
                            json.dumps(
                                {
                                    "before_restore": {
                                        name: retransmit_timer(port)
                                        for name, port in zip(
                                            ("control", "track"), ports
                                        )
                                    }
                                }
                            ),
                            flush=True,
                        )
                        run(*enter, "nft", "flush", "chain", "ip", "g01", "outage")
                    conn.sendall(b"K")
            if test.wait(timeout=8):
                raise RuntimeError("gateway test failed")
        finally:
            try:
                test.wait(timeout=1)
            except subprocess.TimeoutExpired:
                test.kill()
                test.wait()
            address.unlink()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "overlay_smoke", type=Path, help="compiled Linux integration test executable"
    )
    parser.add_argument(
        "--rtt-ms",
        type=int,
        choices=(0, 50, 150, 400),
        default=0,
        help="round-trip delay added across the two router interfaces",
    )
    args = parser.parse_args()
    # All network changes, including loopback setup, take place after this call.
    os.unshare(os.CLONE_NEWNET)
    run("ip", "link", "set", "lo", "up")
    router = subprocess.Popen(["unshare", "--net", "sleep", "120"])
    try:
        enter = configure(router, args.rtt_ms)
        with tempfile.TemporaryDirectory(prefix="g01-router-") as name:
            directory = Path(name)
            directory.chmod(0o711)
            binary = directory / "overlay_smoke"
            shutil.copyfile(args.overlay_smoke, binary)
            binary.chmod(0o755)
            trial(binary, directory / "control.sock", enter)
    finally:
        router.terminate()
        router.wait()


if __name__ == "__main__":
    main()
