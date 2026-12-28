"""Publish allowlisted Docker measurements and per-process operation rates."""
import argparse
import json
import math
import os
from pathlib import Path
import re
import shutil
import subprocess
import time

ROOT = Path(__file__).resolve().parents[1] / ".dev/metrics"
APPS = {"engine-pod", "identity", "market-data", "private-market-data",
        "order-gateway", "market-simulator"}
CONTAINERS = APPS | {"exchange-ui", "postgres", "kafka", "s3"}
UNITS = {"B": 1, **{f"{u}B": 1000**i for i, u in enumerate("kMGT", 1)},
         **{f"{u}iB": 1024**i for i, u in enumerate("KMGT", 1)}}


def mib(value):
    match = re.fullmatch(r"([0-9.]+)\s*([a-zA-Z]+)", value.strip())
    if not match:
        raise ValueError("invalid size")
    return round(float(match[1]) * UNITS[match[2]] / 2**20, 2)


def measure(row, name, now):
    result = {"cpu": float(row["CPUPerc"].removesuffix("%")),
              "memory": mib(row["MemUsage"].split("/")[0])}
    try:
        read, written = row["BlockIO"].split("/")
        result.update(read=mib(read), written=mib(written))
    except (KeyError, ValueError):
        pass
    if name in APPS:
        try:
            # Never follow links out of a container-writable directory.
            fd = os.open(ROOT / name / "rate", os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            with os.fdopen(fd, "rb") as stream:
                age = now - os.fstat(fd).st_mtime
                value = float(stream.read(32))
                if -2 <= age <= 25 and math.isfinite(value) and value >= 0:
                    result["ops"] = value
        except (OSError, ValueError):
            pass
    return result


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True, timeout=12)


def collect(project, tunnel):
    names = {f"{project}-{service}-1": service for service in CONTAINERS}
    if tunnel:
        names["exchange-quick"] = "tunnel"
    running = set(docker("ps", "--format", "{{.Names}}").splitlines()) & names.keys()
    rows = docker("stats", "--no-stream", "--format", "{{json .}}", *sorted(running)) if running else ""
    now = time.time()
    data = {}
    for line in rows.splitlines():
        try:
            row = json.loads(line)
            name = names[row["Name"]]
            data[name] = measure(row, name, now)
        except (KeyError, ValueError):
            continue
    snapshot = {"sampledAt": int(now * 1000), "services": data}
    # The AWS root filesystem holds Docker volumes and release staging files.
    # Available space excludes reserved blocks and can be less than total - used.
    try:
        total, used, available = shutil.disk_usage("/")
    except OSError:
        return snapshot
    if total > 0:
        snapshot["disk"] = {
            "totalMiB": total // 2**20,
            "usedMiB": used // 2**20,
            "availableMiB": available // 2**20,
            "usedPercent": round(100 * used / total, 2),
        }
    return snapshot


def publish(snapshot):
    output = ROOT / "public"
    output.mkdir(parents=True, exist_ok=True)
    temporary = output / "metrics.tmp"
    temporary.write_text(json.dumps(snapshot, allow_nan=False))
    temporary.chmod(0o644)
    temporary.replace(output / "metrics.json")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", default="exchange-rs")
    parser.add_argument("--tunnel", action="store_true")
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()
    while True:
        try:
            publish(collect(args.project, args.tunnel))
        except (OSError, subprocess.SubprocessError, ValueError) as error:
            if args.once:
                raise
            print(f"Sampling failed ({type(error).__name__})", flush=True)
        if args.once:
            break
        time.sleep(10)
