"""Prepare a dedicated D3 driver; plan-only unless installation is explicit."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import re
import shlex
import subprocess
import sys
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
UV_VERSION = "0.4.20"
HOST_MARKER = Path("/etc/eirvah-infrastructure.json")
LOCK_DIRECTORY = "/var/lib/eirvah-study/campaign-locks"


def run(args: list[str], *, cwd: Path = ROOT, env: dict | None = None) -> str:
    return subprocess.check_output(
        args, cwd=cwd, env=env, text=True, stderr=subprocess.PIPE, timeout=600
    ).strip()


def plan(prefix: Path, revision: str) -> dict:
    prefix = prefix.expanduser().resolve()
    if not re.fullmatch(r"[0-9a-f]{40}", revision):
        raise ValueError("Select a full source commit SHA")
    if prefix == prefix.parent or prefix == ROOT or ROOT in prefix.parents:
        raise ValueError("Driver environments must be outside the repository and filesystem root")
    pins = json.loads((ROOT / "deploy/bootstrap/versions.json").read_text())
    return {
        "scope": "d3_driver_setup",
        "checkout": str(ROOT),
        "prefix": str(prefix),
        "revision": revision,
        "system_packages": ["git", "curl", "ca-certificates", "python3", "python3-venv"],
        "uv_version": UV_VERSION,
        "k3s_version": pins["k3s_version"],
        "k3s_sha256": pins["k3s_sha256"],
        "lock_sha256": hashlib.sha256((ROOT / "uv.lock").read_bytes()).hexdigest(),
        "environments": ["controller", "tools", "runtime"],
        "lock_directory": LOCK_DIRECTORY,
        "does_not_install": ["Azure CLI", "Terraform", "Docker", "Kubernetes server"],
        "remote_operations": False,
    }


def validate_host(marker: dict, distribution: dict, machine: str) -> None:
    if marker.get("scenario") != "D3" or marker.get("role") != "experiment_driver":
        raise ValueError("Only the owned Terraform D3 experiment driver may be installed")
    if (
        distribution.get("ID") != "ubuntu"
        or distribution.get("VERSION_ID") != "24.04"
        or machine != "x86_64"
    ):
        raise ValueError("Ubuntu 24.04 x86_64 is required")


def checked_download(url: str, destination: Path, expected: str) -> None:
    digest = hashlib.sha256()
    temporary = destination.with_suffix(".download")
    try:
        with urllib.request.urlopen(url, timeout=60) as response, temporary.open("xb") as output:
            while chunk := response.read(1024 * 1024):
                output.write(chunk)
                digest.update(chunk)
        if digest.hexdigest() != expected:
            raise ValueError("Driver kubectl binary checksum mismatch")
        temporary.replace(destination)
        destination.chmod(0o700)
    finally:
        temporary.unlink(missing_ok=True)


def campaign_locks(path: Path, *, create: bool = False) -> dict:
    """Prepare private driver locks without adopting or changing existing locks."""
    if path.is_symlink() or any(parent.is_symlink() for parent in path.parents):
        raise ValueError("Campaign lock directory must not use symbolic links")
    if not path.exists():
        if not create:
            raise ValueError("Campaign lock directory is not initialised")
        run(
            [
                "sudo",
                "-n",
                "install",
                "-d",
                "-m",
                "0700",
                "-o",
                str(os.getuid()),
                "-g",
                str(os.getgid()),
                str(path),
            ]
        )
    info = path.stat()
    if not path.is_dir() or info.st_uid != os.getuid() or info.st_mode & 0o7777 != 0o700:
        raise ValueError("Campaign locks require driver ownership and mode 0700")
    if not os.access(path, os.R_OK | os.W_OK | os.X_OK):
        raise ValueError("Campaign lock directory is not accessible to the driver")
    return {"path": str(path), "owner_uid": info.st_uid, "mode": "0700"}


def verify(prefix: Path) -> dict:
    receipt = json.loads((prefix / "receipt.json").read_text())
    if receipt.get("status") != "installed" or receipt.get("scope") != "d3_driver_setup":
        raise ValueError("No complete driver installation receipt")
    if (
        run(["git", "rev-parse", "HEAD"]) != receipt["revision"]
        or hashlib.sha256((ROOT / "uv.lock").read_bytes()).hexdigest() != receipt["lock_sha256"]
    ):
        raise ValueError("Driver receipt does not match the selected checkout/lock")
    if hashlib.sha256((prefix / "bin/k3s").read_bytes()).hexdigest() != receipt["k3s_sha256"]:
        raise ValueError("Driver kubectl binary changed")
    if receipt.get("lock_directory") != LOCK_DIRECTORY:
        raise ValueError("Driver receipt has no supported campaign lock directory")
    locks = campaign_locks(Path(receipt["lock_directory"]))
    client = json.loads(run([str(prefix / "bin/kubectl"), "version", "--client", "-o", "json"]))
    controller = run(
        [str(prefix / "controller/bin/python"), "-c", "import ansible; print(ansible.__version__)"]
    )
    runtime = run(
        [
            str(prefix / "runtime/bin/python"),
            "-c",
            "import aio_pika,asyncua,pymodbus,nats,prometheus_client; print('runtime-imports-ok')",
        ]
    )
    return {
        "status": "pass",
        "kubectl_client": client,
        "ansible_version": controller,
        "runtime": runtime,
        "campaign_locks": locks,
    }


def install(settings: dict, *, execute: bool) -> dict:
    if not execute:
        return {"status": "NOT EXECUTED", "plan": settings}
    if sys.platform != "linux" or sys.version_info < (3, 12):
        raise ValueError("Execute with Linux Python 3.12+")
    validate_host(
        json.loads(HOST_MARKER.read_text()),
        platform.freedesktop_os_release(),
        platform.machine(),
    )
    prefix = Path(settings["prefix"])
    prefix.mkdir(mode=0o700, parents=True, exist_ok=False)
    receipt = {**settings, "status": "incomplete"}

    def save() -> None:
        (prefix / "receipt.json").write_text(json.dumps(receipt, indent=2) + "\n")

    save()
    try:
        run(["sudo", "-n", "apt-get", "update"])
        run(["sudo", "-n", "apt-get", "install", "-y", *settings["system_packages"]])
        if run(["git", "rev-parse", "HEAD"]) != settings["revision"]:
            raise ValueError("Checkout differs from selected source revision")
        if run(["git", "status", "--porcelain", "--untracked-files=normal"]):
            raise ValueError("Install from a clean recorded checkout")
        for name in ("controller", "tools"):
            run([sys.executable, "-m", "venv", str(prefix / name)])
        run(
            [
                str(prefix / "controller/bin/python"),
                "-m",
                "pip",
                "install",
                "-r",
                str(ROOT / "deploy/bootstrap/requirements-controller.txt"),
            ]
        )
        run([str(prefix / "tools/bin/python"), "-m", "pip", "install", "uv==" + UV_VERSION])
        environment = {**os.environ, "UV_PROJECT_ENVIRONMENT": str(prefix / "runtime")}
        run([str(prefix / "tools/bin/uv"), "sync", "--frozen"], env=environment)
        (prefix / "bin").mkdir(mode=0o700)
        release = settings["k3s_version"].replace("+", "%2B")
        checked_download(
            f"https://github.com/k3s-io/k3s/releases/download/{release}/k3s",
            prefix / "bin/k3s",
            settings["k3s_sha256"],
        )
        wrapper = prefix / "bin/kubectl"
        wrapper.write_text(
            "#!/bin/sh\nexec " + shlex.quote(str(prefix / "bin/k3s")) + ' kubectl "$@"\n'
        )
        wrapper.chmod(0o700)
        (prefix / "environment.sh").write_text(
            "export EIRVAH_DRIVER_PREFIX="
            + shlex.quote(str(prefix))
            + "\n"
            + "export PATH="
            + shlex.quote(str(prefix / "bin"))
            + ":"
            + shlex.quote(str(prefix / "tools/bin"))
            + ':"$PATH"\n'
            + "export UV_PROJECT_ENVIRONMENT="
            + shlex.quote(str(prefix / "runtime"))
            + "\n"
        )
        if settings.get("lock_directory") != LOCK_DIRECTORY:
            raise ValueError("Unsupported driver campaign lock directory")
        receipt["campaign_locks"] = campaign_locks(Path(settings["lock_directory"]), create=True)
        receipt["status"] = "installed"
        save()
        receipt["verification"] = verify(prefix)
        receipt["packages"] = json.loads(
            run(
                [
                    str(prefix / "runtime/bin/python"),
                    "-c",
                    "import importlib.metadata as m,json; print(json.dumps({d.metadata['Name']:d.version for d in m.distributions()}))",
                ]
            )
        )
        save()
        return receipt
    except BaseException:
        receipt["status"] = "incomplete"
        save()
        raise


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["plan", "install", "verify"])
    parser.add_argument("--prefix", type=Path, required=True)
    parser.add_argument("--revision")
    parser.add_argument("--execute", action="store_true")
    args = parser.parse_args()
    try:
        if args.command == "verify":
            value = verify(args.prefix.resolve())
        else:
            settings = plan(args.prefix, args.revision or "")
            value = settings if args.command == "plan" else install(settings, execute=args.execute)
        print(json.dumps(value, indent=2))
        return 0
    except (ValueError, OSError, subprocess.SubprocessError) as exc:
        print(
            "driver setup stopped: " + type(exc).__name__ + "; inspect the private receipt",
            file=sys.stderr,
        )
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
