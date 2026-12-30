"""Archive bounded writer evidence and verify the durable ledger across a between-run restart."""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
import tarfile
from datetime import UTC, datetime
from pathlib import PurePosixPath

from azure_campaign import write
from campaign_e0 import stable_spec
from e0_capture import Cluster

WRITER = "actuation-signal-publisher"

# Read-only source connection plus a consistent SQLite backup; never initialise the service,
# prune records, remove files or import the ledger constructor in the target container.
ARCHIVE_SCRIPT = r"""
import collections,hashlib,io,json,sqlite3,sys,tarfile,tempfile,time
from contextlib import closing
from pathlib import Path
args=json.load(sys.stdin);root=Path(args['journal_root']);ledger=Path(args['ledger_path'])
assert ledger.is_absolute() and ledger.resolve()==ledger
meta=(root/'current.json').read_bytes();journal_meta=json.loads(meta)
path=(root/journal_meta['journal_file']).resolve()
assert path.is_relative_to(root.resolve())
journal=path.read_bytes()
with tempfile.TemporaryDirectory() as temporary:
 backup=Path(temporary)/'ledger.sqlite3'
 src=sqlite3.connect(ledger.resolve().as_uri()+'?mode=ro',uri=True,timeout=3)
 dst=sqlite3.connect(backup);deadline=time.monotonic()+10
 def progress(status,remaining,total):
  if time.monotonic()>deadline:raise TimeoutError('Writer ledger backup timed out')
 try:src.backup(dst,pages=128,progress=progress,sleep=.01)
 finally:dst.close();src.close()
 with closing(sqlite3.connect(backup)) as db:
  assert db.execute('PRAGMA quick_check').fetchall()==[('ok',)]
  version=db.execute('PRAGMA user_version').fetchone()[0]
  columns=[r[1] for r in db.execute('PRAGMA table_info(commands)')]
  rows=db.execute('SELECT * FROM commands ORDER BY command_id').fetchall()
  states=collections.Counter(r[columns.index('state')] for r in rows)
  fingerprint=hashlib.sha256(json.dumps([columns,rows],separators=(',',':'),allow_nan=False).encode()).hexdigest()
 if (root/'current.json').read_bytes()!=meta:raise RuntimeError('Writer changed while archiving')
 with backup.open('rb') as stream:db_hash=hashlib.file_digest(stream,'sha256').hexdigest()
 snapshot={'journal':journal_meta,'ledger':{'schema_version':version,'rows':len(rows),'sha256':fingerprint,'unsettled':states['preparing']+states['started']},'files':{'journal.jsonl':hashlib.sha256(journal).hexdigest(),'ledger.sqlite3':db_hash}}
 payload=json.dumps(snapshot,allow_nan=False).encode()
 with tarfile.open(fileobj=sys.stdout.buffer,mode='w|gz') as tar:
  for name,data in [('snapshot.json',payload),('journal.jsonl',journal)]:
   info=tarfile.TarInfo(name);info.size=len(data);info.mode=0o600;tar.addfile(info,io.BytesIO(data))
  info=tar.gettarinfo(str(backup),arcname='ledger.sqlite3');info.mode=0o600
  with backup.open('rb') as stream:tar.addfile(info,stream)
"""


def _file_hash(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _archive(cluster, pod, policy, output):
    with os.fdopen(os.open(output, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "wb") as stream:
        subprocess.run(
            [
                *cluster.prefix,
                "--request-timeout=15s",
                "exec",
                "-i",
                pod,
                "-c",
                WRITER,
                "--",
                "python",
                "-c",
                ARCHIVE_SCRIPT,
            ],
            input=json.dumps(
                {
                    "journal_root": "/tmp/eirvah-execution-evidence",
                    "ledger_path": policy["ledger_path"],
                }
            ).encode(),
            stdout=stream,
            stderr=subprocess.PIPE,
            timeout=20,
            check=True,
        )
    with tarfile.open(output, "r:gz") as archive:
        members = archive.getmembers()
        if (
            {m.name for m in members} != {"snapshot.json", "journal.jsonl", "ledger.sqlite3"}
            or len(members) != 3
            or any(not m.isfile() for m in members)
        ):
            raise ValueError("Invalid writer evidence archive")
        snapshot = json.load(archive.extractfile("snapshot.json"))
        if set(snapshot["files"]) != {"journal.jsonl", "ledger.sqlite3"}:
            raise ValueError("Incomplete writer archive inventory")
        for name, expected in snapshot["files"].items():
            if hashlib.file_digest(archive.extractfile(name), "sha256").hexdigest() != expected:
                raise ValueError("Writer archive checksum mismatch")
    if snapshot["ledger"]["schema_version"] != 1 or snapshot["ledger"]["unsettled"]:
        raise ValueError("Writer ledger is incompatible or has unsettled commands")
    return snapshot


def _pod(cluster):
    pods = json.loads(
        cluster.run("get", "pods", "-l", "app.kubernetes.io/name=" + WRITER, "-o", "json")
    )["items"]
    if len(pods) != 1:
        raise ValueError("Exactly one writer pod is required")
    pod = pods[0]
    containers = pod.get("status", {}).get("containerStatuses", [])
    if (
        pod["metadata"].get("deletionTimestamp")
        or pod.get("status", {}).get("phase") != "Running"
        or not containers
        or not all(c["ready"] for c in containers)
    ):
        raise ValueError("Writer pod is not ready")
    return pod


def _claim(cluster, deployment, policy):
    path = PurePosixPath(policy["ledger_path"])
    if not path.is_absolute() or ".." in path.parts:
        raise ValueError("Writer ledger path must be absolute and normalized")
    spec = deployment["spec"]["template"]["spec"]
    container = next(c for c in spec["containers"] if c["name"] == WRITER)
    mounts = [m for m in container.get("volumeMounts", []) if path.is_relative_to(m["mountPath"])]
    if not mounts:
        raise ValueError("Writer ledger requires a persistent mount")
    mount = max(mounts, key=lambda m: len(PurePosixPath(m["mountPath"]).parts))
    claims = [
        v["persistentVolumeClaim"]["claimName"]
        for v in spec.get("volumes", [])
        if v["name"] == mount["name"] and "persistentVolumeClaim" in v
    ]
    if mount.get("readOnly") or len(claims) != 1:
        raise ValueError("Writer ledger requires an identifiable writable persistent claim")
    claim = json.loads(cluster.run("get", "pvc", claims[0], "-o", "json"))
    if claim["status"]["phase"] != "Bound":
        raise ValueError("Writer ledger claim is not bound")
    return {
        "name": claims[0],
        "uid": claim["metadata"]["uid"],
        "volume": claim["spec"]["volumeName"],
    }


def reset_writer(request, output):
    """Called only by an explicitly executed, deployment-locked reset after parking the plant."""
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    cluster = Cluster(**request["bindings"]["edge"])
    receipt = {
        "scope": "between_run_writer_reset",
        "request_sha256": request["request_sha256"],
        "started_at": datetime.now(UTC).isoformat(),
        "status": "incomplete",
    }
    try:
        deployment = json.loads(cluster.run("get", "deployment", WRITER, "-o", "json"))
        if (
            deployment["spec"].get("replicas") != 1
            or deployment["spec"].get("strategy", {}).get("type") != "Recreate"
        ):
            raise ValueError("Writer reset requires one replica and Recreate strategy")
        old = _pod(cluster)
        before = cluster.probe(old["metadata"]["name"], WRITER, 0)["remote"]
        policy = before["writer_policy"]
        claim = _claim(cluster, deployment, policy)
        write(
            output / "before-runtime.json",
            {
                "deployment": deployment,
                "pod_uid": old["metadata"]["uid"],
                "probe": before,
                "ledger_claim": claim,
            },
        )
        receipt["stage"] = "archive_before_restart"
        archived = _archive(cluster, old["metadata"]["name"], policy, output / "before.tgz")
        write(output / "before.json", archived)
        if any(archived["journal"][k] != before[k] for k in ("process_instance", "record_seq")):
            raise ValueError("Writer changed before its archive was confirmed")
        if _pod(cluster)["metadata"]["uid"] != old["metadata"]["uid"]:
            raise ValueError("Writer pod changed before restart")
        receipt["stage"] = "restart"
        cluster.run("rollout", "restart", "deployment/" + WRITER)
        cluster.run("rollout", "status", "deployment/" + WRITER, "--timeout=60s", timeout=65)
        new = _pod(cluster)
        after = cluster.probe(new["metadata"]["name"], WRITER, 0)["remote"]
        receipt["stage"] = "verify_after_restart"
        restored = _archive(cluster, new["metadata"]["name"], policy, output / "after.tgz")
        write(output / "after.json", restored)
        actual = json.loads(cluster.run("get", "deployment", WRITER, "-o", "json"))
        if (
            actual["metadata"]["uid"] != deployment["metadata"]["uid"]
            or actual["spec"].get("replicas") != 1
            or stable_spec(actual["spec"]) != stable_spec(deployment["spec"])
        ):
            raise ValueError("Writer deployment changed during reset")
        if (
            new["metadata"]["uid"] == old["metadata"]["uid"]
            or after["process_instance"] == before["process_instance"]
        ):
            raise ValueError("Writer process did not restart")
        after_claim = _claim(cluster, actual, after["writer_policy"])
        write(
            output / "after-runtime.json",
            {
                "deployment": actual,
                "pod_uid": new["metadata"]["uid"],
                "probe": after,
                "ledger_claim": after_claim,
            },
        )
        if (
            after["writer_policy"] != policy
            or after["source_hashes"] != before["source_hashes"]
            or after_claim != claim
        ):
            raise ValueError("Writer policy, source or ledger volume changed")
        journal = restored["journal"]
        if (
            journal["process_instance"] != after["process_instance"]
            or journal["record_seq"] != 0
            or journal["overflow"]
            or after["record_seq"] != 0
            or after["overflow"]
        ):
            raise ValueError("Fresh writer journal was not confirmed")
        if restored["ledger"] != archived["ledger"]:
            raise ValueError("Writer ledger changed across reset")
        receipt.update(
            status="pass",
            ledger_preserved=True,
            fresh_journal=True,
            ledger_claim=claim,
            old_pod_uid=old["metadata"]["uid"],
            new_pod_uid=new["metadata"]["uid"],
            prior_journal_overflow=archived["journal"]["overflow"],
            archives={p.name: _file_hash(p) for p in (output / "before.tgz", output / "after.tgz")},
        )
        return receipt
    except BaseException as error:
        receipt["error_type"] = type(error).__name__
        raise
    finally:
        receipt["ended_at"] = datetime.now(UTC).isoformat()
        write(output / "receipt.json", receipt)
