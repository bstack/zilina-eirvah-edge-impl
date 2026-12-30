"""Local orchestration unit checks and a real SQLite/WAL archive integration check. No cluster I/O."""

import copy
import hashlib
import io
import json
import sqlite3
import subprocess
import sys
import tarfile
from datetime import UTC, datetime
from types import SimpleNamespace

import azure_writer_reset as reset
import pytest
from actuation_signal_publisher.ledger import CommandLedger
from azure_campaign import read


@pytest.fixture
def writer(tmp_path, monkeypatch):
    operations = []
    policy = {"ledger_path": "/var/lib/eirvah/commands.sqlite3", "retention_s": 86400}
    state = {"generation": 1, "damage": None}
    deployment = {
        "metadata": {"uid": "deployment-1"},
        "spec": {
            "replicas": 1,
            "strategy": {"type": "Recreate"},
            "template": {
                "spec": {
                    "containers": [
                        {
                            "name": reset.WRITER,
                            "volumeMounts": [{"name": "ledger", "mountPath": "/var/lib/eirvah"}],
                        }
                    ],
                    "volumes": [
                        {"name": "ledger", "persistentVolumeClaim": {"claimName": "ledger"}}
                    ],
                }
            },
        },
    }

    def journal():
        old = state["generation"] == 1
        return {
            "process_instance": str(
                1 if state["damage"] == "same-process" else state["generation"]
            ),
            "record_seq": 5992 if old else (4 if state["damage"] == "new-work" else 0),
            "capacity": 4096,
            "overflow": old or state["damage"] == "fresh-overflow",
        }

    class Cluster:
        def __init__(self, **binding):
            operations.append(("binding", binding))

        def run(self, *args, **kwargs):
            operations.append(args)
            if args[:2] == ("get", "deployment"):
                value = copy.deepcopy(deployment)
                if state["damage"] == "rolling":
                    value["spec"]["strategy"]["type"] = "RollingUpdate"
                if state["damage"] == "ephemeral-ledger":
                    value["spec"]["template"]["spec"]["volumes"] = [
                        {"name": "ledger", "emptyDir": {}}
                    ]
                return json.dumps(value)
            if args[:2] == ("get", "pods"):
                generation = 1 if state["damage"] == "same-pod" else state["generation"]
                return json.dumps(
                    {
                        "items": [
                            {
                                "metadata": {
                                    "name": "writer-" + str(generation),
                                    "uid": str(generation),
                                },
                                "status": {
                                    "phase": "Running",
                                    "containerStatuses": [{"ready": True}],
                                },
                            }
                        ]
                    }
                )
            if args[:2] == ("get", "pvc"):
                replaced = state["generation"] > 1 and state["damage"] == "replaced-pvc"
                return json.dumps(
                    {
                        "metadata": {"uid": "replacement" if replaced else "pvc-1"},
                        "status": {"phase": "Bound"},
                        "spec": {"volumeName": "pv-1"},
                    }
                )
            if args[:2] == ("rollout", "restart"):
                state["generation"] += 1
            if args[:2] == ("rollout", "status") and state["damage"] == "restart-timeout":
                raise TimeoutError("writer did not become ready")
            return ""

        def probe(self, *args):
            return {
                "remote": {
                    **journal(),
                    "writer_policy": policy,
                    "source_hashes": {"writer": "unchanged"},
                }
            }

    def archive(cluster, pod, selected_policy, output):
        operations.append(("archive", output.name))
        output.write_bytes(b"retained private journal and ledger")
        if output.name == "before.tgz" and state["damage"] == "archive-failed":
            raise OSError("archive unavailable")
        changed = output.name == "after.tgz" and state["damage"] == "changed-ledger"
        return {
            "journal": journal(),
            "ledger": {
                "schema_version": 1,
                "rows": 7,
                "sha256": "changed" if changed else "retained",
                "unsettled": 0,
            },
        }

    monkeypatch.setattr(reset, "Cluster", Cluster)
    monkeypatch.setattr(reset, "_archive", archive)
    request = {
        "request_sha256": "request-digest",
        "bindings": {"edge": {"context": "private-edge", "namespace": "plant"}},
    }
    return SimpleNamespace(
        request=request, operations=operations, state=state, output=tmp_path / "reset"
    )


def test_overflowed_prior_journal_is_archived_before_restart_and_ledger_is_retained(writer):
    result = reset.reset_writer(writer.request, writer.output)

    restart = writer.operations.index(("rollout", "restart", "deployment/" + reset.WRITER))
    assert writer.operations.index(("archive", "before.tgz")) < restart
    assert writer.operations.index(("archive", "after.tgz")) > restart
    assert result["status"] == "pass" and result["ledger_preserved"] and result["fresh_journal"]
    assert result["prior_journal_overflow"] is True
    assert result["ledger_claim"] == {"name": "ledger", "uid": "pvc-1", "volume": "pv-1"}
    assert set(result["archives"]) == {"before.tgz", "after.tgz"}
    assert ("binding", {"context": "private-edge", "namespace": "plant"}) in writer.operations
    assert read(writer.output / "receipt.json")["request_sha256"] == "request-digest"


@pytest.mark.parametrize("damage", ["archive-failed", "rolling", "ephemeral-ledger"])
def test_archive_or_single_writer_guard_failure_prevents_restart(writer, damage):
    writer.state["damage"] = damage

    with pytest.raises((OSError, ValueError)):
        reset.reset_writer(writer.request, writer.output)

    assert not any(op[:2] == ("rollout", "restart") for op in writer.operations)
    assert read(writer.output / "receipt.json")["status"] == "incomplete"


@pytest.mark.parametrize(
    "damage",
    [
        "restart-timeout",
        "same-pod",
        "same-process",
        "fresh-overflow",
        "new-work",
        "changed-ledger",
        "replaced-pvc",
    ],
)
def test_unverified_restart_or_history_change_never_returns_a_success_receipt(writer, damage):
    writer.state["damage"] = damage

    with pytest.raises((TimeoutError, ValueError)):
        reset.reset_writer(writer.request, writer.output)

    receipt = read(writer.output / "receipt.json")
    assert receipt["status"] == "incomplete"
    assert receipt.get("ledger_preserved") is not True
    assert (writer.output / "before.tgz").exists()


def test_consecutive_resets_preserve_the_same_ledger_and_archive_each_process(writer):
    first_output = writer.output / "first"
    second_output = writer.output / "second"

    first = reset.reset_writer(writer.request, first_output)
    second = reset.reset_writer(writer.request, second_output)

    assert first["new_pod_uid"] == second["old_pod_uid"]
    assert first["new_pod_uid"] != second["new_pod_uid"]
    assert first["ledger_claim"] == second["ledger_claim"]
    assert first["prior_journal_overflow"] is True
    assert second["prior_journal_overflow"] is False
    assert all(
        (folder / "before.tgz").exists() and (folder / "after.tgz").exists()
        for folder in (first_output, second_output)
    )


def test_ledger_mount_shadowed_by_ephemeral_storage_is_refused():
    deployment = {
        "spec": {
            "template": {
                "spec": {
                    "containers": [
                        {
                            "name": reset.WRITER,
                            "volumeMounts": [
                                {"name": "durable", "mountPath": "/var/lib/eirvah"},
                                {"name": "scratch", "mountPath": "/var/lib/eirvah/current"},
                            ],
                        }
                    ],
                    "volumes": [
                        {"name": "durable", "persistentVolumeClaim": {"claimName": "ledger"}},
                        {"name": "scratch", "emptyDir": {}},
                    ],
                }
            }
        }
    }
    cluster = SimpleNamespace(run=lambda *a: pytest.fail("must refuse before reading a claim"))

    with pytest.raises(ValueError, match="persistent claim"):
        reset._claim(
            cluster, deployment, {"ledger_path": "/var/lib/eirvah/current/commands.sqlite3"}
        )


def test_archive_program_preserves_committed_wal_rows_and_source_ledger(tmp_path):
    db_path = (tmp_path / "commands.sqlite3").resolve()
    ledger = CommandLedger(db_path)
    claim = ledger.claim("written", "digest", deadline=2000000000)
    ledger.mark_started("written", claim.token)
    ledger.complete("written", claim.token, written_at=datetime.now(UTC))
    root = tmp_path / "execution"
    root.mkdir()
    (root / "old").mkdir()
    journal = b'{"record_seq":1,"action":"device_acknowledged"}\n'
    (root / "old/journal.jsonl").write_bytes(journal)
    (root / "current.json").write_text(
        json.dumps(
            {
                "process_instance": "old",
                "record_seq": 1,
                "capacity": 4096,
                "overflow": False,
                "journal_file": "old/journal.jsonl",
            }
        )
    )
    connection = sqlite3.connect(db_path)
    try:
        connection.execute(
            "INSERT INTO commands(command_id,digest,state,keep_until) VALUES ('wal-only','digest','retryable',2000000000)"
        )
        connection.commit()
        assert db_path.with_name(db_path.name + "-wal").exists()
        args = json.dumps({"journal_root": str(root), "ledger_path": str(db_path)}).encode()

        captured = subprocess.run(
            [sys.executable, "-c", reset.ARCHIVE_SCRIPT],
            input=args,
            check=True,
            capture_output=True,
            timeout=20,
        ).stdout

        with tarfile.open(fileobj=io.BytesIO(captured), mode="r:gz") as archive:
            assert all(member.mode == 0o600 for member in archive.getmembers())
            snapshot = json.load(archive.extractfile("snapshot.json"))
            assert archive.extractfile("journal.jsonl").read() == journal
            backup_bytes = archive.extractfile("ledger.sqlite3").read()
        backup = tmp_path / "backup.sqlite3"
        backup.write_bytes(backup_bytes)
        with sqlite3.connect(backup) as db:
            rows = db.execute(
                "SELECT command_id,state FROM commands ORDER BY command_id"
            ).fetchall()
        assert rows == [("wal-only", "retryable"), ("written", "completed")]
        assert snapshot["ledger"]["rows"] == 2 and snapshot["ledger"]["unsettled"] == 0
        assert hashlib.sha256(backup_bytes).hexdigest() == snapshot["files"]["ledger.sqlite3"]
        assert connection.execute("SELECT COUNT(*) FROM commands").fetchone()[0] == 2
        assert ledger.lookup("written", "digest").outcome == "completed"
    finally:
        connection.close()


@pytest.mark.parametrize(
    "damage,reason", [("unsettled", "unsettled"), ("checksum", "checksum mismatch")]
)
def test_archive_validator_refuses_incomplete_evidence(tmp_path, monkeypatch, damage, reason):
    snapshot = {
        "ledger": {
            "schema_version": 1,
            "rows": 1,
            "sha256": "logical",
            "unsettled": 1 if damage == "unsettled" else 0,
        },
        "files": {
            name: hashlib.sha256(b"retained").hexdigest()
            for name in ("ledger.sqlite3", "journal.jsonl")
        },
    }

    def produce(*args, stdout, **kwargs):
        with tarfile.open(fileobj=stdout, mode="w:gz") as archive:
            for name, data in [
                ("snapshot.json", json.dumps(snapshot).encode()),
                ("ledger.sqlite3", b"tampered" if damage == "checksum" else b"retained"),
                ("journal.jsonl", b"retained"),
            ]:
                item = tarfile.TarInfo(name)
                item.size = len(data)
                archive.addfile(item, io.BytesIO(data))

    monkeypatch.setattr(reset.subprocess, "run", produce)
    cluster = SimpleNamespace(prefix=["never-kubectl"])

    with pytest.raises(ValueError, match=reason):
        reset._archive(
            cluster,
            "writer",
            {"ledger_path": "/var/lib/eirvah/commands.sqlite3"},
            tmp_path / "before.tgz",
        )

    assert (tmp_path / "before.tgz").exists()
