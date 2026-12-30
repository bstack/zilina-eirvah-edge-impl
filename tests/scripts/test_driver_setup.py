from __future__ import annotations

import hashlib
import io
import json

import driver_setup as driver
import pytest

SHA = "a" * 40


def test_plan_names_separate_environments_and_no_remote_operations(tmp_path):
    settings = driver.plan(tmp_path / "driver", SHA)

    assert settings["environments"] == ["controller", "tools", "runtime"]
    assert settings["remote_operations"] is False
    assert settings["uv_version"] == "0.4.20"
    assert "git" in settings["system_packages"]
    assert settings["lock_directory"] == "/var/lib/eirvah-study/campaign-locks"


@pytest.mark.parametrize("revision", ["main", "a" * 7, "", "x" * 40])
def test_plan_requires_a_full_commit(revision, tmp_path):
    with pytest.raises(ValueError):
        driver.plan(tmp_path / "driver", revision)


def test_plan_refuses_environment_inside_checkout():
    with pytest.raises(ValueError):
        driver.plan(driver.ROOT / "driver", SHA)


def test_install_without_execute_does_not_run_commands(monkeypatch, tmp_path):
    def forbidden(*args, **kwargs):
        raise AssertionError("No command allowed")

    monkeypatch.setattr(driver, "run", forbidden)
    settings = driver.plan(tmp_path / "driver", SHA)

    result = driver.install(settings, execute=False)

    assert result["status"] == "NOT EXECUTED"
    assert not (tmp_path / "driver").exists()


@pytest.mark.parametrize(
    "marker,distribution,machine",
    [
        (
            {"scenario": "D1", "role": "experiment_driver"},
            {"ID": "ubuntu", "VERSION_ID": "24.04"},
            "x86_64",
        ),
        ({"scenario": "D3", "role": "worker"}, {"ID": "ubuntu", "VERSION_ID": "24.04"}, "x86_64"),
        (
            {"scenario": "D3", "role": "experiment_driver"},
            {"ID": "debian", "VERSION_ID": "12"},
            "x86_64",
        ),
        (
            {"scenario": "D3", "role": "experiment_driver"},
            {"ID": "ubuntu", "VERSION_ID": "24.04"},
            "aarch64",
        ),
    ],
)
def test_validate_host_refuses_wrong_role_or_platform(marker, distribution, machine):
    with pytest.raises(ValueError):
        driver.validate_host(marker, distribution, machine)


def test_download_checks_bytes_before_installing(monkeypatch, tmp_path):
    payload = b"checked-local-tool"
    monkeypatch.setattr(driver.urllib.request, "urlopen", lambda *a, **k: io.BytesIO(payload))
    target = tmp_path / "tool"

    driver.checked_download(
        "https://example.invalid/tool", target, hashlib.sha256(payload).hexdigest()
    )

    assert target.read_bytes() == payload
    assert not target.with_suffix(".download").exists()


def test_download_bad_checksum_leaves_no_executable(monkeypatch, tmp_path):
    monkeypatch.setattr(driver.urllib.request, "urlopen", lambda *a, **k: io.BytesIO(b"wrong"))
    target = tmp_path / "tool"

    with pytest.raises(ValueError, match="checksum"):
        driver.checked_download("https://example.invalid/tool", target, "0" * 64)

    assert not target.exists()
    assert not target.with_suffix(".download").exists()


@pytest.fixture
def prepared_install(monkeypatch, tmp_path):
    marker = tmp_path / "marker.json"
    marker.write_text('{"scenario":"D3","role":"experiment_driver"}')
    monkeypatch.setattr(driver, "HOST_MARKER", marker)
    monkeypatch.setattr(driver.sys, "platform", "linux")
    monkeypatch.setattr(
        driver.platform, "freedesktop_os_release", lambda: {"ID": "ubuntu", "VERSION_ID": "24.04"}
    )
    monkeypatch.setattr(driver.platform, "machine", lambda: "x86_64")
    calls = []

    def fake_run(args, **kwargs):
        calls.append((args, kwargs))
        if args[:3] == ["git", "rev-parse", "HEAD"]:
            return SHA
        if "-c" in args:
            return "{}"
        return ""

    monkeypatch.setattr(driver, "run", fake_run)
    monkeypatch.setattr(
        driver, "checked_download", lambda url, target, expected: target.write_bytes(b"checked")
    )
    monkeypatch.setattr(driver, "verify", lambda prefix: {"status": "pass"})
    monkeypatch.setattr(
        driver, "campaign_locks", lambda path, **k: {"path": str(path), "mode": "0700"}
    )
    return tmp_path / "driver", calls


def test_install_records_isolated_runtime_and_activator(prepared_install):
    prefix, calls = prepared_install
    settings = driver.plan(prefix, SHA)

    receipt = driver.install(settings, execute=True)

    assert receipt["status"] == "installed"
    assert json.loads((prefix / "receipt.json").read_text())["verification"] == {"status": "pass"}
    assert "EIRVAH_DRIVER_PREFIX" in (prefix / "environment.sh").read_text()
    assert any(
        args[-2:] == ["sync", "--frozen"]
        and kw["env"]["UV_PROJECT_ENVIRONMENT"] == str(prefix / "runtime")
        for args, kw in calls
    )
    assert (prefix / "bin/kubectl").read_text().endswith('kubectl "$@"\n')


def test_install_failure_keeps_incomplete_receipt(prepared_install, monkeypatch):
    prefix, _calls = prepared_install

    def fail(*args, **kwargs):
        raise ValueError("failure")

    monkeypatch.setattr(driver, "checked_download", fail)

    with pytest.raises(ValueError):
        driver.install(driver.plan(prefix, SHA), execute=True)

    assert json.loads((prefix / "receipt.json").read_text())["status"] == "incomplete"


def test_verify_refuses_receipt_for_a_different_checkout(monkeypatch, tmp_path):
    prefix = tmp_path / "driver"
    prefix.mkdir()
    receipt = driver.plan(prefix, SHA)
    receipt["status"] = "installed"
    (prefix / "receipt.json").write_text(json.dumps(receipt))
    monkeypatch.setattr(driver, "run", lambda *a, **k: "b" * 40)

    with pytest.raises(ValueError, match="checkout/lock"):
        driver.verify(prefix)


def test_verify_refuses_changed_dependency_lock(monkeypatch, tmp_path):
    prefix = tmp_path / "driver"
    prefix.mkdir()
    receipt = driver.plan(prefix, SHA)
    receipt.update(status="installed", lock_sha256="0" * 64)
    (prefix / "receipt.json").write_text(json.dumps(receipt))
    monkeypatch.setattr(driver, "run", lambda *a, **k: SHA)

    with pytest.raises(ValueError, match="checkout/lock"):
        driver.verify(prefix)


@pytest.fixture
def lock_environment(tmp_path, monkeypatch):
    from pathlib import Path
    from types import SimpleNamespace

    path = tmp_path / "campaign-locks"
    stat = Path.stat
    mode = {"bits": 0o40700, "uid": 123}
    calls = []

    def metadata(value, **kwargs):
        original = stat(value, **kwargs)
        return (
            SimpleNamespace(st_mode=mode["bits"], st_uid=mode["uid"]) if value == path else original
        )

    def run(args):
        calls.append(args)
        path.mkdir()
        return ""

    monkeypatch.setattr(Path, "stat", metadata)
    monkeypatch.setattr(driver.os, "getuid", lambda: 123, raising=False)
    monkeypatch.setattr(driver.os, "getgid", lambda: 456, raising=False)
    monkeypatch.setattr(driver.os, "access", lambda *a: True)
    monkeypatch.setattr(driver, "run", run)
    return path, calls, mode


def test_driver_creates_private_campaign_locks_for_its_user(lock_environment):
    path, calls, _ = lock_environment

    result = driver.campaign_locks(path, create=True)

    assert result == {"path": str(path), "owner_uid": 123, "mode": "0700"}
    assert calls == [
        ["sudo", "-n", "install", "-d", "-m", "0700", "-o", "123", "-g", "456", str(path)]
    ]


def test_driver_preserves_existing_campaign_lock_files(lock_environment):
    path, calls, _ = lock_environment
    path.mkdir()
    lock = path / "running.lock"
    lock.write_text("existing-owner")

    result = driver.campaign_locks(path, create=True)

    assert result["mode"] == "0700"
    assert lock.read_text() == "existing-owner"
    assert calls == []


@pytest.mark.parametrize("mode,uid", [(0o40755, 123), (0o40700, 999)])
def test_driver_refuses_unsafe_existing_lock_directory_without_changing_it(
    lock_environment, mode, uid
):
    path, calls, metadata = lock_environment
    path.mkdir()
    metadata.update(bits=mode, uid=uid)

    with pytest.raises(ValueError, match="ownership and mode"):
        driver.campaign_locks(path, create=True)

    assert calls == []
    assert metadata == {"bits": mode, "uid": uid}


def test_driver_readonly_verification_does_not_create_missing_locks(lock_environment):
    path, calls, _ = lock_environment

    with pytest.raises(ValueError, match="not initialised"):
        driver.campaign_locks(path)

    assert not path.exists()
    assert calls == []
