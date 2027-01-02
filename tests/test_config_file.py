"""The lock a plugin and homeCore share on the plugin's config file, and the
write that goes with it.

homeCore and a plugin each read the config, changed it and wrote it whole;
at the same moment, one change was lost. The lock is a file every language
can make (homeCore's docs/plugin-development.md, §6); the name and the line
pinned here are pinned the same way in homeCore and in the other SDKs."""
import logging
import os
import re
import shutil
import stat
import subprocess
import threading
import time

import pytest

import homecore_plugin_sdk
from homecore_plugin_sdk import config_file
from homecore_plugin_sdk.config_file import STALE, WAIT, lock, lock_path, write


def take_by_hand(config, line):
    """Take the lock by the spec's steps, with none of the module's code."""
    fd = os.open(lock_path(config), os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    os.write(fd, line.encode())
    os.close(fd)


def date_lock(config, seconds_ago):
    """Make the lock file look last changed that long ago (ahead when negative)."""
    when = time.time() - seconds_ago
    os.utime(lock_path(config), (when, when))


def names(folder):
    return sorted(os.listdir(folder))


@pytest.fixture
def patient(monkeypatch):
    """Wait longer than the other side can take however busy the machine is:
    for the tests in which it is at work and has to be waited for."""
    monkeypatch.setattr(config_file, "WAIT", 60.0)


def test_the_module_is_exported():
    assert homecore_plugin_sdk.config_file is config_file
    assert "config_file" in homecore_plugin_sdk.__all__


def test_the_lock_file_is_the_one_homecore_uses():
    assert str(lock_path("/srv/hc/config/plugins/thermostat.toml")) == (
        "/srv/hc/config/plugins/.thermostat.toml.lock"
    )
    assert str(lock_path("config.toml")) == ".config.toml.lock"


def test_the_lock_is_a_file_with_the_holders_line_deleted_on_release(tmp_path):
    path = tmp_path / "config.toml"
    with lock(path) as held:
        assert held.held
        line = lock_path(path).read_bytes().decode()
        assert re.fullmatch(r"pid=%d at_ms=\d{13} id=[0-9a-f]{16}\n" % os.getpid(), line)
        if os.name != "nt":
            assert stat.S_IMODE(os.stat(lock_path(path)).st_mode) == 0o600
    assert names(tmp_path) == []
    held.release()  # a second release is nothing


def test_an_edit_waits_for_the_one_homecore_is_making(tmp_path, patient):
    path = tmp_path / "config.toml"
    path.write_text('level = "info"\nsetpoint = 20\n')
    take_by_hand(path, "pid=1 at_ms=1 id=00000000000000aa\n")
    core_read = path.read_text()

    def edit():
        with lock(path) as held:
            assert held.held
            write(path, path.read_text().replace("setpoint = 20", "setpoint = 22"))

    plugin = threading.Thread(target=edit)
    plugin.start()
    time.sleep(0.2)
    assert plugin.is_alive(), "the edit did not wait for the lock"
    path.write_text(core_read.replace("info", "debug"))
    os.unlink(lock_path(path))
    plugin.join(5)
    text = path.read_text()
    assert 'level = "debug"' in text
    assert "setpoint = 22" in text


def test_edits_made_at_once_all_land(tmp_path, patient):
    # Few of them: each write is synced to disk, and on a busy disk a long
    # queue of them outlasts the two-second wait.
    path = tmp_path / "config.toml"
    path.write_text("")

    def edit(n):
        with lock(path) as held:
            assert held.held
            write(path, path.read_text() + f"k{n} = true\n")

    threads = [threading.Thread(target=edit, args=(n,)) for n in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(10)
    text = path.read_text()
    for n in range(6):
        assert f"k{n} = true\n" in text, f"edit {n} was lost"
    assert names(tmp_path) == ["config.toml"]


def test_a_lock_held_too_long_is_given_up_on(tmp_path, caplog):
    path = tmp_path / "config.toml"
    stuck = lock(path)
    line = lock_path(path).read_bytes()
    started = time.monotonic()
    with caplog.at_level(logging.WARNING, logger="homecore_plugin_sdk.config_file"):
        second = lock(path)
    waited = time.monotonic() - started
    assert not second.held
    assert WAIT <= waited < WAIT + 2
    assert "without the lock" in caplog.text
    second.release()
    assert lock_path(path).read_bytes() == line
    stuck.release()
    assert not lock_path(path).exists()


def test_a_lock_left_by_a_dead_holder_is_taken_over(tmp_path, caplog):
    path = tmp_path / "config.toml"
    take_by_hand(path, "pid=999999 at_ms=1 id=00000000000000bb\n")
    date_lock(path, STALE + 1)
    started = time.monotonic()
    with caplog.at_level(logging.WARNING, logger="homecore_plugin_sdk.config_file"):
        held = lock(path)
    assert held.held
    assert time.monotonic() - started < 1
    assert "pid=999999" in caplog.text
    assert names(tmp_path) == [".config.toml.lock"]
    held.release()
    assert names(tmp_path) == []


def test_a_lock_dated_far_ahead_is_stale_and_a_recent_one_is_not(tmp_path):
    path = tmp_path / "config.toml"
    take_by_hand(path, "pid=999999 at_ms=1 id=00000000000000cc\n")
    date_lock(path, -60)
    with lock(path) as held:
        assert held.held
    take_by_hand(path, "pid=999999 at_ms=1 id=00000000000000dd\n")
    date_lock(path, 5)
    assert not lock(path).held
    date_lock(path, -5)
    assert not lock(path).held


def test_waiters_at_a_dead_lock_take_it_one_at_a_time(tmp_path, patient):
    path = tmp_path / "config.toml"
    path.write_text("")
    take_by_hand(path, "pid=999999 at_ms=1 id=00000000000000ee\n")
    date_lock(path, 60)
    unheld = []

    def edit(n):
        with lock(path) as held:
            if not held.held:
                unheld.append(n)
            write(path, path.read_text() + f"k{n} = true\n")

    threads = [threading.Thread(target=edit, args=(n,)) for n in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(10)
    assert unheld == []
    text = path.read_text()
    for n in range(6):
        assert f"k{n} = true\n" in text, f"edit {n} was lost"
    assert names(tmp_path) == ["config.toml"]


def test_a_dead_lock_is_taken_over_by_whoever_has_the_takeover_file(tmp_path):
    """Of several waiters that all saw a dead lock, the second used to take
    away the lock the first had just made in its place. Only the waiter that
    could create the takeover file may delete a dead lock: while another's is
    there the dead lock stands, and one left by a waiter that died itself is
    cleared away with it."""
    path = tmp_path / "config.toml"
    takeover = tmp_path / ".config.toml.lock.takeover"
    take_by_hand(path, "pid=999999 at_ms=1 id=00000000000000ff\n")
    date_lock(path, STALE + 1)
    takeover.write_text("pid=999998 at_ms=1 id=00000000000000fe\n")
    assert not lock(path).held
    assert lock_path(path).read_text() == "pid=999999 at_ms=1 id=00000000000000ff\n"

    date_lock(path, STALE + 1)
    long_ago = time.time() - STALE - 1
    os.utime(takeover, (long_ago, long_ago))
    started = time.monotonic()
    with lock(path) as held:
        assert held.held
        assert time.monotonic() - started < 1
        assert not takeover.exists()
    assert names(tmp_path) == []


def test_a_holder_that_lost_its_lock_leaves_the_new_holders_alone(tmp_path):
    path = tmp_path / "config.toml"
    slow = lock(path)
    date_lock(path, STALE + 1)
    following = lock(path)
    assert following.held
    line = lock_path(path).read_bytes()
    assert not slow.refresh()
    slow.release()
    assert lock_path(path).read_bytes() == line
    following.release()
    assert not lock_path(path).exists()


def test_a_refreshed_lock_is_not_taken_over(tmp_path):
    path = tmp_path / "config.toml"
    with lock(path) as slow:
        date_lock(path, STALE + 1)
        assert slow.refresh()
        assert abs(time.time() - os.stat(lock_path(path)).st_mtime) < 5


def test_a_lock_that_cant_be_made_is_given_up_on_at_once(tmp_path, caplog):
    path = tmp_path / "no-such-folder" / "config.toml"
    started = time.monotonic()
    with caplog.at_level(logging.WARNING, logger="homecore_plugin_sdk.config_file"):
        assert not lock(path).held
    assert time.monotonic() - started < 0.5
    assert "Could not create the lock file" in caplog.text


@pytest.mark.skipif(os.name == "nt", reason="file modes are a Unix matter")
def test_a_write_keeps_the_files_permissions_and_a_new_file_is_private(tmp_path):
    new = tmp_path / "new.toml"
    write(new, "a = 1\n")
    assert stat.S_IMODE(os.stat(new).st_mode) == 0o600
    kept = tmp_path / "kept.toml"
    kept.write_text("x")
    os.chmod(kept, 0o640)
    write(kept, b"y")
    assert stat.S_IMODE(os.stat(kept).st_mode) == 0o640
    assert kept.read_text() == "y"
    assert names(tmp_path) == ["kept.toml", "new.toml"]


def test_a_write_that_fails_leaves_the_old_file_and_nothing_beside_it(tmp_path):
    path = tmp_path / "config.toml"
    path.write_text("old")
    with pytest.raises(TypeError):
        write(path, 5)  # type: ignore[arg-type]
    assert path.read_text() == "old"
    assert names(tmp_path) == ["config.toml"]
    with pytest.raises(OSError):
        write(tmp_path / "no-such-folder" / "config.toml", "x")


# The lock taken by the spec's steps alone, in Node.js, with nothing but its
# standard library: holds it, says so, then counts up in the file under it.
NODE_PEER = r"""
const fs = require('fs'), path = require('path');
const [cfg, n] = [process.argv[1], Number(process.argv[2])];
const lock = path.join(path.dirname(cfg), '.' + path.basename(cfg) + '.lock');
const sleep = (ms) => Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms);
function take() {
  for (;;) {
    try {
      const fd = fs.openSync(lock, 'wx', 0o600);
      fs.writeSync(fd, `pid=${process.pid} at_ms=${Date.now()} id=0000000000000007\n`);
      fs.closeSync(fd);
      return;
    } catch (e) {
      if (e.code !== 'EEXIST') throw e;
      sleep(10);
    }
  }
}
take();
fs.writeSync(1, 'held\n');
sleep(400);
fs.unlinkSync(lock);
for (let i = 0; i < n; i++) {
  take();
  const v = Number(fs.readFileSync(cfg, 'utf8').trim() || 0);
  fs.writeFileSync(cfg + '.peer', String(v + 1));
  fs.renameSync(cfg + '.peer', cfg);
  fs.unlinkSync(lock);
  sleep(3);
}
"""


@pytest.mark.skipif(shutil.which("node") is None, reason="no node on this machine")
def test_another_process_in_another_language_shares_the_lock(tmp_path, patient):
    """The lock has to hold between processes and between languages: this
    side waits while a Node.js process holds it, and then both count up in
    one file, each under the lock; no count is lost."""
    path = tmp_path / "count.toml"
    path.write_text("0")
    peer = subprocess.Popen(
        ["node", "-e", NODE_PEER, str(path), "40"], stdout=subprocess.PIPE, text=True
    )
    try:
        assert peer.stdout.readline().strip() == "held"
        started = time.monotonic()
        with lock(path) as first:
            assert first.held
            assert time.monotonic() - started >= 0.15, "did not wait for the other process"
        for _ in range(40):
            with lock(path) as held:
                assert held.held
                write(path, str(int(path.read_text().strip()) + 1))
            time.sleep(0.003)
        assert peer.wait(30) == 0
    finally:
        if peer.poll() is None:
            peer.kill()
    assert path.read_text().strip() == "80"
