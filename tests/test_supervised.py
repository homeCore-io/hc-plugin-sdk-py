"""A plugin homeCore started goes when homeCore does."""

import os
import signal
import subprocess
import sys
import textwrap
import time

import pytest

from homecore_plugin_sdk.supervised import decide


def test_watches_only_when_core_is_the_parent():
    assert decide("4242", 4242) == 4242
    # Started through a launcher that stayed: its parent isn't core.
    assert decide("4242", 5000) is None
    # Not started by core at all.
    assert decide(None, 4242) is None
    assert decide("", 4242) is None
    assert decide("core", 4242) is None


@pytest.mark.skipif(os.name != "posix", reason="parents are only re-assigned on posix")
def test_a_plugin_stops_when_the_core_that_started_it_is_killed(tmp_path):
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    pid_file = tmp_path / "plugin.pid"
    # The plugin: watches, writes its pid, then waits as a plugin would.
    plugin = textwrap.dedent(
        f"""
        import os, sys, time
        sys.path.insert(0, {root!r})
        from homecore_plugin_sdk import supervised
        supervised.watch("plugin.test")
        open({str(pid_file)!r}, "w").write(str(os.getpid()))
        time.sleep(60)
        """
    )
    # Core: starts the plugin with its own id set, then waits to be killed.
    core = textwrap.dedent(
        f"""
        import os, subprocess, sys, time
        env = dict(os.environ, HOMECORE_SUPERVISED=str(os.getpid()))
        subprocess.Popen([sys.executable, "-c", {plugin!r}], env=env)
        time.sleep(60)
        """
    )
    proc = subprocess.Popen([sys.executable, "-c", core])
    try:
        for _ in range(600):
            if pid_file.exists() and pid_file.read_text():
                break
            time.sleep(0.05)
        child = int(pid_file.read_text())
        os.kill(proc.pid, signal.SIGKILL)
        proc.wait()
        deadline = time.time() + 8
        while time.time() < deadline:
            try:
                os.kill(child, 0)
            except ProcessLookupError:
                return
            time.sleep(0.1)
        os.kill(child, signal.SIGKILL)
        pytest.fail("the plugin kept running after the core that started it was killed")
    finally:
        if proc.poll() is None:
            proc.kill()


@pytest.mark.skipif(os.name != "posix", reason="parents are only re-assigned on posix")
def test_a_plugin_whose_core_died_before_it_connected_stops(tmp_path):
    """It took itself for one started through a launcher, and ran on beside
    the next core's copy."""
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    says = tmp_path / "says"
    plugin = textwrap.dedent(
        f"""
        import os, sys, time
        sys.path.insert(0, {root!r})
        from homecore_plugin_sdk import supervised
        core = os.getppid()
        open({str(says)!r}, "a").write("started\\n")
        while os.getppid() == core:
            time.sleep(0.01)
        supervised.watch("plugin.test")
        open({str(says)!r}, "a").write("stayed\\n")
        """
    )
    core = textwrap.dedent(
        f"""
        import os, subprocess, sys, time
        env = dict(os.environ, HOMECORE_SUPERVISED=str(os.getpid()))
        p = subprocess.Popen([sys.executable, "-c", {plugin!r}], env=env)
        while not os.path.exists({str(says)!r}):
            time.sleep(0.01)
        """
    )
    # The plugin holds the pipe too, so this returns once both have gone.
    subprocess.run([sys.executable, "-c", core], stderr=subprocess.PIPE, timeout=60)
    assert says.read_text() == "started\n"


@pytest.mark.skipif(os.name != "posix", reason="parents are only re-assigned on posix")
def test_a_plugin_that_goes_with_its_core_runs_its_stop_hook(tmp_path):
    """It ended on the spot, its on_stop not run."""
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    says = tmp_path / "says"
    plugin = textwrap.dedent(
        f"""
        import sys, threading, time
        sys.path.insert(0, {root!r})
        from homecore_plugin_sdk import PluginBase, supervised
        def say(what):
            with open({str(says)!r}, "a") as f:
                f.write(what)
        class P(PluginBase):
            PLUGIN_ID = "plugin.orphan"
            def on_command(self, device_id, payload): pass
            def on_stop(self): say("left safe;")
        # Not run(): with no broker it ends at once, and here core's has gone.
        supervised.watch("plugin.orphan", P().stop)
        say("started;")
        time.sleep(60)
        """
    )
    core = textwrap.dedent(
        f"""
        import os, subprocess, sys, time
        env = dict(os.environ, HOMECORE_SUPERVISED=str(os.getpid()))
        p = subprocess.PIPE
        subprocess.Popen([sys.executable, "-c", {plugin!r}], env=env, stdout=p, stderr=p)
        time.sleep(60)
        """
    )
    proc = subprocess.Popen([sys.executable, "-c", core])

    def said(what):
        deadline = time.time() + 20
        while time.time() < deadline:
            if says.exists() and what in says.read_text():
                return True
            time.sleep(0.05)
        return False

    try:
        assert said("started;")
        os.kill(proc.pid, signal.SIGKILL)
        proc.wait()
        assert said("left safe;")
    finally:
        if proc.poll() is None:
            proc.kill()
