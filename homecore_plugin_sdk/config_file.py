"""Changing the plugin's own config file without undoing homeCore's change.

homeCore writes a plugin's config file too: a save in the plugin's settings,
its log level, a broker password minted for it. A plugin that saves something
there itself read the file, changed it and wrote it whole, and so did
homeCore, with nothing between the two processes: when both did it at once,
whichever wrote last put back the other's old values, and one change was lost
without a word.

Both sides hold a lock from reading the file to writing it back:

.. code-block:: python

    from homecore_plugin_sdk import config_file

    with config_file.lock(path):
        text = path.read_text()
        config_file.write(path, text.replace("old", "new"))

**The lock** is a file, made with the standard library alone, so homeCore and
the SDKs in every language take it alike. The rules (the spec is §6 of
homeCore's ``docs/plugin-development.md``; change nothing here without it):

- **Name**: ``.<config file name>.lock`` beside the config (:func:`lock_path`).
- **Take**: create it, failing if it exists (``open(..., "x")``), and write
  one line, ``pid=<pid> at_ms=<unix ms> id=<16 hex digits>\\n``. Whoever
  created it holds the lock. The line is for people and for the holder to
  know its own lock again; nothing else reads it.
- **Release**: delete it, if it still holds the holder's own line.
- **Wait**: when it exists, try again after 5 to 15 ms (picked at random each
  time) for up to 2 s, then log a warning and go ahead without it.
- **Stale**: a lock file changed more than 10 s ago (or dated more than 10 s
  ahead) was left by a holder that died. A waiter that sees one creates
  ``.<name>.lock.takeover`` the same exclusive way, so that one waiter at a
  time is here; looks at the lock again; deletes it if it is still stale;
  deletes the takeover file; and tries to create the lock like anyone else.
  A takeover file that is itself 10 s old is deleted.
- **Holding long**: an edit holds the lock for milliseconds. A holder that
  could take seconds calls :meth:`ConfigLock.refresh` at least every 5 s.
"""

from __future__ import annotations

import logging
import os
import random
import secrets
import time
from pathlib import Path
from typing import Union

logger = logging.getLogger(__name__)

#: Seconds :func:`lock` waits for the other side. Each holds the lock for one
#: read and one write; longer means a holder that is stuck, and waiting on it
#: would hang the plugin's command handling.
WAIT = 2.0

#: Seconds a waiter pauses between tries: from this up to :data:`RETRY_SPREAD`
#: more, picked anew each time. Waiters that all paused the same 10 ms fell in
#: step with the holders, and one of them could find the lock taken at every
#: try for the whole wait.
RETRY = 0.005

#: See :data:`RETRY`: tries are 5 to 15 ms apart, 10 ms on average.
RETRY_SPREAD = 0.01

#: A lock file not changed for this many seconds was left by a holder that
#: died: far above the milliseconds an edit takes, even on a slow disk.
STALE = 10.0

_WINDOWS = os.name == "nt"

PathLike = Union[str, "os.PathLike[str]"]


def lock_path(config: PathLike) -> Path:
    """The lock file for the config file at ``config``: ``.<file name>.lock``
    beside it (``config/.config.toml.lock``). homeCore uses the same."""
    config = Path(config)
    return config.with_name(f".{config.name or 'config'}.lock")


def _unique() -> str:
    """Sixteen hex digits no other holder has."""
    return secrets.token_hex(8)


def _pause() -> None:
    """Pause before the next try at the lock."""
    time.sleep(RETRY + random.random() * RETRY_SPREAD)


def _owner_line() -> bytes:
    return f"pid={os.getpid()} at_ms={int(time.time() * 1000)} id={_unique()}\n".encode()


def _create(at: Path, line: bytes) -> None:
    """Create the lock file, failing when it exists, and write ``line``."""
    fd = os.open(at, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    try:
        try:
            os.write(fd, line)
        finally:
            os.close(fd)
    except OSError as e:
        # Ours, and no use half-written: don't leave it in everyone's way.
        try:
            os.unlink(at)
        except OSError as gone:
            logger.warning(
                "Could not delete the config lock file %s after failing to write "
                "it (%s); writers take it over once it is %d s old",
                at, gone, STALE,
            )
        raise e


def _is_stale(changed: float) -> bool:
    """Whether a lock file last changed at ``changed`` was left behind. A time
    far ahead counts too: after the clock is set back, a dead holder's lock
    would otherwise stand until the clock caught up."""
    return abs(time.time() - changed) > STALE


def _age_is_stale(at: Path) -> "bool | None":
    """Whether the file at ``at`` is stale; None when it is not there."""
    try:
        return _is_stale(os.stat(at).st_mtime)
    except FileNotFoundError:
        return None


def _clear_if_stale(at: Path) -> bool:
    """Take the lock file out of the way if a dead holder left it. True when
    the lock may be free now and is worth trying at once.

    Deleting a lock that looks stale is not enough: of two waiters that both
    saw it stale, the second would delete the lock the first had made in its
    place a moment before. So the look and the delete are done by one waiter
    at a time, the one that could create the takeover file beside the lock,
    and it looks again once it has that."""
    try:
        stale = _age_is_stale(at)
    except OSError:
        return False  # can't tell its age: wait it out
    if stale is None:
        return True  # released since the try that found it
    if not stale:
        return False
    takeover = at.with_name(f"{at.name}.takeover")
    try:
        _create(takeover, _owner_line())
    except FileExistsError:
        # Another waiter is at it. Unless it died there: its takeover file is
        # then as old as a dead lock, and goes.
        try:
            if _age_is_stale(takeover):
                os.unlink(takeover)
                logger.warning(
                    "The file %s was over %d s old: a writer stopped in the "
                    "middle of taking over a dead config lock. It is deleted",
                    takeover, STALE,
                )
        except FileNotFoundError:
            pass
        except OSError as e:
            logger.warning(
                "Could not delete %s, left by a writer that stopped in the "
                "middle of taking over a dead config lock (%s). Until it is "
                "deleted the dead lock stands, and writers go ahead without "
                "the lock after waiting %d s",
                takeover, e, WAIT,
            )
        return False
    except OSError as e:
        # The lock's own folder, where creating the lock just found a file:
        # not expected, and the wait running out says what follows.
        logger.debug(
            "Could not create %s to take over a dead config lock (%s); trying again",
            takeover, e,
        )
        return False
    try:
        # The second look, now that no other waiter can be between its own
        # look and its delete.
        try:
            stale = _age_is_stale(at)
        except OSError:
            return False
        if stale is None:
            return True
        if not stale:
            return False  # another waiter took it over and holds it now
        try:
            owner = at.read_bytes().decode("utf-8", "replace").strip()[:80]
        except OSError:
            owner = ""
        try:
            os.unlink(at)
        except FileNotFoundError:
            return True
        except OSError as e:
            # Windows refuses while someone has it open; the next try sees.
            logger.debug(
                "Could not delete the dead config lock file %s (%s); trying again", at, e
            )
            return False
        logger.warning(
            "The config lock file %s was over %d s old: its holder (%s) stopped "
            "without releasing it. It is taken over",
            at, STALE, owner,
        )
        return True
    finally:
        try:
            os.unlink(takeover)
        except FileNotFoundError:
            pass
        except OSError as e:
            logger.warning(
                "Could not delete %s after taking over a dead config lock (%s). "
                "Other writers delete it once it is %d s old; until then a dead "
                "lock is not taken over",
                takeover, e, STALE,
            )


class ConfigLock:
    """Held from reading the config file to writing it back. Use it in a
    ``with``, or call :meth:`release` when the file is written."""

    def __init__(self, at: Path | None, line: bytes) -> None:
        self._at = at
        self._line = line

    @property
    def held(self) -> bool:
        """Whether the lock was taken. False after the logged fallback: the
        edit goes ahead unguarded."""
        return self._at is not None

    def _still_own(self, at: Path, doing: str) -> bool:
        """Whether the lock file still holds this holder's line. It does not
        after a waiter took the lock over as stale: the file is then someone
        else's (or gone) and must be left alone."""
        try:
            found = at.read_bytes()
        except FileNotFoundError:
            logger.warning(
                "The config lock file %s is gone before it was %s: it was taken "
                "over as left behind (this holder had it for over %d s) or "
                "deleted by hand. If another writer changed the config "
                "meanwhile, one of the two changes was lost",
                at, doing, STALE,
            )
            return False
        except OSError as e:
            logger.warning(
                "Could not read the config lock file %s to check it is still "
                "this writer's (%s), so it is not %s. Other writers take it "
                "over once it is %d s old",
                at, e, doing, STALE,
            )
            return False
        if found != self._line:
            logger.warning(
                "The config lock file %s is another writer's now: this one held "
                "it for over %d s and it was taken over as left behind. It is "
                "not %s; if both wrote the config, one of the two changes was lost",
                at, STALE, doing,
            )
            return False
        return True

    def refresh(self) -> bool:
        """Say the holder is still at work, by setting the lock file's time to
        now. An edit needs none of this; call it at least every 5 s from work
        that could hold the lock for seconds, or a waiter takes the lock for
        one left by a dead process. False (logged) when the lock is not held
        any more."""
        at = self._at
        if at is None or not self._still_own(at, "refreshed"):
            return False
        try:
            os.utime(at, None)
            return True
        except OSError as e:
            logger.warning(
                "Could not refresh the config lock file %s (%s). If this edit "
                "runs for more than %d s in all, another writer takes the lock "
                "as left behind and one of the two changes can be lost",
                at, e, STALE,
            )
            return False

    def release(self) -> None:
        """Let the next one in. Safe to call twice."""
        at, self._at = self._at, None
        if at is None or not self._still_own(at, "released"):
            return
        # On Windows a file someone has open (a waiter looking at it) can't
        # be deleted for that moment.
        tries = 0
        while True:
            try:
                os.unlink(at)
                return
            except FileNotFoundError:
                return
            except OSError as e:
                if _WINDOWS and isinstance(e, PermissionError) and tries < 5:
                    tries += 1
                    _pause()
                    continue
                logger.warning(
                    "Could not delete the config lock file %s (%s). Other "
                    "writers wait %d s and go ahead without the lock until it "
                    "is %d s old, then take it over; it can be deleted by hand",
                    at, e, WAIT, STALE,
                )
                return

    def __enter__(self) -> "ConfigLock":
        return self

    def __exit__(self, *exc: object) -> None:
        self.release()

    def __del__(self) -> None:
        # A lock that was never released would stand for ten seconds.
        if getattr(self, "_at", None) is not None:
            try:
                self.release()
            except Exception:  # the interpreter may be shutting down
                pass


def lock(config: PathLike) -> ConfigLock:
    """Take the lock for the config file at ``config``, waiting up to two
    seconds for homeCore (or another thread of this plugin) to finish its own
    edit.

    Never raises for the lock itself: when the lock file cannot be made, or
    the other side holds it too long, that is logged and the returned lock
    holds nothing (``held`` is False), so the edit still happens, as it did
    before there was a lock. This blocks for the wait.
    """
    config = Path(config)
    at = lock_path(config)
    line = _owner_line()
    started = time.monotonic()
    while True:
        try:
            _create(at, line)
            return ConfigLock(at, line)
        except FileExistsError:
            pass
        except OSError as e:
            # Windows says "access denied" of a file that is being deleted.
            if not (_WINDOWS and isinstance(e, PermissionError)):
                logger.warning(
                    "Could not create the lock file %s for the config file %s "
                    "(%s). The config is changed without it; if homeCore saves "
                    "this plugin's settings at the same moment, one of the two "
                    "changes can be lost. Check that the folder exists and can "
                    "be written",
                    at, config, e,
                )
                return ConfigLock(None, line)
        if time.monotonic() - started >= WAIT:
            logger.warning(
                "The config file %s has been locked by another writer "
                "(homeCore, or this plugin) for over %d s, far longer than an "
                "edit takes. The config is changed without the lock; if that "
                "writer is still at work, one of the two changes can be lost. "
                "A lock left by a writer that died is taken over once it is "
                "%d s old",
                config, WAIT, STALE,
            )
            return ConfigLock(None, line)
        if not _clear_if_stale(at):
            _pause()


def write(path: PathLike, data: Union[bytes, str]) -> None:
    """Write the config file at ``path`` whole: to a file beside it, then
    moved into place, so a reader never sees half of it and a crash midway
    leaves the old one. A file that exists keeps its permissions; a new one
    is the owner's only, since a config holds the plugin's broker password.

    ``data`` is bytes, or text written as UTF-8. Call it with the
    :func:`lock` held when the new text was made from the old. Raises
    ``OSError`` when the file cannot be written.
    """
    path = Path(path)
    if isinstance(data, str):
        data = data.encode("utf-8")
    # A name of this write's own: two threads writing at once after the lock
    # could not be had must not write into one file.
    tmp = path.with_name(f".{path.name or 'config'}.tmp.{os.getpid()}.{_unique()}")
    try:
        fd = os.open(tmp, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        try:
            if not _WINDOWS:
                try:
                    os.fchmod(fd, os.stat(path).st_mode & 0o7777)
                except FileNotFoundError:
                    pass
            view = memoryview(data)
            while view:
                view = view[os.write(fd, view):]
            os.fsync(fd)
        finally:
            os.close(fd)
        os.replace(tmp, path)
    except BaseException:
        # Best effort: the error raised is the one that matters.
        try:
            os.unlink(tmp)
        except FileNotFoundError:
            pass
        except OSError as e:
            logger.warning(
                "Could not remove %s after a failed write of the config file "
                "(%s); it can be deleted by hand",
                tmp, e,
            )
        raise
