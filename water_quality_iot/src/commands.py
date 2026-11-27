"""Live command input handler (interactive keyboard + command file)."""

from __future__ import annotations

import queue
import sys
import threading
from dataclasses import dataclass
from pathlib import Path

HELP_TEXT = (
    "Commands: event [node_id] | clear_event | outage | online | "
    "supply_cut [node_id] | supply_restore [node_id] | status | quit | help"
)


@dataclass(frozen=True)
class Command:
    """Parsed live control command."""

    action: str
    target: str | None = None
    source: str = "keyboard"


def parse_command(raw: str, source: str = "keyboard") -> Command | None:
    """Parse one line of text into a Command, ignoring empty lines/comments."""
    cleaned = raw.strip()
    if not cleaned or cleaned.startswith("#"):
        return None
    parts = cleaned.split()
    action = parts[0].lower()
    target = parts[1] if len(parts) > 1 else None
    aliases = {
        "e": "event",
        "c": "clear_event",
        "o": "outage",
        "offline": "outage",
        "r": "online",
        "reconnect": "online",
        "cut": "supply_cut",
        "restore": "supply_restore",
        "s": "status",
        "q": "quit",
        "exit": "quit",
        "h": "help",
        "?": "help",
    }
    normalized = aliases.get(action, action)
    return Command(action=normalized, target=target, source=source)


class CommandReceiver:
    """Non-blocking command reader combining stdin keyboard input and a command file."""

    def __init__(
        self,
        command_file: str | Path | None = None,
        enable_stdin: bool = True,
    ) -> None:
        self._queue: queue.Queue[Command] = queue.Queue()
        self.command_file = Path(command_file) if command_file else None
        self._stop_event = threading.Event()
        self._stdin_thread: threading.Thread | None = None

        if self.command_file is not None:
            self.command_file.parent.mkdir(parents=True, exist_ok=True)
            self.command_file.write_text("", encoding="utf-8")

        if enable_stdin and sys.stdin is not None and sys.stdin.isatty():
            self._stdin_thread = threading.Thread(
                target=self._read_stdin_loop,
                name="stdin-command-reader",
                daemon=True,
            )
            self._stdin_thread.start()

    def _read_stdin_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                line = sys.stdin.readline()
            except OSError:
                break
            if not line:
                break
            cmd = parse_command(line, source="keyboard")
            if cmd is not None:
                self._queue.put(cmd)

    def _poll_command_file(self) -> None:
        if self.command_file is None or not self.command_file.exists():
            return
        try:
            content = self.command_file.read_text(encoding="utf-8")
            if not content.strip():
                return
            self.command_file.write_text("", encoding="utf-8")
        except OSError:
            return
        for line in content.splitlines():
            cmd = parse_command(line, source=f"file:{self.command_file.name}")
            if cmd is not None:
                self._queue.put(cmd)

    def poll(self) -> list[Command]:
        """Return all pending commands without blocking."""
        self._poll_command_file()
        items: list[Command] = []
        while True:
            try:
                items.append(self._queue.get_nowait())
            except queue.Empty:
                break
        return items

    def push(self, raw: str, source: str = "script") -> None:
        """Programmatically inject a command (used by scenario timelines or tests)."""
        cmd = parse_command(raw, source=source)
        if cmd is not None:
            self._queue.put(cmd)

    def stop(self) -> None:
        """Stop background stdin polling and remove empty command file."""
        self._stop_event.set()
        if self.command_file is not None and self.command_file.exists():
            try:
                if not self.command_file.read_text(encoding="utf-8").strip():
                    self.command_file.unlink()
            except OSError:
                pass
