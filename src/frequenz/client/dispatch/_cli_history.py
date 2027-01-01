# License: MIT
# Copyright © 2026 Frequenz Energy-as-a-Service GmbH

"""History for the interactive dispatch CLI."""

import os
from pathlib import Path

import asyncclick as click
from prompt_toolkit.history import FileHistory, History, InMemoryHistory


def create_history() -> History:
    """Use session-only history if the CLI state directory cannot be created."""
    state_home = Path(os.environ.get("XDG_STATE_HOME", ""))
    if not state_home.is_absolute():
        state_home = Path.home() / ".local" / "state"

    directory = state_home / "frequenz" / "dispatch" / "cli"
    try:
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    except OSError as error:
        click.echo(
            f"Warning: Cannot create history directory ({error}). "
            "Command history will only be kept in memory.",
            err=True,
        )
        return InMemoryHistory()

    return FileHistory(filename=str(directory / "history"))
