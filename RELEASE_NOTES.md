# Frequenz Dispatch Client Library Release Notes

## Summary

Dispatch streams now have no deadline by default and rely on gRPC keepalive to detect dead connections.

## Upgrading

- Interactive CLI history now lives at `$XDG_STATE_HOME/frequenz/dispatch/cli/history`. When `XDG_STATE_HOME` is unset, empty or relative, the base directory defaults to `~/.local/state`. The previous `~/.dispatch_cli_history.txt` is left untouched. If the history directory cannot be created, the CLI warns and keeps history in memory for the current session.

- `DispatchApiClient` no longer sets a five-minute stream deadline by default. Pass a `timedelta` as `stream_timeout` to keep a finite deadline. The public `stream_timeout` property now returns `None` when no deadline is configured.

## New Features

<!-- Here goes the main new features and examples or instructions on how to use them -->

## Bug Fixes

- Remove the default stream deadline that forced healthy subscriptions to reconnect every five minutes. Explicit stream timeouts remain supported.
- `DispatchApiClient.disconnect()` (and exiting the client as an async context manager) now stops every stream started with `stream()`, instead of leaving their background tasks running and retrying forever.
