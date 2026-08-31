# Architecture

```text
Provider stream -> stream hub/event log -> SSE clients
                         |                  |
                         +-- replay by ID <--+ reconnect with Last-Event-ID
```

Events have monotonically increasing IDs per stream. The SSE endpoint replays events newer than `Last-Event-ID`, then attaches the subscriber for live events. It writes serially and waits for the HTTP response `drain` signal, avoiding unbounded buffering for a slow client.

`done` and `error` are terminal events. Failed streams retain partial output plus retryability metadata so a client can display what arrived and choose whether to start a retry.
