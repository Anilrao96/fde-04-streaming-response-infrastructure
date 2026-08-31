# Streaming Response Infrastructure

A small, runnable service for long-lived AI responses. It creates a stream, persists a bounded event log, and exposes an SSE endpoint that can resume after a browser or mobile connection drops.

## Run

```bash
npm start
```

Create a stream:

```bash
curl -X POST http://localhost:3004/v1/streams -H "Content-Type: application/json" -d '{"prompt":"Stream this response token by token"}'
```

Subscribe using the returned `eventsUrl`:

```bash
curl -N http://localhost:3004/v1/streams/stream_1/events
```

Reconnect with `Last-Event-ID: 2` to replay only events after event 2. Send `{"failAfter": 2}` while creating a stream to observe a terminal, retryable partial-failure event.

## Verify

```bash
npm test
npm run demo
```

## Production upgrades

- Persist stream events in Redis Streams, NATS JetStream, or Kafka; use a retention policy that matches reconnect needs.
- Replace the demo generator with provider SSE/WebSocket adapters and propagate cancellation upstream.
- Authorize stream ownership and maintain per-tenant connection quotas.
- Apply a per-subscriber queue limit and disconnect clients that cannot drain; this demo awaits Node’s `drain` event before writing again.
