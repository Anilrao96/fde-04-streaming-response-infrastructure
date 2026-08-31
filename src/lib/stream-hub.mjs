function fail(message, statusCode = 400, code = "bad_request") {
  const error = new Error(message);
  error.statusCode = statusCode;
  error.code = code;
  throw error;
}

export function createStreamHub({ now = () => Date.now(), retentionLimit = 500 } = {}) {
  const streams = new Map();
  let sequence = 0;

  function createStream(input = {}) {
    const id = `stream_${++sequence}`;
    streams.set(id, { id, status: "running", createdAt: new Date(now()).toISOString(), metadata: input.metadata ?? {}, events: [], subscribers: new Set(), nextEventId: 0 });
    return snapshot(streams.get(id));
  }

  function publish(streamId, type, data = {}) {
    const stream = requireStream(streamId);
    if (stream.status !== "running") fail("Cannot publish to a closed stream", 409, "stream_closed");
    const event = { id: ++stream.nextEventId, type, data, createdAt: new Date(now()).toISOString() };
    stream.events.push(event);
    if (stream.events.length > retentionLimit) stream.events.shift();
    for (const subscriber of stream.subscribers) subscriber(event);
    return event;
  }

  function finish(streamId, data = {}) {
    const stream = requireStream(streamId);
    if (stream.status !== "running") return snapshot(stream);
    publish(streamId, "done", data);
    stream.status = "completed";
    closeSubscribers(stream);
    return snapshot(stream);
  }

  function failStream(streamId, data = {}) {
    const stream = requireStream(streamId);
    if (stream.status !== "running") return snapshot(stream);
    publish(streamId, "error", { retryable: Boolean(data.retryable), message: data.message ?? "Upstream streaming failure", ...data });
    stream.status = "failed";
    closeSubscribers(stream);
    return snapshot(stream);
  }

  function subscribe(streamId, { afterEventId = 0, onEvent, onClose = () => {} }) {
    const stream = requireStream(streamId);
    if (afterEventId < Math.max(0, (stream.events[0]?.id ?? 1) - 1)) fail("Requested replay is outside the retention window", 410, "replay_expired");
    const replay = stream.events.filter((event) => event.id > afterEventId);
    for (const event of replay) onEvent(event);
    if (stream.status !== "running") { onClose(); return () => {}; }
    const subscriber = (event) => onEvent(event);
    subscriber.onClose = onClose;
    stream.subscribers.add(subscriber);
    return () => stream.subscribers.delete(subscriber);
  }

  function getStream(streamId) { return snapshot(requireStream(streamId)); }
  function requireStream(streamId) { const stream = streams.get(streamId); if (!stream) fail("Stream not found", 404, "stream_not_found"); return stream; }
  function closeSubscribers(stream) { for (const subscriber of stream.subscribers) subscriber.onClose(); stream.subscribers.clear(); }
  function snapshot(stream) { return { id: stream.id, status: stream.status, createdAt: stream.createdAt, metadata: stream.metadata, lastEventId: stream.nextEventId, eventCount: stream.events.length }; }
  return { createStream, publish, finish, failStream, subscribe, getStream, streams };
}
