import test from "node:test";
import assert from "node:assert/strict";
import { createStreamHub } from "../src/lib/stream-hub.mjs";

test("reconnect resumes exactly after Last-Event-ID", () => {
  const hub = createStreamHub(); const stream = hub.createStream();
  hub.publish(stream.id, "token", { text: "one" }); hub.publish(stream.id, "token", { text: "two" });
  const seen = []; hub.subscribe(stream.id, { afterEventId: 1, onEvent: (event) => seen.push(event.id) });
  assert.deepEqual(seen, [2]);
});

test("active subscribers receive ordered events and close at completion", () => {
  const hub = createStreamHub(); const stream = hub.createStream(); const seen = []; let closed = false;
  hub.subscribe(stream.id, { onEvent: (event) => seen.push(event.type), onClose: () => { closed = true; } });
  hub.publish(stream.id, "token", { text: "a" }); hub.finish(stream.id, { finishReason: "stop" });
  assert.deepEqual(seen, ["token", "done"]); assert.equal(closed, true);
});

test("partial upstream failure emits an inspectable terminal error", () => {
  const hub = createStreamHub(); const stream = hub.createStream(); const seen = [];
  hub.subscribe(stream.id, { onEvent: (event) => seen.push(event) }); hub.publish(stream.id, "token", { text: "partial" }); hub.failStream(stream.id, { message: "timeout", retryable: true });
  assert.equal(hub.getStream(stream.id).status, "failed"); assert.deepEqual(seen.at(-1).data, { retryable: true, message: "timeout" });
});
