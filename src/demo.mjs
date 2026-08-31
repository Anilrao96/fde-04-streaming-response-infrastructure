import { createStreamHub } from "./lib/stream-hub.mjs";
const hub = createStreamHub();
const stream = hub.createStream({ metadata: { requestId: "demo-1" } });
hub.publish(stream.id, "token", { text: "Reliable " });
hub.publish(stream.id, "token", { text: "streaming" });
const received = [];
hub.subscribe(stream.id, { afterEventId: 1, onEvent: (event) => received.push(event), onClose: () => received.push({ type: "closed" }) });
hub.finish(stream.id, { finishReason: "stop" });
console.log(JSON.stringify({ resumedAfterEvent: 1, received }, null, 2));
