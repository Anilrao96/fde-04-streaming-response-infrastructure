import http from "node:http";
import { URL } from "node:url";
import { createStreamHub } from "./lib/stream-hub.mjs";

const hub = createStreamHub();
const port = Number(process.env.PORT ?? 3004);

http.createServer(async (req, res) => {
  try {
    const url = new URL(req.url, `http://${req.headers.host}`);
    if (req.method === "GET" && url.pathname === "/health") return json(res, 200, { ok: true, service: "streaming-response-infrastructure" });
    if (req.method === "POST" && url.pathname === "/v1/streams") {
      const body = await readBody(req);
      const stream = hub.createStream({ metadata: { requestId: body.requestId ?? null } });
      void generateDemoResponse(stream.id, body);
      return json(res, 202, { ...stream, eventsUrl: `/v1/streams/${stream.id}/events` });
    }
    const eventsMatch = url.pathname.match(/^\/v1\/streams\/([^/]+)\/events$/);
    if (req.method === "GET" && eventsMatch) return sse(req, res, eventsMatch[1]);
    const streamMatch = url.pathname.match(/^\/v1\/streams\/([^/]+)$/);
    if (req.method === "GET" && streamMatch) return json(res, 200, hub.getStream(streamMatch[1]));
    return json(res, 404, { error: { message: "Route not found", code: "not_found" } });
  } catch (error) { return json(res, error.statusCode ?? 500, { error: { message: error.message, code: error.code ?? "internal_error" } }); }
}).listen(port, () => console.log(`Streaming service listening on http://localhost:${port}`));

function sse(req, res, streamId) {
  res.writeHead(200, { "content-type": "text/event-stream", "cache-control": "no-cache", connection: "keep-alive", "x-accel-buffering": "no" });
  const afterEventId = Number(req.headers["last-event-id"] ?? 0);
  let chain = Promise.resolve();
  const unsubscribe = hub.subscribe(streamId, {
    afterEventId,
    onEvent: (event) => { chain = chain.then(() => writeEvent(res, event)); },
    onClose: () => { void chain.then(() => res.end()); }
  });
  req.on("close", unsubscribe);
}

async function writeEvent(res, event) {
  const payload = `id: ${event.id}\nevent: ${event.type}\ndata: ${JSON.stringify(event.data)}\n\n`;
  if (!res.write(payload)) await new Promise((resolve) => res.once("drain", resolve));
}

async function generateDemoResponse(id, input) {
  const words = String(input.prompt ?? "Hello from a resumable streaming response.").split(/\s+/);
  try {
    for (const [index, word] of words.entries()) {
      await wait(90);
      if (input.failAfter === index) { hub.failStream(id, { message: "Provider connection interrupted", retryable: true, partialTokens: index }); return; }
      hub.publish(id, "token", { index, text: `${word}${index < words.length - 1 ? " " : ""}` });
    }
    hub.finish(id, { finishReason: "stop", tokenCount: words.length });
  } catch (error) { hub.failStream(id, { message: error.message, retryable: true }); }
}

function wait(ms) { return new Promise((resolve) => setTimeout(resolve, ms)); }
function readBody(req) { return new Promise((resolve, reject) => { let raw = ""; req.on("data", c => raw += c); req.on("end", () => { try { resolve(raw ? JSON.parse(raw) : {}); } catch { const e = new Error("Invalid JSON body"); e.statusCode = 400; reject(e); } }); req.on("error", reject); }); }
function json(res, status, value) { res.writeHead(status, { "content-type": "application/json; charset=utf-8" }); res.end(JSON.stringify(value, null, 2)); }
