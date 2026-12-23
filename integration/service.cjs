const restate = require("@restatedev/restate-sdk");
const fs = require("node:fs");
const http = require("node:http");
const http2 = require("node:http2");

const ingress = new URL(`http://127.0.0.1:${process.argv[2]}`);

function record(file, value) {
  fs.appendFileSync(file, JSON.stringify(value) + "\n");
}

const orders = restate.service({
  name: "Orders",
  handlers: {
    ingest: async (ctx, event) => {
      const gate = event.hold ? ctx.awakeable() : undefined;
      await ctx.run("observe", () => {
        record("received.jsonl", { id: ctx.request().id, event, gate: gate?.id });
      });
      if (gate) await gate.promise;
      if (event.fail) throw new restate.TerminalError("intentional handler failure");
      return event;
    },
    release: async (ctx, id) => ctx.resolveAwakeable(id, true),
  },
});

const orderUpdates = restate.object({
  name: "OrderUpdates",
  handlers: {
    ingest: async (ctx, event) => {
      await ctx.run("observe", () => {
        record("order-updates.jsonl", { id: ctx.request().id, key: ctx.key, event });
      });
    },
  },
});

function recordTransfer(ctx, event, key) {
  return ctx.run("observe", () => {
    record("ledger.jsonl", { id: ctx.request().id, key, event });
  });
}

function keyedLedger(name) {
  return restate.object({
    name,
    handlers: {
      apply: async (ctx, event) => { await recordTransfer(ctx, event, ctx.key); },
      barrier: async () => {},
    },
  });
}

const analytics = restate.service({
  name: "Analytics",
  handlers: {
    record: async (ctx, event) => { await recordTransfer(ctx, event, null); },
  },
});

const service = http2.createServer(restate.createEndpointHandler({
  services: [orders, orderUpdates, keyedLedger("Ledger"), keyedLedger("CreditLedger"), keyedLedger("Payment"), analytics],
}));

const commitsReleased = () => fs.existsSync("release-held-commits");

function afterRelease(connection, forward, released = commitsReleased) {
  const timer = setInterval(() => {
    if (!released()) return;
    clearInterval(timer);
    forward();
  }, 25);
  connection.once("close", () => clearInterval(timer));
}

const retryFixture = (transport) => ({
  enabled: () => fs.existsSync(`kafka-retry-${transport}`),
  attempt(key, payload) {
    const submission = { key, event: JSON.parse(payload) };
    record(`kafka-attempts-${transport}.jsonl`, submission);
    return submission;
  },
  intercept(connection, submission, fail, forward) {
    // Offset 1 in whichever Kafka partition Connect receives first. Its
    // predecessor has already been acknowledged to the output.
    if (!this.gap && [2, 3].includes(submission.event.version)) {
      this.gap = submission.key;
      record(`kafka-failed-${transport}.jsonl`, submission);
      fail();
      return true;
    }
    if (submission.key !== this.gap || fs.existsSync("release-kafka-retry")) return false;
    record(`kafka-retried-${transport}.jsonl`, submission);
    afterRelease(connection, forward, () => fs.existsSync("release-kafka-retry"));
    return true;
  },
});

const httpRetry = retryFixture("http");
// Forward the request, but let tests control when Connect sees the acceptance.
const httpProxy = http.createServer((request, response) => {
  let submission;
  if (httpRetry.enabled()) {
    let payload = "";
    request.setEncoding("utf8").on("data", (chunk) => { payload += chunk; });
    request.on("end", () => { submission = httpRetry.attempt(request.headers["idempotency-key"], payload); });
  }
  const upstream = http.request({
    hostname: ingress.hostname,
    port: ingress.port,
    path: request.url,
    method: request.method,
    headers: request.headers,
  }, (result) => {
    if (result.statusCode !== 202 || (commitsReleased() && !submission)) {
      response.writeHead(result.statusCode, result.headers);
      result.pipe(response);
      return;
    }
    let body = "";
    result.setEncoding("utf8").on("data", (chunk) => { body += chunk; });
    result.on("end", () => {
      const forward = () => {
        response.writeHead(result.statusCode, result.headers);
        response.end(body);
      };
      if (submission && httpRetry.intercept(response, submission, () => {
        // A permanent sender error reaches Connect's output retry.
        response.writeHead(400).end();
      }, forward)) return;
      if (commitsReleased()) {
        forward();
      } else {
        record("held-http.jsonl", { status: result.statusCode, body: JSON.parse(body) });
        afterRelease(response, forward);
      }
    });
  });
  upstream.on("error", () => response.destroy());
  response.on("close", () => upstream.destroy());
  request.pipe(upstream);
});

function varint(bytes, start) {
  let value = 0n;
  for (let index = start; index < bytes.length; index++) {
    const byte = bytes[index];
    value |= BigInt(byte & 0x7f) << BigInt(7 * (index - start));
    if (byte < 0x80) return [value, index + 1];
  }
  throw new Error("truncated protobuf varint");
}

function committedOffset(body) {
  let index = 0;
  while (index < body.length) {
    const [tag, start] = varint(body, index);
    // IngestionResponse.last_committed is optional field 1, including when the offset is zero.
    if (tag === 8n) return varint(body, start)[0].toString();
    if (tag !== 18n && tag !== 26n) throw new Error(`unexpected ingestion response tag ${tag}`);
    const [length, end] = varint(body, start);
    index = end + Number(length);
  }
}

function protobufFields(body) {
  const fields = new Map();
  for (let index = 0; index < body.length;) {
    const [tag, start] = varint(body, index);
    const field = Number(tag >> 3n);
    if ((tag & 7n) === 0n) {
      const [value, end] = varint(body, start);
      fields.set(field, value);
      index = end;
    } else if ((tag & 7n) === 2n) {
      const [length, end] = varint(body, start);
      index = end + Number(length);
      fields.set(field, body.subarray(end, index));
    } else {
      throw new Error(`unexpected ingestion request tag ${tag}`);
    }
  }
  return fields;
}

function readFrames(connection, handle) {
  let pending = Buffer.alloc(0);
  connection.on("data", (chunk) => {
    pending = Buffer.concat([pending, chunk]);
    while (pending.length >= 5) {
      const end = 5 + pending.readUInt32BE(1);
      if (pending.length < end) return;
      if (pending[0] !== 0) throw new Error("unexpected compressed gRPC frame");
      handle(pending.subarray(5, end), pending.subarray(0, end));
      pending = pending.subarray(end);
    }
  });
}

// Forward credits and withhold only gRPC messages carrying a committed offset.
const grpcRetry = retryFixture("grpc");
const grpcProxy = http2.createServer();
grpcProxy.on("stream", (stream, headers) => {
  const testRetry = grpcRetry.enabled();
  const submissions = new Map();
  let failed = false;
  let heldRetryOffset;
  const session = http2.connect(ingress);
  const upstream = session.request({ ...headers, ":authority": ingress.host });
  session.on("error", () => stream.destroy());
  upstream.on("error", () => stream.destroy());
  stream.on("close", () => session.destroy());
  stream.on("error", () => session.destroy());
  upstream.on("response", (headers) => stream.respond(headers, { waitForTrailers: testRetry }));
  if (testRetry) {
    stream.on("wantTrailers", () => stream.sendTrailers({ "grpc-status": failed ? "3" : "0" }));
    readFrames(stream, (body) => {
      // IngestionRequest.invocation (3), then offset (1), idempotency_key (7), and payload (13).
      const invocation = protobufFields(body).get(3);
      if (!invocation) return;
      const fields = protobufFields(invocation);
      const offset = (fields.get(1) ?? 0n).toString();
      submissions.set(offset, grpcRetry.attempt(fields.get(7).toString(), fields.get(13)));
    });
  }
  stream.pipe(upstream);

  readFrames(upstream, (body, frame) => {
    if (failed) return;
    const offset = committedOffset(body);
    if (offset === heldRetryOffset && offset !== undefined && !fs.existsSync("release-kafka-retry")) return;
    const forward = () => stream.write(frame);
    const submission = submissions.get(offset);
    if (submission && grpcRetry.intercept(stream, submission, () => {
      failed = true;
      stream.end();
    }, forward)) {
      heldRetryOffset = offset;
      submissions.delete(offset);
      return;
    }
    if (offset === undefined || commitsReleased()) {
      forward();
    } else if (fs.existsSync("allow-one-grpc-commit")) {
      fs.unlinkSync("allow-one-grpc-commit");
      forward();
    } else {
      record("held-grpc.jsonl", { offset });
      afterRelease(stream, forward);
    }
  });
});

function ready(ports) {
  fs.writeFileSync("fixture-ports.tmp", JSON.stringify(ports));
  fs.renameSync("fixture-ports.tmp", "fixture-ports.json");
}

Promise.all(Object.entries({ service, http: httpProxy, grpc: grpcProxy }).map(
  ([name, server]) => new Promise((resolve) => {
    server.listen(0, "127.0.0.1", () => resolve([name, server.address().port]));
  }),
)).then((ports) => ready(Object.fromEntries(ports)));
