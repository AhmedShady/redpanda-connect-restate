const fs = require("node:fs");
const http2 = require("node:http2");
const { timingSafeEqual } = require("node:crypto");

const upstreamOrigin = new URL(process.argv[2]);
const credentials = process.argv[3];
const read = (name) => fs.readFileSync(`${credentials}/${name}`);
const expected = Buffer.from(`Bearer ${read("token").toString().trimEnd()}`);
const maxConcurrentStreams = 64;
const server = http2.createSecureServer({
  ca: read("ca.pem"),
  cert: read("server.pem"),
  key: read("server.key"),
  minVersion: "TLSv1.2",
  requestCert: true,
  rejectUnauthorized: true,
  settings: { maxConcurrentStreams },
});

// Reuse a cleartext upstream connection per authenticated connection.
const backends = new WeakMap();
server.on("session", (session) => {
  session.on("error", () => session.destroy());
  session.once("close", () => backends.get(session)?.destroy());
});

server.on("stream", (stream, { authorization, ...headers }) => {
  stream.on("error", () => {});
  const supplied = Buffer.from(authorization || "");
  const grpc = headers["content-type"]?.startsWith("application/grpc");
  if (supplied.length !== expected.length || !timingSafeEqual(supplied, expected)) {
    stream.respond(grpc
      ? { ":status": 200, "content-type": "application/grpc", "grpc-status": "16" }
      : { ":status": 401 }, { endStream: true });
    stream.resume();
    return;
  }

  const client = stream.session;
  let backend = backends.get(client);
  if (!backend || backend.closed || backend.destroyed) {
    backend = http2.connect(upstreamOrigin, { peerMaxConcurrentStreams: maxConcurrentStreams });
    backends.set(client, backend);
    backend.on("error", () => backend.destroy());
  }
  const request = backend.request({
    ...headers,
    ":scheme": "http",
    ":authority": upstreamOrigin.host,
  });

  let trailers = {};
  request.on("response", (responseHeaders, flags) => {
    if (!stream.destroyed) {
      const headersOnly = flags & http2.constants.NGHTTP2_FLAG_END_STREAM;
      stream.respond(responseHeaders, { waitForTrailers: grpc && !headersOnly });
    }
  });
  request.on("trailers", (headers) => { trailers = headers; });
  stream.on("wantTrailers", () => stream.sendTrailers(trailers));
  request.on("error", () => stream.close(http2.constants.NGHTTP2_INTERNAL_ERROR));
  stream.on("close", () => request.close(http2.constants.NGHTTP2_CANCEL));
  request.pipe(stream);
  stream.pipe(request);
});

function ready(port) {
  fs.writeFileSync("secure-port.tmp", String(port));
  fs.renameSync("secure-port.tmp", "secure-port");
}

server.listen(0, "127.0.0.1", () => ready(server.address().port));
