const restate = require("@restatedev/restate-sdk");
const fs = require("node:fs");
const http2 = require("node:http2");

const greeter = restate.service({
  name: "Greeter",
  handlers: {
    greet: async (_ctx, event) => ({ message: `Hello, ${event.name}!` }),
  },
});

const server = http2.createServer(restate.createEndpointHandler({ services: [greeter] }));
server.listen(0, "127.0.0.1", () => {
  fs.writeFileSync("fixture-ports.tmp", JSON.stringify({ service: server.address().port }));
  fs.renameSync("fixture-ports.tmp", "fixture-ports.json");
});
