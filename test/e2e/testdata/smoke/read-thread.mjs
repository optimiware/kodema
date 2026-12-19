// Same typed client and route as the desktop's useActiveThread. Each invocation
// starts without a connection, cache, or previous user's OAuth session.
import { readFileSync } from "node:fs";
import { KodemaClient } from "../../../../sdk/ts/dist/client.js";

const [, , baseUrl, thread] = process.argv;
const token = readFileSync(0, "utf8").trim();
const client = new KodemaClient({ baseUrl, getAccessToken: () => token });
const view = await client.get("/api/v1/threads/{thread}", {
  params: { path: { thread } },
});
process.stdout.write(JSON.stringify(view));
