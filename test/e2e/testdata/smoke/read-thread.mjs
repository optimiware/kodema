// Same typed client and route as the desktop's useActiveThread. Each invocation
// starts without a connection, cache, or previous user's OAuth session.
import { readFileSync } from "node:fs";
import { KodemaClient } from "../../../../sdk/ts/dist/client.js";
import { verifiedGet } from "./verified-fetch.mjs";

const [, , baseUrl, thread, caFile, serverName] = process.argv;
const token = readFileSync(0, "utf8").trim();
const client = new KodemaClient({
  baseUrl,
  getAccessToken: () => token,
  fetch: verifiedGet(caFile, serverName),
});
const view = await client.get("/api/v1/threads/{thread}", {
  params: { path: { thread } },
});
process.stdout.write(JSON.stringify(view));
