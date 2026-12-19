import { readFileSync } from "node:fs";
import { get } from "node:https";

// The stage API is forwarded to loopback. Connect to that address while
// verifying the certificate for the configured DNS name, as the CLI does.
// This probe only reads one endpoint and never follows a redirect.
export function verifiedGet(caFile, serverName) {
  const ca = caFile ? readFileSync(caFile) : undefined;
  return async (input, init) => {
    const request = new Request(input, init);
    if (request.method !== "GET") throw new Error("expected a read");
    return new Promise((resolve, reject) => {
      get(request.url, {
        ca,
        servername: serverName || undefined,
        minVersion: "TLSv1.2",
        rejectUnauthorized: true,
        headers: Object.fromEntries(request.headers),
        signal: request.signal,
      }, response => {
        resolve(new Response(response, {
          status: response.statusCode,
          headers: response.headers,
        }));
      }).on("error", reject);
    });
  };
}
