import { spawn } from "node:child_process";
import process from "node:process";

const VITE_URL = "http://127.0.0.1:5173";

function runSyncLike(command, args) {
  return new Promise((resolve, reject) => {
    const child = spawn(command, args, {
      stdio: "inherit",
      env: process.env,
    });
    child.on("exit", (code) => {
      if (code === 0) resolve();
      else reject(new Error(`${command} ${args.join(" ")} exited with ${code}`));
    });
    child.on("error", reject);
  });
}

async function waitForServer(url, timeoutMs = 20_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const res = await fetch(url);
      if (res.ok) return;
    } catch {
      // Retry until Vite is ready
    }
    await new Promise((r) => setTimeout(r, 200));
  }
  throw new Error(`Timed out waiting for Vite dev server at ${url}`);
}

await runSyncLike("npm", ["run", "build:sdk"]);
await runSyncLike("npm", ["run", "build:electron"]);

const vite = spawn("npx", ["vite"], {
  stdio: "inherit",
  env: process.env,
});

const shutdown = () => {
  if (!vite.killed) vite.kill("SIGTERM");
};
process.on("SIGINT", shutdown);
process.on("SIGTERM", shutdown);

try {
  await waitForServer(VITE_URL);
  const electron = spawn("npx", ["electron", "."], {
    stdio: "inherit",
    env: {
      ...process.env,
      VITE_DEV_SERVER_URL: VITE_URL,
    },
  });
  electron.on("exit", (code) => {
    shutdown();
    process.exit(code ?? 0);
  });
} catch (error) {
  shutdown();
  console.error(error);
  process.exit(1);
}
