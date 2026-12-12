#!/usr/bin/env node
/**
 * Cross-platform Electron desktop packaging and verification driver.
 *
 * Usage:
 *   node scripts/package.mjs [--version <ver>] [--platform <linux|darwin|win32>]
 *                            [--arch <x64|arm64>...] [--dir] [--output <dir>]
 *                            [--skip-build] [--no-verify]
 *
 * - Stamps `--version` into the packaged app metadata via electron-builder
 *   (`extraMetadata.version`) without modifying `app/package.json` in git.
 * - Builds cleanly unsigned when `CSC_LINK` is unset; signs (and optionally
 *   notarizes on macOS when Apple credentials are set) when `CSC_LINK` is set.
 * - Verifies packaged `app.asar` contains `dist/electron`, `dist/renderer`,
 *   `@kodema/sdk` (plus runtime deps), exact stamped version, and zero symlinks.
 * - Normalizes produced installer filenames to:
 *     kodema-desktop_<version>_<os>_<arch>.<ext>
 */

import { spawn } from "node:child_process";
import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import process from "node:process";
import { fileURLToPath } from "node:url";

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const appDir = path.resolve(__dirname, "..");
const repoRoot = path.resolve(appDir, "..");
const require = createRequire(import.meta.url);

const SEMVER_RE = /^\d+\.\d+\.\d+(-[0-9A-Za-z.-]+)?$/;

function die(message) {
  console.error(`package.mjs: ${message}`);
  process.exit(1);
}

function normalizePlatform(raw) {
  switch ((raw || process.platform).toLowerCase()) {
    case "darwin":
    case "mac":
    case "macos":
      return "darwin";
    case "linux":
      return "linux";
    case "win32":
    case "win":
    case "windows":
      return "win32";
    default:
      die(`unsupported platform: ${raw}`);
  }
}

function parseArgs(argv) {
  const opts = {
    version: "",
    platform: normalizePlatform(process.platform),
    arches: [],
    dirOnly: false,
    outputDir: "",
    skipBuild: false,
    verify: true,
  };

  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    switch (arg) {
      case "--version":
        opts.version = argv[++i] ?? die("--version requires a value");
        break;
      case "--platform":
        opts.platform = normalizePlatform(argv[++i] ?? die("--platform requires a value"));
        break;
      case "--arch": {
        const raw = argv[++i] ?? die("--arch requires a value");
        for (const item of raw.split(",").map((s) => s.trim()).filter(Boolean)) {
          if (item !== "x64" && item !== "arm64") {
            die(`unsupported arch '${item}' (expected x64 or arm64)`);
          }
          if (!opts.arches.includes(item)) {
            opts.arches.push(item);
          }
        }
        break;
      }
      case "--dir":
        opts.dirOnly = true;
        break;
      case "--output":
        opts.outputDir = path.resolve(argv[++i] ?? die("--output requires a value"));
        break;
      case "--skip-build":
        opts.skipBuild = true;
        break;
      case "--verify":
        opts.verify = true;
        break;
      case "--no-verify":
        opts.verify = false;
        break;
      case "-h":
      case "--help":
        console.log(
          "Usage: node scripts/package.mjs [--version <ver>] [--platform <linux|darwin|win32>] [--arch <x64|arm64>] [--dir] [--output <dir>] [--skip-build] [--no-verify]",
        );
        process.exit(0);
      default:
        die(`unknown option: ${arg}`);
    }
  }

  if (!opts.version) {
    const versionFile = path.join(repoRoot, "VERSION");
    if (fs.existsSync(versionFile)) {
      opts.version = fs.readFileSync(versionFile, "utf8").trim();
    } else {
      const pkg = JSON.parse(fs.readFileSync(path.join(appDir, "package.json"), "utf8"));
      opts.version = String(pkg.version ?? "").trim();
    }
  }
  if (!SEMVER_RE.test(opts.version)) {
    die(`invalid version '${opts.version}' (expected MAJOR.MINOR.PATCH with optional -suffix)`);
  }

  if (opts.arches.length === 0) {
    if (opts.dirOnly) {
      const hostArch = process.arch === "arm64" ? "arm64" : "x64";
      opts.arches = [hostArch];
    } else if (opts.platform === "darwin") {
      opts.arches = ["arm64", "x64"];
    } else if (opts.platform === "linux") {
      opts.arches = ["x64", "arm64"];
    } else {
      opts.arches = ["x64"];
    }
  }

  if (!opts.dirOnly && !opts.outputDir) {
    opts.outputDir = path.join(appDir, "release", "artifacts");
  }

  return opts;
}

function runCommand(command, args, options = {}) {
  return new Promise((resolve, reject) => {
    const child = spawn(command, args, {
      cwd: options.cwd ?? appDir,
      env: options.env ?? process.env,
      stdio: "inherit",
      shell: options.shell ?? false,
    });
    child.on("error", reject);
    child.on("exit", (code) => {
      if (code === 0) {
        resolve();
      } else {
        reject(new Error(`${command} ${args.join(" ")} exited with code ${code}`));
      }
    });
  });
}

function findUnpackedAppDirs(releaseDir, platform, arches) {
  const dirs = [];
  for (const arch of arches) {
    if (platform === "linux") {
      const candidate =
        arch === "x64"
          ? path.join(releaseDir, "linux-unpacked")
          : path.join(releaseDir, `linux-${arch}-unpacked`);
      dirs.push({ arch, dir: candidate });
    } else if (platform === "darwin") {
      const candidate =
        arch === "x64"
          ? path.join(releaseDir, "mac")
          : path.join(releaseDir, `mac-${arch}`);
      dirs.push({ arch, dir: candidate });
    } else if (platform === "win32") {
      const candidate =
        arch === "x64"
          ? path.join(releaseDir, "win-unpacked")
          : path.join(releaseDir, `win-${arch}-unpacked`);
      dirs.push({ arch, dir: candidate });
    }
  }
  return dirs;
}

function verifyPackagedApp(unpackedDir, platform, expectedVersion) {
  const asar = require("@electron/asar");
  const resourcesDir =
    platform === "darwin"
      ? path.join(unpackedDir, "Kodema.app", "Contents", "Resources")
      : path.join(unpackedDir, "resources");
  const asarPath = path.join(resourcesDir, "app.asar");

  if (!fs.existsSync(asarPath)) {
    die(`expected packaged archive not found: ${asarPath}`);
  }

  const rawHeader = asar.getRawHeader(asarPath).header;
  const symlinks = [];
  const entries = new Set();
  function walk(node, prefix) {
    if (prefix) {
      entries.add(prefix);
    }
    if (node.link) {
      symlinks.push(`${prefix} -> ${node.link}`);
    }
    if (node.files) {
      for (const [name, child] of Object.entries(node.files)) {
        walk(child, prefix ? `${prefix}/${name}` : name);
      }
    }
  }
  walk(rawHeader, "");

  if (symlinks.length > 0) {
    die(`packaged app.asar contains disallowed symlinks:\n  ${symlinks.join("\n  ")}`);
  }

  const requiredFiles = [
    "package.json",
    "dist/electron/main.js",
    "dist/electron/preload.js",
    "dist/electron/security.js",
    "dist/electron/package.json",
    "dist/renderer/index.html",
    "node_modules/@kodema/sdk/package.json",
    "node_modules/@kodema/sdk/dist/index.js",
    "node_modules/@kodema/sdk/dist/client.js",
    "node_modules/@kodema/sdk/dist/sse.js",
    "node_modules/@kodema/sdk/dist/thread.js",
    "node_modules/openapi-fetch/package.json",
    "node_modules/openapi-typescript-helpers/package.json",
  ];
  for (const rel of requiredFiles) {
    if (!entries.has(rel)) {
      die(`packaged app.asar (${asarPath}) is missing required file: ${rel}`);
    }
  }

  const hasRendererJs = Array.from(entries).some(
    (e) => e.startsWith("dist/renderer/assets/") && e.endsWith(".js"),
  );
  const hasRendererCss = Array.from(entries).some(
    (e) => e.startsWith("dist/renderer/assets/") && e.endsWith(".css"),
  );
  if (!hasRendererJs || !hasRendererCss) {
    die(`packaged app.asar (${asarPath}) is missing built renderer JS/CSS assets`);
  }

  const pkg = JSON.parse(asar.extractFile(asarPath, "package.json").toString("utf8"));
  if (pkg.version !== expectedVersion) {
    die(`packaged package.json version is '${pkg.version}', expected '${expectedVersion}'`);
  }
  if (pkg.main !== "dist/electron/main.js") {
    die(`packaged package.json main is '${pkg.main}', expected 'dist/electron/main.js'`);
  }

  const electronPkg = JSON.parse(
    asar
      .extractFile(asarPath, path.join("dist", "electron", "package.json"))
      .toString("utf8"),
  );
  if (electronPkg.type !== "commonjs") {
    die(`packaged dist/electron/package.json type is '${electronPkg.type}', expected 'commonjs'`);
  }

  const iconFile =
    platform === "darwin"
      ? path.join(resourcesDir, "icon.icns")
      : path.join(resourcesDir, "icon.png");
  if (!fs.existsSync(iconFile)) {
    die(`packaged app icon not found: ${iconFile}`);
  }

  console.log(
    `verified ${asarPath} (version=${pkg.version}, entries=${entries.size}, symlinks=0, icon=${path.basename(iconFile)})`,
  );
}

function expectedArtifactsFor(platform, arches, version) {
  const specs = [];
  for (const arch of arches) {
    if (platform === "darwin") {
      specs.push(
        {
          canonical: `kodema-desktop_${version}_darwin_${arch}.dmg`,
          candidates: [`kodema-desktop_${version}_darwin_${arch}.dmg`],
        },
        {
          canonical: `kodema-desktop_${version}_darwin_${arch}.zip`,
          candidates: [`kodema-desktop_${version}_darwin_${arch}.zip`],
        },
      );
    } else if (platform === "linux") {
      const appImageArchAliases = arch === "x64" ? ["x64", "x86_64"] : [arch];
      const debArchAliases = arch === "x64" ? ["x64", "amd64"] : [arch];
      specs.push(
        {
          canonical: `kodema-desktop_${version}_linux_${arch}.AppImage`,
          candidates: appImageArchAliases.map(
            (a) => `kodema-desktop_${version}_linux_${a}.AppImage`,
          ),
        },
        {
          canonical: `kodema-desktop_${version}_linux_${arch}.deb`,
          candidates: debArchAliases.map(
            (a) => `kodema-desktop_${version}_linux_${a}.deb`,
          ),
        },
      );
    } else if (platform === "win32") {
      specs.push({
        canonical: `kodema-desktop_${version}_windows_${arch}.exe`,
        candidates: [`kodema-desktop_${version}_windows_${arch}.exe`],
      });
    }
  }
  return specs;
}

function stageArtifacts(releaseDir, outputDir, platform, arches, version) {
  fs.mkdirSync(outputDir, { recursive: true });
  const specs = expectedArtifactsFor(platform, arches, version);
  const staged = [];

  for (const spec of specs) {
    let foundPath = "";
    for (const candidate of spec.candidates) {
      const p = path.join(releaseDir, candidate);
      if (fs.existsSync(p)) {
        foundPath = p;
        break;
      }
    }
    if (!foundPath) {
      const available = fs.readdirSync(releaseDir).sort().join(", ");
      die(
        `expected artifact '${spec.canonical}' not found (looked for ${spec.candidates.join(" or ")}; available: ${available})`,
      );
    }
    const stat = fs.statSync(foundPath);
    if (!stat.isFile() || stat.size === 0) {
      die(`artifact '${foundPath}' is empty or not a regular file`);
    }
    const dest = path.join(outputDir, spec.canonical);
    if (path.resolve(foundPath) !== path.resolve(dest)) {
      fs.copyFileSync(foundPath, dest);
      fs.chmodSync(dest, stat.mode);
    }
    staged.push({ name: spec.canonical, size: stat.size });
  }

  return staged;
}

function hasMacNotarizeCredentials(env) {
  const appleIdConfigured = Boolean(
    env.APPLE_ID?.trim() &&
      env.APPLE_APP_SPECIFIC_PASSWORD?.trim() &&
      env.APPLE_TEAM_ID?.trim(),
  );
  const appStoreConnectConfigured = Boolean(
    env.APPLE_API_KEY?.trim() &&
      env.APPLE_API_KEY_ID?.trim() &&
      env.APPLE_API_ISSUER?.trim(),
  );
  const keychainProfileConfigured = Boolean(
    env.APPLE_KEYCHAIN?.trim() && env.APPLE_KEYCHAIN_PROFILE?.trim(),
  );
  return appleIdConfigured || appStoreConnectConfigured || keychainProfileConfigured;
}

async function main() {
  const opts = parseArgs(process.argv.slice(2));
  const releaseDir = path.join(appDir, "release");

  if (!opts.skipBuild) {
    const npmCmd = process.platform === "win32" ? "npm.cmd" : "npm";
    await runCommand(npmCmd, ["run", "build"], {
      cwd: appDir,
      shell: process.platform === "win32",
    });
  }

  fs.rmSync(releaseDir, { recursive: true, force: true });

  const builderCli = path.join(appDir, "node_modules", "electron-builder", "cli.js");
  if (!fs.existsSync(builderCli)) {
    die(`electron-builder CLI not found at ${builderCli}; run 'npm ci' in app/ first`);
  }

  const builderArgs = [builderCli, "--config", "electron-builder.yml", "--publish", "never"];

  if (opts.platform === "darwin") {
    builderArgs.push("--mac");
    if (!opts.dirOnly) {
      builderArgs.push("dmg", "zip");
    }
  } else if (opts.platform === "linux") {
    builderArgs.push("--linux");
    if (!opts.dirOnly) {
      builderArgs.push("AppImage", "deb");
    }
  } else {
    builderArgs.push("--win");
    if (!opts.dirOnly) {
      builderArgs.push("nsis");
    }
  }

  for (const arch of opts.arches) {
    builderArgs.push(`--${arch}`);
  }
  if (opts.dirOnly) {
    builderArgs.push("--dir");
  }

  // Stamp resolved release version into packaged metadata without dirtying git.
  builderArgs.push(`-c.extraMetadata.version=${opts.version}`);

  const builderEnv = { ...process.env };
  // GitHub Actions passes unset secrets as empty strings; strip empty values so
  // electron-builder never interprets "" as a certificate path (e.g. path.resolve("")).
  for (const key of [
    "CSC_LINK",
    "CSC_KEY_PASSWORD",
    "WIN_CSC_LINK",
    "WIN_CSC_KEY_PASSWORD",
    "APPLE_ID",
    "APPLE_APP_SPECIFIC_PASSWORD",
    "APPLE_TEAM_ID",
    "APPLE_API_KEY",
    "APPLE_API_KEY_ID",
    "APPLE_API_ISSUER",
    "APPLE_KEYCHAIN",
    "APPLE_KEYCHAIN_PROFILE",
  ]) {
    if (builderEnv[key] !== undefined && builderEnv[key].trim().length === 0) {
      delete builderEnv[key];
    }
  }
  const hasSigningCert =
    opts.platform === "win32"
      ? Boolean(builderEnv.WIN_CSC_LINK || builderEnv.CSC_LINK)
      : opts.platform === "darwin"
        ? Boolean(builderEnv.CSC_LINK)
        : false;
  if (!hasSigningCert) {
    // Graceful unsigned-by-default build when code-signing secrets are unset.
    builderEnv.CSC_IDENTITY_AUTO_DISCOVERY = "false";
    builderArgs.push("-c.mac.notarize=false");
    console.log(
      `package.mjs: signing cert unset — building unsigned desktop artifacts (platform=${opts.platform}, arches=${opts.arches.join(",")}, version=${opts.version})`,
    );
  } else if (opts.platform === "darwin") {
    const enableNotarize = !opts.dirOnly && hasMacNotarizeCredentials(builderEnv);
    builderArgs.push(enableNotarize ? "-c.mac.notarize=true" : "-c.mac.notarize=false");
    const mode = enableNotarize ? "signed and notarized" : "signed";
    console.log(
      `package.mjs: building ${mode} macOS desktop artifacts (arches=${opts.arches.join(",")}, version=${opts.version})`,
    );
  } else {
    console.log(
      `package.mjs: signing cert set — building signed desktop artifacts (platform=${opts.platform}, arches=${opts.arches.join(",")}, version=${opts.version})`,
    );
  }

  await runCommand(process.execPath, builderArgs, {
    cwd: appDir,
    env: builderEnv,
  });

  if (opts.verify) {
    for (const { dir } of findUnpackedAppDirs(releaseDir, opts.platform, opts.arches)) {
      verifyPackagedApp(dir, opts.platform, opts.version);
    }
  }

  if (!opts.dirOnly) {
    const staged = stageArtifacts(
      releaseDir,
      opts.outputDir,
      opts.platform,
      opts.arches,
      opts.version,
    );
    console.log(`package.mjs: staged ${staged.length} desktop artifact(s) into ${opts.outputDir}:`);
    for (const item of staged) {
      console.log(`  - ${item.name} (${(item.size / (1024 * 1024)).toFixed(1)} MiB)`);
    }
  }
}

await main();
