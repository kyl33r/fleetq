#!/usr/bin/env node
// Launcher: fetch the fleetq release binary for this platform (verified against the
// release's SHA256SUMS), cache it, and run it with the given arguments.
"use strict";
const fs = require("fs");
const os = require("os");
const path = require("path");
const https = require("https");
const crypto = require("crypto");
const { spawnSync } = require("child_process");

const version = require("../package.json").version;
const targets = {
  "darwin-arm64": "aarch64-apple-darwin",
  "darwin-x64": "x86_64-apple-darwin",
  "linux-x64": "x86_64-unknown-linux-gnu",
  "linux-arm64": "aarch64-unknown-linux-gnu",
};
const target = targets[`${process.platform}-${process.arch}`];
if (!target) {
  console.error(`fleetq: no release binary for ${process.platform}-${process.arch}; build from source: https://github.com/kyl33r/fleetq`);
  process.exit(2);
}
const base = `https://github.com/kyl33r/fleetq/releases/download/v${version}`;
const name = `fleetq-v${version}-${target}`;
const cacheDir = path.join(process.env.XDG_CACHE_HOME || path.join(os.homedir(), ".cache"), "fleetq", `v${version}`);
const binary = path.join(cacheDir, name, "fleetq");

function get(url, redirects = 5) {
  return new Promise((resolve, reject) => {
    https.get(url, { headers: { "User-Agent": "fleetq-npm" } }, (res) => {
      if (res.statusCode >= 300 && res.statusCode < 400 && res.headers.location && redirects > 0) {
        res.resume();
        return resolve(get(res.headers.location, redirects - 1));
      }
      if (res.statusCode !== 200) {
        res.resume();
        return reject(new Error(`GET ${url}: HTTP ${res.statusCode}`));
      }
      const chunks = [];
      res.on("data", (c) => chunks.push(c));
      res.on("end", () => resolve(Buffer.concat(chunks)));
    }).on("error", reject);
  });
}

async function install() {
  const [archive, sums] = await Promise.all([get(`${base}/${name}.tar.gz`), get(`${base}/SHA256SUMS`)]);
  const want = sums.toString().split("\n").map((l) => l.trim().split(/\s+/)).find((p) => p[1] === `${name}.tar.gz`);
  const got = crypto.createHash("sha256").update(archive).digest("hex");
  if (!want || want[0] !== got) throw new Error(`checksum mismatch for ${name}.tar.gz`);
  fs.mkdirSync(cacheDir, { recursive: true });
  const tarball = path.join(cacheDir, `${name}.tar.gz`);
  fs.writeFileSync(tarball, archive);
  const r = spawnSync("tar", ["xzf", tarball, "-C", cacheDir], { stdio: "inherit" });
  fs.rmSync(tarball, { force: true });
  if (r.status !== 0) throw new Error("could not extract the release archive");
}

(async () => {
  if (!fs.existsSync(binary)) {
    try {
      await install();
    } catch (e) {
      console.error(`fleetq: ${e.message}`);
      process.exit(2);
    }
  }
  const r = spawnSync(binary, process.argv.slice(2), { stdio: "inherit" });
  process.exit(r.status === null ? 1 : r.status);
})();
