import { createHash } from "node:crypto";
import { spawnSync } from "node:child_process";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";

const root = path.dirname(fileURLToPath(import.meta.url));
const outDir = path.resolve(root, "dist");
const bin = path.join(root, "node_modules/esbuild-wasm/bin/esbuild");

await mkdir(outDir, { recursive: true });

const result = spawnSync(
  process.execPath,
  [
    bin,
    "src/main.jsx",
    "--bundle",
    `--outfile=${path.join(outDir, "app.js")}`,
    "--format=iife",
    "--jsx=automatic",
    "--loader:.jsx=jsx",
    "--minify",
    "--log-level=info",
  ],
  { cwd: root, stdio: "inherit" }
);

if (result.status !== 0) process.exit(result.status || 1);

const css = await readFile(path.join(root, "src/styles.css"));
await writeFile(path.join(outDir, "app.css"), css);
const js = await readFile(path.join(outDir, "app.js"));
const cssHash = createHash("sha1").update(css).digest("hex").slice(0, 10);
const jsHash = createHash("sha1").update(js).digest("hex").slice(0, 10);

const html = `<!DOCTYPE html>
<html lang="en">
  <head>
    <meta charset="UTF-8" />
    <meta http-equiv="Cache-Control" content="no-store" />
    <meta name="viewport" content="width=device-width, initial-scale=1.0, maximum-scale=1.0" />
    <title>TG Gateway — Multi-account Control Center</title>
    <link rel="preconnect" href="https://fonts.googleapis.com" />
    <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin />
    <link href="https://fonts.googleapis.com/css2?family=Plus+Jakarta+Sans:wght@400;500;600;700&display=swap" rel="stylesheet" />
    <link rel="stylesheet" href="/dashboard/app.css?v=${cssHash}" />
    <script src="/web-config.js"></script>
  </head>
  <body>
    <div id="root"></div>
    <script src="/dashboard/app.js?v=${jsHash}"></script>
  </body>
</html>
`;
await writeFile(path.join(outDir, "index.html"), html);
console.log("dashboard built to frontend/dist/");
