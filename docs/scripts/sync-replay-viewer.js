import { cpSync, mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { SCARF_PIXELS, buildScarfPixelUrl } from "../.vitepress/theme/scarf.js";

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const docsDir = path.resolve(__dirname, "..");
const repoRoot = path.resolve(docsDir, "..");
const sourceDir = path.join(repoRoot, "tools", "replay-viewer");
const maintainerReadme = path.join(sourceDir, "README.md");
const publicReadme = path.join(sourceDir, "public-README.md");
const legacyTargetDir = path.join(docsDir, "public", "replay-viewer");
const targetDir = path.join(docsDir, "public", "replay-viewer-app");

rmSync(legacyTargetDir, { recursive: true, force: true });
rmSync(targetDir, { recursive: true, force: true });
mkdirSync(path.dirname(targetDir), { recursive: true });
cpSync(sourceDir, targetDir, {
  recursive: true,
  filter: (sourcePath) => sourcePath !== maintainerReadme && sourcePath !== publicReadme
});
cpSync(publicReadme, path.join(targetDir, "README.md"));

const replayIndexPath = path.join(targetDir, "index.html");
const replayHtml = readFileSync(replayIndexPath, "utf8");
const pixelUrl = buildScarfPixelUrl(SCARF_PIXELS.replayViewer);
const pixelTag = `    <img src="${pixelUrl}" referrerpolicy="no-referrer-when-downgrade" alt="" width="1" height="1" decoding="async" aria-hidden="true" style="position:fixed;top:0;left:0;width:1px;height:1px;opacity:0;pointer-events:none" />\n  </body>`;
if (!replayHtml.includes(pixelUrl)) {
  if (!replayHtml.includes("</body>")) {
    throw new Error(`Expected </body> in ${replayIndexPath}`);
  }
  writeFileSync(replayIndexPath, replayHtml.replace("</body>", pixelTag), "utf8");
}
