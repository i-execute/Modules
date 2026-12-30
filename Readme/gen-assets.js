#!/usr/bin/env node

const fs = require("fs");
const path = require("path");
const { execSync } = require("child_process");

const ROOT = path.resolve(__dirname, "..");
const GEN_DIR = __dirname;
const IN_REPO = fs.existsSync(path.join(ROOT, ".git"));
const OUT_DIR = IN_REPO ? ROOT : path.join(ROOT, "modules-readme");
const HTML_DIR = process.env.README_HTML_DIR || "";
const Forge = require("./forge.js");

globalThis.__TODO_ASSETS__ = JSON.parse(
  fs.readFileSync(path.join(GEN_DIR, "build-assets.json"), "utf8")
);
const T = require(path.join(GEN_DIR, "todo-svg.js"));
const Readme = require(path.join(GEN_DIR, "readme.js"));
const P = require(path.join(GEN_DIR, "project.js"));

const catalog = P.withBanners(ROOT, P.scan(ROOT));
const project = P.project(catalog);
const R = Readme.create(project);

const todoPath = path.join(GEN_DIR, "todo.json");
const cfg = fs.existsSync(todoPath)
  ? JSON.parse(fs.readFileSync(todoPath, "utf8"))
  : T.defaultConfig();

const out = path.join(OUT_DIR, "Storage");
fs.mkdirSync(out, { recursive: true });

const written = [];
function writeSvg(name, svg) {
  fs.writeFileSync(path.join(out, name), svg);
  written.push("Storage/" + name + " (" + svg.length + " b)");
}

for (const th of ["light", "dark"]) {
  writeSvg("hero-" + th + ".svg", R.heroSvg(th, { uid: "rh-" + th }));
  writeSvg("wave-" + th + ".svg", R.waveSvg(th, { uid: "rw-" + th }));
}

const secs = P.sections(cfg, catalog, R);
const imgs = {
  hero: ["Storage/hero-light.svg", "Storage/hero-dark.svg"],
  wave: ["Storage/wave-light.svg", "Storage/wave-dark.svg"]
};

for (const s of secs) {
  if (s.type === "navigation") {
    for (const item of s.items) {
      for (const th of ["light", "dark"]) {
        writeSvg(`link-${item.key}-${th}.svg`, Forge.link(th, item.key, item.title));
      }
    }
  }
  if (s.type !== "block" && s.type !== "catalog") continue;
  for (const th of ["light", "dark"]) {
    const svg = s.type === "catalog"
      ? R.catalogSvg(s.items, th, { uid: "rc-" + s.key + "-" + th, title: s.title })
      : R.blockSvg(s, th, { uid: "rb-" + s.key + "-" + th });
    const name = (s.type === "catalog" ? "catalog" : "block-" + s.key) + "-" + th + ".svg";
    writeSvg(name, svg);
  }
  imgs[s.key] = s.type === "catalog"
    ? ["Storage/catalog-light.svg", "Storage/catalog-dark.svg"]
    : ["Storage/block-" + s.key + "-light.svg", "Storage/block-" + s.key + "-dark.svg"];
}

writeSvg("execute-forge.svg", Forge.logo());

const cards = path.join(out, "Cards");
fs.mkdirSync(cards, {recursive: true});
function button(key, label, width = 196, soft = false) {
  const bg = soft ? "#d6dcfa" : "#232c58";
  const fg = soft ? "#192044" : "#f1f3ff";
  writeSvg("Cards/" + key + ".svg", `<svg xmlns="http://www.w3.org/2000/svg" width="${width}" height="54" viewBox="0 0 ${width} 54"><rect x="1" y="1" width="${width-2}" height="52" rx="16" fill="${bg}" stroke="#858fc7"/><text x="50%" y="34" text-anchor="middle" fill="${fg}" font-family="Arial,sans-serif" font-size="20" font-weight="bold">${label}</text></svg>`);
}
for (const m of catalog) {
  const version = m.version ? "v" + m.version : "";
  writeSvg("Cards/" + m.file.slice(0,-3) + ".svg", `<svg xmlns="http://www.w3.org/2000/svg" width="216" height="70" viewBox="0 0 216 70"><rect x="2" y="10" width="212" height="52" rx="26" fill="#303963"/><g text-anchor="middle" font-family="Arial,sans-serif" font-size="22"><text x="58" y="44" font-weight="bold" fill="#eef1ff">Source</text><text x="159" y="44" fill="#c9d5f5">${version}</text></g></svg>`);
}

button("back", "Gallery");
button("issues", "Report an issue");
button("contact", "Contact");
button("forge", "CopyLeft 2026 · EF", 230, true);
button("license", "Lucide icons", 230, true);
if (/^\d+$/.test(process.env.REPO_STARS || "")) {
  button("stars", "GitHub stars · " + process.env.REPO_STARS, 230, true);
}

const md = R.toMd(secs, imgs);
fs.writeFileSync(path.join(OUT_DIR, "README.md"), md);

function loadBannerUris() {
  const items = [];
  for (const s of secs) {
    if (s.type !== "gallery") continue;
    for (const it of s.items || []) {
      if (it.src) items.push({ name: it.name, file: it.file, src: path.join(ROOT, it.src) });
    }
  }
  if (!items.length) return {};
  const pyPath = path.join(GEN_DIR, ".banner-uris.py");
  fs.writeFileSync(pyPath, [
    "import json, io, sys, base64",
    "from PIL import Image",
    "items = json.loads(sys.stdin.read())",
    "out = {}",
    "for it in items:",
    "    p = it['src']",
    "    try:",
    "        im = Image.open(p).convert('RGB')",
    "    except Exception:",
    "        continue",
    "    im.thumbnail((820, 520))",
    "    buf = io.BytesIO()",
    "    im.save(buf, 'JPEG', quality=70, optimize=True)",
    "    uri = 'data:image/jpeg;base64,' + base64.b64encode(buf.getvalue()).decode('ascii')",
    "    out[it['name']] = uri",
    "    if it.get('file'):",
    "        out[it['file']] = uri",
    "sys.stdout.write(json.dumps(out))",
    ""
  ].join("\n"));
  const raw = execSync("python3 " + JSON.stringify(pyPath), {
    input: JSON.stringify(items),
    maxBuffer: 30 * 1024 * 1024
  });
  try { fs.unlinkSync(pyPath); } catch (e) {}
  return JSON.parse(raw.toString("utf8"));
}

function buildPages() {
  const bannerUris = loadBannerUris();
  const inline = {
    heroLight: R.heroSvg("light", { uid: "phl" }),
    heroDark: R.heroSvg("dark", { uid: "phd" }),
    todoLight: T.render(cfg, { theme: "light", variant: "pro", uid: "ptl" }),
    todoDark: T.render(cfg, { theme: "dark", variant: "pro", uid: "ptd" }),
    waveLight: R.waveSvg("light", { uid: "pwl" }),
    waveDark: R.waveSvg("dark", { uid: "pwd" })
  };
  Object.keys(bannerUris).forEach(function (k) {
    inline["banner-" + k] = bannerUris[k];
  });
  secs.forEach(function (s) {
    if (s.type === "block") {
      inline["block-" + s.key + "Light"] = R.blockSvg(s, "light", { uid: "pbl-" + s.key });
      inline["block-" + s.key + "Dark"] = R.blockSvg(s, "dark", { uid: "pbd-" + s.key });
    } else if (s.type === "catalog") {
      inline["block-" + s.key + "Light"] = R.catalogSvg(s.items, "light", { uid: "pcl", title: s.title });
      inline["block-" + s.key + "Dark"] = R.catalogSvg(s.items, "dark", { uid: "pcd", title: s.title });
    }
  });
  const font = globalThis.__TODO_ASSETS__.font || "";
  const bodyHtml = R.toHtml(secs, inline);
  const page = `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Modules · README preview</title>
<style>
@font-face{font-family:G;src:url(data:font/woff2;base64,${font}) format('woff2');font-weight:400 800}
:root{--bg:#e4e1e9;--panel:#f5f2fa;--line:#e4e1e9;--ink:#1b1b21;--muted:#46464f;--accent:#545a92;--bg2:#f0eef6}
@media (prefers-color-scheme:dark){:root{--bg:#131316;--panel:#1b1b21;--line:#29292f;--ink:#e4e1e9;--muted:#c7c5d0;--accent:#bdc2ff;--bg2:#1f1f25}}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--ink);
  font-family:G,'Google Sans','Segoe UI',Roboto,sans-serif;font-variation-settings:'ROND' 100;
  -webkit-font-smoothing:antialiased;padding:36px 16px 64px}
.rmd{max-width:880px;margin:0 auto;background:var(--panel);border:1px solid var(--line);
  border-radius:18px;padding:40px 44px;font-size:15.5px;line-height:1.7}
.rmd h2{font-size:22px;margin:30px 0 12px;padding-bottom:7px;border-bottom:1px solid var(--line);letter-spacing:-.2px}
.rmd h2:first-child{margin-top:0}
.rmd p{margin:11px 0}
.rmd ul,.rmd ol{margin:9px 0;padding-left:22px}
.rmd li{margin:5px 0}
.rmd code{background:var(--bg2);border:1px solid var(--line);padding:1px 6px;border-radius:7px;font-size:13.5px}
.rmd pre.rmd-code{background:var(--bg2);border:1px solid var(--line);border-radius:12px;
  padding:16px;overflow:auto;font-size:13.5px;line-height:1.55;margin:12px 0}
.rmd pre.rmd-code code{background:none;border:none;padding:0}
.rmd table{border-collapse:collapse;width:100%;font-size:14px;margin:12px 0}
.rmd th,.rmd td{border:1px solid var(--line);padding:8px 11px;text-align:left;vertical-align:top}
.rmd th{background:var(--bg2);font-size:12px;text-transform:uppercase;letter-spacing:.8px;color:var(--muted)}
.rmd a{color:var(--accent);text-decoration:none}
.rmd a.bdg{color:#fff}
.rmd a:hover{text-decoration:underline}
.rmd-center{text-align:center}
.rmd-badges{display:flex;flex-wrap:wrap;gap:6px;justify-content:center;margin:4px 0 16px}
.bdg{display:inline-flex;font-size:12px;font-weight:600;border-radius:6px;overflow:hidden;
  line-height:1;text-decoration:none;color:#fff;letter-spacing:.2px}
.bdg-l{background:#555;padding:6px 8px}
.bdg-r{padding:6px 8px}
.rmd-img{margin:16px auto;display:block}
.rmd-img svg{width:100%;height:auto;display:block}
.rmd-logo{margin:8px auto 12px;text-align:center}
.rmd-logo img{width:96px;border-radius:22px;display:block;margin:0 auto}
.rmd table.mod-grid{border-collapse:separate;border-spacing:12px 16px;width:100%;max-width:840px;margin:8px auto 20px;border:0}
.rmd table.mod-grid td{border:0;padding:0;width:50%;vertical-align:top;text-align:center}
.mod-grid img{width:100%;height:auto;border-radius:14px;display:block}
.mod-name{font-weight:700;margin:0 0 8px;font-size:14px}
.mod-name span{font-weight:500;color:var(--muted)}
.rd-pair .rd-dark{display:none}
@media (prefers-color-scheme:dark){
  .rd-pair .rd-light{display:none}
  .rd-pair .rd-dark{display:block}
}
.foot{max-width:880px;margin:18px auto 0;text-align:center;color:var(--muted);font-size:12.5px;font-weight:600}
</style>
</head>
<body>
<article class="rmd">
${bodyHtml}
</article>
<p class="foot">Standalone preview · both themes follow prefers-color-scheme · cards variant «pro»</p>
</body>
</html>
`;
  const render = `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>i-execute/Modules · README</title>
<style>
:root{--canvas:#ffffff;--ink:#1f2328;--muted:#59636e;--link:#0969da;--border:#d1d9e0;--header:#f6f8fa;--tab:#ffffff;--code:#f6f8fa}
@media (prefers-color-scheme:dark){:root{--canvas:#0d1117;--ink:#e6edf3;--muted:#8b949e;--link:#4493f8;--border:#3d444d;--header:#010409;--tab:#0d1117;--code:#161b22}}
*{box-sizing:border-box}
html,body{margin:0;padding:0}
body{background:var(--canvas);color:var(--ink);font-family:-apple-system,BlinkMacSystemFont,"Segoe UI","Noto Sans",Helvetica,Arial,sans-serif;-webkit-font-smoothing:antialiased}
.gh-top{height:56px;border-bottom:1px solid var(--border);background:var(--header);display:flex;align-items:center;padding:0 28px;gap:10px;font-size:14px;font-weight:600}
.gh-top svg{flex:none}
.gh-top a{color:var(--link);text-decoration:none}
.gh-top span{color:var(--muted);font-weight:400}
.gh-wrap{max-width:1012px;margin:24px auto 72px;padding:0 16px}
.gh-box{border:1px solid var(--border);border-radius:6px;overflow:hidden;background:var(--canvas)}
.gh-tabs{display:flex;align-items:center;gap:0;border-bottom:1px solid var(--border);background:var(--header);padding:0 16px}
.gh-tab{padding:12px 16px;font-size:14px;font-weight:600;border-bottom:2px solid var(--link);color:var(--ink)}
.gh-md{padding:40px 40px 32px}
.gh-md .rmd-badges{display:flex;flex-wrap:wrap;gap:6px;justify-content:center;margin:0 0 16px}
.bdg{display:inline-flex;font-size:12px;font-weight:600;border-radius:6px;overflow:hidden;line-height:1;text-decoration:none;color:#fff;letter-spacing:.2px}
.bdg-l{background:#555;padding:6px 8px}
.bdg-r{padding:6px 8px}
.gh-md a.bdg{color:#fff}
.gh-md .rmd-logo{margin:8px auto 16px;text-align:center}
.gh-md .rmd-logo img{width:96px;display:block;margin:0 auto}
.gh-md .rmd-img{margin:16px auto;display:block;max-width:840px}
.gh-md .rmd-img svg{width:100%;height:auto;display:block}
.gh-md .rmd-center{text-align:center;margin:12px 0;font-size:16px}
.gh-md .rmd-center a{color:var(--link);text-decoration:none}
.gh-md .rmd-center a:hover{text-decoration:underline}
.gh-md pre.rmd-code{background:var(--code);border:1px solid var(--border);border-radius:6px;padding:16px;overflow:auto;font-size:13.6px;line-height:1.45;margin:8px auto 16px;max-width:840px}
.gh-md pre.rmd-code code{font-family:ui-monospace,SFMono-Regular,"SF Mono",Menlo,Consolas,"Liberation Mono",monospace;background:none;padding:0;font-size:13.6px;color:var(--ink)}
.gh-md table.mod-grid{border-collapse:separate;border-spacing:12px 16px;width:100%;max-width:840px;margin:8px auto 20px;border:0}
.gh-md table.mod-grid td{border:0;padding:0;width:50%;vertical-align:top;text-align:center}
.gh-md .mod-grid img{width:100%;height:auto;border-radius:14px;display:block}
.gh-md .mod-name{font-weight:700;margin:0 0 8px;font-size:14px;color:var(--ink)}
.gh-md .mod-name span{font-weight:500;color:var(--muted)}
.rd-pair .rd-dark{display:none}
@media (prefers-color-scheme:dark){
  .rd-pair .rd-light{display:none}
  .rd-pair .rd-dark{display:block}
}
.gh-note{max-width:1012px;margin:0 auto 24px;padding:0 16px;color:var(--muted);font-size:12px;text-align:center}
</style>
</head>
<body>
<header class="gh-top">
<svg width="24" height="24" viewBox="0 0 16 16" fill="currentColor" aria-hidden="true"><path d="M8 0C3.58 0 0 3.58 0 8c0 3.54 2.29 6.53 5.47 7.59.4.07.55-.17.55-.38 0-.19-.01-.82-.01-1.49-2.01.37-2.53-.49-2.69-.94-.09-.23-.48-.94-.82-1.13-.28-.15-.68-.52-.01-.53.63-.01 1.08.58 1.23.82.72 1.21 1.87.87 2.33.66.07-.52.28-.87.51-1.07-1.78-.2-3.64-.89-3.64-3.95 0-.87.31-1.59.82-2.15-.08-.2-.36-1.02.08-2.12 0 0 .67-.21 2.2.82.64-.18 1.32-.27 2-.27.68 0 1.36.09 2 .27 1.53-1.04 2.2-.82 2.2-.82.44 1.1.16 1.92.08 2.12.51.56.82 1.27.82 2.15 0 3.07-1.87 3.75-3.65 3.95.29.25.54.73.54 1.48 0 1.07-.01 1.93-.01 2.2 0 .21.15.46.55.38A8.013 8.013 0 0016 8c0-4.42-3.58-8-8-8z"/></svg>
<a href="https://github.com/i-execute">i-execute</a>
<span>/</span>
<a href="https://github.com/i-execute/Modules">Modules</a>
<span>README.md</span>
</header>
<div class="gh-wrap">
<div class="gh-box">
<div class="gh-tabs"><div class="gh-tab">README</div></div>
<article class="gh-md">
${bodyHtml}
</article>
</div>
</div>
<p class="gh-note">GitHub canvas · page bg is GitHub's (#ffffff / #0d1117) · cards carry the palette · prefers-color-scheme</p>
</body>
</html>
`;
  return { page, render };
}

if (!IN_REPO || HTML_DIR) {
  const pages = buildPages();
  if (pages) {
    const dest = HTML_DIR || OUT_DIR;
    fs.mkdirSync(dest, { recursive: true });
    if (!IN_REPO) {
      fs.writeFileSync(path.join(OUT_DIR, "preview.html"), pages.page);
      fs.writeFileSync(path.join(OUT_DIR, "render.html"), pages.render);
    }
    if (HTML_DIR) {
      fs.writeFileSync(path.join(HTML_DIR, "preview.html"), pages.page);
      fs.writeFileSync(path.join(HTML_DIR, "render.html"), pages.render);
    }
  }
}

const c = T.counts(cfg.tasks);
console.log("OK " + path.relative(ROOT, path.join(OUT_DIR, "README.md")));
console.log("  modules: " + catalog.length);
console.log("  progress: " + c.done + "/" + c.total + " done, " + c.doing + " doing, " + c.todo + " todo");
written.forEach((w) => console.log("  +", w));
if (HTML_DIR) console.log("  + HTML_DIR " + HTML_DIR);
