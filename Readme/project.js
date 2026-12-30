
const fs = require("fs");
const path = require("path");

function parsePy(file, text) {
  let version = "";
  const vm = text.match(/__version__\s*=\s*\(([^)]*)\)/);
  if (vm) {
    version = vm[1].split(",").map((s) => s.trim()).filter((s) => /^\d+$/.test(s)).join(".");
  }
  let name = path.basename(file, ".py");
  const nm = text.match(/["']name["']\s*:\s*["']([^"']+)["']/);
  if (nm) name = nm[1];
  let summary = "";
  const clsDoc = text.match(/["_']_cls_doc["']\s*:\s*["']([^"']+)["']/);
  if (clsDoc) summary = clsDoc[1].trim();
  if (!summary) {
    const d = text.match(/class\s+\w+\([^)]*\)\s*:\s*\n\s*"""([\s\S]*?)"""/);
    if (d) summary = d[1].trim().replace(/\s+/g, " ");
  }
  if (!summary) {
    const d2 = text.match(/class\s+\w+\([^)]*\)\s*:\s*\n\s*'''([\s\S]*?)'''/);
    if (d2) summary = d2[1].trim().replace(/\s+/g, " ");
  }
  return { file: path.basename(file), name, version, summary };
}

function scan(root) {
  return fs.readdirSync(root)
    .filter((f) => f.endsWith(".py"))
    .sort((a, b) => a.localeCompare(b))
    .map((f) => parsePy(f, fs.readFileSync(path.join(root, f), "utf8")));
}

function findBanner(root, mod) {
  const stem = path.basename(mod.file, ".py");
  const aliases = {
    DepInvoice: "DepInvoice"
  };
  const names = [mod.name, stem, aliases[mod.name], aliases[stem]].filter(Boolean);
  const seen = new Set();
  for (const n of names) {
    if (seen.has(n)) continue;
    seen.add(n);
    const dir = path.join(root, "Storage", n);
    if (!fs.existsSync(dir)) continue;
    for (const file of fs.readdirSync(dir)) {
      if (/^metabanner\.(jpe?g|png|webp)$/i.test(file)) {
        return path.join("Storage", n, file).replace(/\\/g, "/");
      }
    }
  }
  return null;
}

function withBanners(root, catalog) {
  return (catalog || []).map((m) => {
    const banner = findBanner(root, m);
    const original = banner && path.posix.join(path.posix.dirname(banner), "Origin.jpeg");
    return Object.assign({}, m, {
      banner,
      original: original && fs.existsSync(path.join(root, original)) ? original : null
    });
  });
}

function project(catalog) {
  const n = (catalog || []).length;
  return {
    name: "Modules",
    subtitle: "Execute Forge · Feroku userbot modules",
    version: String(n),
    chips: ["Python 3.10+", "Telethon", "Feroku", n + " modules"],
    icon: "code",
    repo: "https://github.com/i-execute/Modules",
    logo: "Storage/execute-forge.svg"
  };
}

function sections(cfg, catalog, R) {
  const n = (catalog || []).length;
  return [
    { type: "image", key: "hero", width: 840, center: true, alt: "Execute Forge · " + n + " Telegram modules for Feroku" },
    { type: "navigation", items: [
      { key: "feroku", title: "Feroku", href: "https://github.com/i-execute/Feroku/tree/develop" },
      { key: "gallery", title: "Gallery", href: "#gallery" },
      { key: "telegram", title: "Telegram", href: "https://t.me/Execute_forge" }
    ] },
    { type: "raw", text: '<p align="center"><a href="https://github.com/i-execute/Modules/stargazers"><img src="Storage/Cards/stars.svg" alt="GitHub stars" width="145"></a></p>' },
    { type: "block", key: "install", title: "Install by URL", body: [{ type: "p", text: "Review the source before installing. Modules have access to your Telegram account." }] },
    { type: "code", lang: "text", text: ".dlm https://raw.githubusercontent.com/i-execute/Modules/main/Note.py" },
    { type: "block", key: "repository", title: "Install by name", body: [{ type: "p", text: "Register this repository once. If Installer already lists other repositories, append the URL in .cfg to keep them." }] },
    { type: "code", lang: "text", text: ".cfg Installer MODULE_REPOSITORIES https://raw.githubusercontent.com/i-execute/Modules/main\n.dlm Note" },
    { type: "raw", text: '<a name="gallery"></a>' },
    { type: "block", key: "browse", title: "Gallery", body: [{ type: "p", text: "Tap a banner for the full image. Source opens the Python file. Original shows the earlier artwork." }] },
    { type: "gallery", key: "gallery", items: (catalog || []).filter((m) => m.banner).map((m) => ({
      name: m.name,
      version: m.version,
      file: m.file,
      src: m.banner,
      original: m.original,
      summary: m.summary || ""
    })) },
    { type: "block", key: "contribute", title: "Contributing", body: [{ type: "p", text: "Pull requests are welcome. For larger changes, open an issue or discuss your idea on Execute Forge first." }] },
    { type: "raw", text: '<p align="center"><a href="#gallery"><img src="Storage/Cards/back.svg" width="30%" alt="Gallery"></a> <a href="https://github.com/i-execute/Modules/issues"><img src="Storage/Cards/issues.svg" width="30%" alt="Report an issue"></a> <a href="https://t.me/I_execute"><img src="Storage/Cards/contact.svg" width="30%" alt="Contact"></a></p>' },
    { type: "image", key: "wave", width: 840, center: true, alt: "" },
    { type: "raw", text: '<p align="center"><a href="Storage/execute-forge.svg"><img src="Storage/Cards/forge.svg" width="34%" alt="Execute Forge"></a> <a href="Readme/Lucide-LICENSE.txt"><img src="Storage/Cards/license.svg" width="34%" alt="Lucide icons"></a></p>' }
  ];
}

module.exports = { scan, project, sections, parsePy, findBanner, withBanners };
