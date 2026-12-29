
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
    logo: "Storage/Modules.PNG"
  };
}

function sections(cfg, catalog, R) {
  const n = (catalog || []).length;
  return [
    { type: "badges", items: [
      { alt: "Telegram", label: "Telegram", msg: "@I_execute", color: "545a92", labelColor: "3c4279", logo: "telegram", href: "https://t.me/I_execute" },
      { alt: "Python", label: "Python", msg: "3.10+", color: "5862c4", labelColor: "3c4279", logo: "python" },
      { alt: "Telethon", label: "Powered by", msg: "Telethon", color: "545a92", labelColor: "3c4279" },
      { alt: "Modules", label: "Modules", msg: String(n), color: "5862c4", labelColor: "3c4279" }
    ]},
    { type: "image", key: "logo", width: 96, center: true, alt: "Modules logo" },
    { type: "image", key: "hero", width: 840, center: true, alt: "Execute Forge modules for Feroku" },
    { type: "block", key: "intro", body: [
      { type: "p", text: "A collection of tools for [Feroku](https://github.com/i-execute/Feroku), a Telegram userbot built on Telethon. Browse the cards below for media tools, chat management, system monitoring and more." }
    ]},
    { type: "block", key: "features", title: "Using the gallery", body: [
      { type: "ul", items: [
        "Select a module name to read its Python source.",
        "Open a card to view the full banner. The Original link opens earlier artwork where available.",
        "Each module folder in Storage includes separate images for loading and reloading."
      ]}
    ]},
    { type: "block", key: "install", title: "Installation", body: [
      { type: "p", text: "Use the first command to install directly, or add this repository to Installer and use the module name." }
    ]},
    { type: "code", lang: "bash", text:
      ".dlm https://raw.githubusercontent.com/i-execute/Modules/main/Note.py\n" +
      ".cfg Installer MODULE_REPOSITORIES https://raw.githubusercontent.com/i-execute/Modules/main\n" +
      ".dlm Note" },
    { type: "block", key: "shots", title: "Modules", body: [
      { type: "p", text: "Execute Forge collection · " + n + " modules" }
    ]},
    { type: "gallery", key: "gallery", items: (catalog || []).filter((m) => m.banner).map((m) => ({
      name: m.name,
      version: m.version,
      file: m.file,
      src: m.banner,
      original: m.original,
      summary: m.summary || ""
    })) },
    { type: "block", key: "more", title: "Other interesting modules", body: [
      { type: "ul", items: [
        "**Chunker** — Minecraft Bedrock ←→ Java world conversion via a Chunker CLI instance on your VPS",
        "**InlineDL** — inline downloader for Instagram, TikTok, Pinterest and more",
        "**ShorBot** — demonstration of Shor's quantum factorization via Telegram Bot API rich messages",
        "**NFTChecker** — check Telegram NFT gifts on the blockchain"
      ]}
    ]},
    { type: "catalog", key: "catalog", title: "All modules", items: catalog || [] },
    { type: "block", key: "contrib", title: "Contributing", body: [
      { type: "p", text: "Pull requests are welcome. For major changes, open an issue first or contact me in Telegram via comments in [@Execute_forge](https://t.me/Execute_forge). You can suggest a module idea — star the repository first." }
    ]},
    { type: "image", key: "wave", width: 840, center: true, alt: "" },
    { type: "raw", text: '<p align="center"><a href="https://github.com/i-execute/Modules">github.com/i-execute/Modules</a></p>' },
    { type: "raw", text: '<p align="center"><strong>CopyLeft 2026</strong></p>' }
  ];
}

module.exports = { scan, project, sections, parsePy, findBanner, withBanners };
