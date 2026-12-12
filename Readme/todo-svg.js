






(function (root, factory) {
  if (typeof module === "object" && module.exports) module.exports = factory();
  else root.TodoSvg = factory();
})(typeof globalThis !== "undefined" ? globalThis : this, function () {
  "use strict";

  var A = (typeof globalThis !== "undefined" && globalThis.__TODO_ASSETS__) || {};
  var FONT = A.font || "";
  var ICONS = A.icons || {};
  var COOKIE = A.cookie || { d: "", x: 28, y: 26, size: 40 };
  var SHAPES = A.shapes || {};

  var W = 840;
  var PAD = 32;
  var GAP = 18;
  var RX = 32;
  var INNER = W - PAD * 2; 

  
  var PALETTES = {
    light: {
      primary: "#545a92",
      onPrimary: "#ffffff",
      primaryContainer: "#e0e0ff",
      onPrimaryContainer: "#3c4279",
      secondary: "#5c5d72",
      secondaryContainer: "#e1e0f9",
      onSecondaryContainer: "#444559",
      tertiary: "#78536b",
      tertiaryContainer: "#ffd7ef",
      onTertiaryContainer: "#78536b",
      surfaceContainerLowest: "#ffffff",
      surfaceContainerLow: "#eae7ef",
      surfaceContainer: "#efedf4",
      surfaceContainerHigh: "#eae7ef",
      surfaceContainerHighest: "#e4e1e9",
      onSurface: "#1b1b21",
      onSurfaceVariant: "#46464f",
      outline: "#777680",
      outlineVariant: "#c7c5d0"
    },
    dark: {
      primary: "#bdc2ff",
      onPrimary: "#262b61",
      primaryContainer: "#3c4279",
      onPrimaryContainer: "#e0e0ff",
      secondary: "#c4c4dd",
      secondaryContainer: "#444559",
      onSecondaryContainer: "#e1e0f9",
      tertiary: "#8b7284",
      tertiaryContainer: "#5e3c53",
      onTertiaryContainer: "#e7b9d5",
      surfaceContainerLowest: "#141419",
      surfaceContainerLow: "#1b1b21",
      surfaceContainer: "#1f1f25",
      surfaceContainerHigh: "#29292f",
      surfaceContainerHighest: "#34343a",
      onSurface: "#e4e1e9",
      onSurfaceVariant: "#c7c5d0",
      outline: "#787888",
      outlineVariant: "#46464f"
    }
  };

  var STATUS = {
    done: { label: "Done", short: "Done" },
    doing: { label: "In progress", short: "Doing" },
    todo: { label: "To do", short: "To do" }
  };
  var ORDER = ["todo", "doing", "done"];

  
  var VARIANTS = {
    pro: {
      label: "Pro — как в профиле",
      rowH: 96, pitch: 110, size: 32, rowPad: 18,
      rowBg: "surfaceContainerHigh", rowStroke: null,
      cardStroke: false, chip: true, chipH: 48, chipSize: 20
    },
    tonal: {
      label: "Tonal — плотные плитки",
      rowH: 96, pitch: 110, size: 32, rowPad: 18,
      rowBg: "surfaceContainerHighest", rowStroke: null,
      cardStroke: false, chip: true, chipH: 48, chipSize: 20
    },
    outline: {
      label: "Outline — контурный",
      rowH: 96, pitch: 110, size: 32, rowPad: 18,
      rowBg: null, rowStroke: "outlineVariant",
      cardStroke: true, chip: true, chipH: 48, chipSize: 20
    },
    compact: {
      label: "Compact — мелкий шаг",
      rowH: 74, pitch: 86, size: 24, rowPad: 16,
      rowBg: "surfaceContainer", rowStroke: null,
      cardStroke: false, chip: true, chipH: 36, chipSize: 16
    }
  };

  
  function esc(s) {
    return String(s)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }
  function n(v) { return Math.round(v * 100) / 100; }

  
  function est(text, size, weight) {
    var f = weight >= 600 ? 0.70 : 0.68;
    var s = String(text);
    var w = s.length * size * f;
    for (var i = 0; i < s.length; i++) {
      if (s.charCodeAt(i) > 127) w += size * 0.35;
    }
    return w;
  }
  function fit(text, size, weight, maxW) {
    var s = String(text), sz = size;
    while (est(s, sz, weight) > maxW && sz > 18) sz--;
    if (est(s, sz, weight) > maxW) {
      while (s.length > 4 && est(s + "…", sz, weight) > maxW) s = s.slice(0, -1);
      s = s + "…";
    }
    return { text: s, size: sz };
  }
  function lines2(text, size, weight, maxW) {
    var words = String(text).split(/(\s+)/);
    var a = "", rest = "";
    for (var i = 0; i < words.length; i++) {
      var trial = a + words[i];
      if (!a || est(trial, size, weight) <= maxW) a = trial;
      else {
        rest = words.slice(i).join("").replace(/^\s+/, "");
        break;
      }
    }
    a = a.replace(/\s+$/, "");
    if (!rest) return [a];
    return [a, fit(rest, size, weight, maxW).text];
  }

  function text(x, y, str, o) {
    o = o || {};
    var size = o.size || 17;
    var weight = o.weight || 500;
    var attrs =
      ' x="' + n(x) + '" y="' + n(y) +
      '" font-size="' + size +
      '" font-weight="' + weight +
      '" fill="' + o.fill + '"';
    if (o.anchor) attrs += ' text-anchor="' + o.anchor + '"';
    if (o.decoration) attrs += ' text-decoration="' + o.decoration + '"';
    if (o.opacity != null) attrs += ' opacity="' + o.opacity + '"';
    if (o.cls) attrs += ' class="' + o.cls + '"';
    if (o.delay != null) attrs += ' style="animation-delay:' + o.delay + 's"';
    return "<text" + attrs + ">" + esc(str) + "</text>";
  }

  
  function icon(name, x, y, size, fill) {
    var d = ICONS[name];
    if (!d) return "";
    var k = size / 960;
    return (
      '<g transform="translate(' + n(x) + ' ' + n(y) + ') scale(' + k.toFixed(5) + ')">' +
      '<g transform="translate(0 960)"><path d="' + d + '" fill="' + fill + '"/></g></g>'
    );
  }

  
  function blob(x, y, size, fill, iconName, iconFill) {
    if (!COOKIE.d) return "";
    var k = size / COOKIE.size;
    var g =
      '<g transform="translate(' + n(x) + ' ' + n(y) + ') scale(' + k.toFixed(5) +
      ') translate(' + -COOKIE.x + ' ' + -COOKIE.y + ')">' +
      '<path d="' + COOKIE.d + '" fill="' + fill + '"/></g>';
    if (iconName) {
      var isz = Math.round(size * 0.55);
      g += icon(iconName, x + (size - isz) / 2, y + (size - isz) / 2, isz, iconFill);
    }
    return g;
  }

  
  function deco(key, cx, cy, k, fill, cls) {
    var s = SHAPES[key];
    if (!s || !s.d) return "";
    var t =
      "translate(" + n(cx - s.cx * k) + " " + n(cy - s.cy * k) + ") scale(" + k + ")";
    var a = cls ? ' class="' + cls + '"' : "";
    return '<g transform="' + t + '"><path' + a + ' d="' + s.d + '" fill="' + fill + '"/></g>';
  }

  
  function chip(x, y, label, o) {
    o = o || {};
    var h = o.h || 32;
    var size = o.size || 14;
    var weight = o.weight || 600;
    var pad = h >= 30 ? 14 : 11;
    var w = Math.ceil(est(label, size, weight) + pad * 2);
    var fill = o.fill || "none";
    var stroke = o.stroke || null;
    var s =
      '<rect x="' + n(x) + '" y="' + n(y) + '" width="' + w + '" height="' + h +
      '" rx="' + (o.rx || 12) + '" fill="' + fill + '"' +
      (stroke ? ' stroke="' + stroke + '" stroke-width="1.5"' : "") + "/>";
    s += text(x + w / 2, y + h / 2 + size * 0.36, label, {
      size: size, weight: weight, fill: o.textFill, anchor: "middle",
      cls: o.cls || "fade", delay: o.delay
    });
    return { svg: s, w: w };
  }

  
  function checkbox(x, y, size, status, t) {
    var r = Math.max(8, Math.round(size * 0.28));
    if (status === "done") {
      var s =
        '<rect x="' + n(x) + '" y="' + n(y) + '" width="' + size + '" height="' + size +
        '" rx="' + r + '" fill="' + t.primary + '"/>';
      var a = size * 0.31, b = size * 0.53, c = size * 0.72;
      s +=
        '<path d="M' + n(x + a) + ' ' + n(y + b) + ' L' + n(x + b * 0.94) + ' ' + n(y + c * 0.96) +
        ' L' + n(x + c) + ' ' + n(y + a * 0.86) +
        '" fill="none" stroke="' + t.onPrimary + '" stroke-width="' + n(size * 0.1) +
        '" stroke-linecap="round" stroke-linejoin="round"/>';
      return s;
    }
    if (status === "doing") {
      var s2 =
        '<rect x="' + n(x) + '" y="' + n(y) + '" width="' + size + '" height="' + size +
        '" rx="' + r + '" fill="' + t.primaryContainer + '"/>' +
        '<rect x="' + n(x + size * 0.26) + '" y="' + n(y + size * 0.44) +
        '" width="' + n(size * 0.48) + '" height="' + n(size * 0.13) +
        '" rx="' + n(size * 0.07) + '" fill="' + t.onPrimaryContainer + '"/>';
      return s2;
    }
    return (
      '<rect x="' + n(x + 1) + '" y="' + n(y + 1) + '" width="' + (size - 2) +
      '" height="' + (size - 2) + '" rx="' + r +
      '" fill="none" stroke="' + t.outlineVariant + '" stroke-width="2"/>'
    );
  }

  function cardRect(x, y, w, h, fill, stroke) {
    return (
      '<rect x="' + n(x) + '" y="' + n(y) + '" width="' + n(w) + '" height="' + n(h) +
      '" rx="' + RX + '" fill="' + (fill || "none") + '"' +
      (stroke ? ' stroke="' + stroke + '" stroke-width="1.5"' : "") + "/>"
    );
  }

  
  function defaultConfig() {
    return {
      title: "Feroku 3.1.0 — TODO",
      subtitle: "Release checklist · generated from todo.json",
      version: "3.1.0",
      tasks: [
        { text: "Rich logs", status: "done" },
        { text: "TUI command feroku", status: "todo" },
        { text: "Fix: inline input ABXY↑↓←→", status: "done" },
        { text: "Text buttons in Rich Tester and Helper (Help)", status: "todo" },
        { text: "Remove unloaded modules from backup", status: "done" },
        { text: "Open an inline form on module unload and ask whether to clear the database", status: "todo" },
        { text: "Update Feroku.PNG", status: "done" },
        { text: "Remove support command", status: "todo" },
        { text: "Remove ' ' from set value in config", status: "done" },
        { text: "Rich Loader", status: "todo" },
        { text: "Bot API 10.5: auto-enable inline mode", status: "todo" },
        { text: "Developer mention in rich mode via plain text", status: "done" },
        { text: "on_unload: pre-edit with \"Started unloading\"", status: "todo" },
        { text: "Restart without unloaded modules", status: "todo" },
        { text: "Stub for backup command", status: "todo" },
        { text: "Remove reply target from ulm", status: "doing" },
        { text: "Inline targeting only in owner command", status: "doing" },
        { text: "Description in translator", status: "todo" },
        { text: "Rich everywhere via one command (switch rich)", status: "doing" },
        { text: "Reload command that reloads one module", status: "todo" }
      ]
    };
  }

  function cycleStatus(s) {
    if (s === "todo") return "doing";
    if (s === "doing") return "done";
    return "todo";
  }

  function counts(tasks) {
    var c = { done: 0, doing: 0, todo: 0, total: tasks.length };
    tasks.forEach(function (t) {
      if (c[t.status] == null) t.status = "todo";
      c[t.status]++;
    });
    return c;
  }

  
  function toYaml(cfg) {
    var out = [];
    out.push("# TODO конфиг — поменяй status у задачи и SVG перегенерируется");
    out.push("title: " + JSON.stringify(cfg.title));
    out.push("subtitle: " + JSON.stringify(cfg.subtitle));
    out.push("version: " + JSON.stringify(String(cfg.version)));
    out.push("tasks:");
    cfg.tasks.forEach(function (t) {
      out.push("  - text: " + JSON.stringify(t.text));
      out.push("    status: " + t.status); 
    });
    return out.join("\n");
  }

  function fromYaml(src) {
    var cfg = defaultConfig();
    cfg.tasks = [];
    var lines = String(src).split(/\r?\n/);
    var cur = null;
    for (var i = 0; i < lines.length; i++) {
      var line = lines[i];
      var trimmed = line.trim();
      if (!trimmed || trimmed.charAt(0) === "#") continue;
      var m;
      if ((m = line.match(/^\s*tasks:\s*$/))) continue;
      if ((m = line.match(/^\s*-\s+text:\s*(.*)$/))) {
        cur = { text: unq(m[1]), status: "todo" };
        cfg.tasks.push(cur);
        continue;
      }
      if (cur && (m = line.match(/^\s+status:\s*(\w+)/))) {
        var s = m[1];
        if (s === "in_progress" || s === "in-progress") s = "doing";
        cur.status = s === "done" || s === "doing" || s === "todo" ? s : "todo";
        continue;
      }
      if ((m = line.match(/^title:\s*(.*)$/))) { cfg.title = unq(m[1]); continue; }
      if ((m = line.match(/^subtitle:\s*(.*)$/))) { cfg.subtitle = unq(m[1]); continue; }
      if ((m = line.match(/^version:\s*(.*)$/))) { cfg.version = unq(m[1]); continue; }
    }
    if (!cfg.tasks.length) throw new Error("YAML: не найдено ни одной задачи (tasks)");
    return cfg;
    function unq(v) {
      v = v.trim();
      try { return JSON.parse(v); } catch (e) { return v.replace(/^['"]|['"]$/g, ""); }
    }
  }

  function normalize(cfg) {
    var c = {
      title: cfg.title || "TODO",
      subtitle: cfg.subtitle || "",
      version: cfg.version == null ? "" : String(cfg.version),
      tasks: (cfg.tasks || []).map(function (t) {
        var st = t.status;
        if (st === "in_progress" || st === "in-progress") st = "doing";
        if (st !== "done" && st !== "doing" && st !== "todo") st = "todo";
        return { text: String(t.text == null ? "" : t.text), status: st };
      })
    };
    if (!c.tasks.length) c.tasks = [{ text: "Empty", status: "todo" }];
    return c;
  }

  
  function render(cfgIn, opts) {
    opts = opts || {};
    var cfg = normalize(cfgIn || defaultConfig());
    var theme = opts.theme === "dark" ? "dark" : "light";
    var variant = VARIANTS[opts.variant] ? opts.variant : "pro";
    var v = VARIANTS[variant];
    var t = PALETTES[theme];
    var motion = opts.motion !== false;
    var uid = opts.uid || "g" + Math.floor(Math.random() * 1e9).toString(36);
    var c = counts(cfg.tasks);
    var pct = c.total ? Math.round((c.done / c.total) * 100) : 0;

    var parts = [];

    
    var hH = 168;
    var head = [];
    head.push(
      '<clipPath id="' + uid + '-hc"><rect x="0" y="0" width="' + W +
      '" height="' + hH + '" rx="' + RX + '"/></clipPath>'
    );
    head.push('<g clip-path="url(#' + uid + '-hc)">');
    head.push(cardRect(0, 0, W, hH, v.cardStroke ? null : t.surfaceContainer, (v.cardStroke || theme === "light") ? t.outlineVariant : null));
    head.push(deco("flower", 797, 6, 0.55, t.primaryContainer, "spin"));
    head.push(deco("sunny", 736, 96, 0.8, t.secondaryContainer, "spin-r"));
    head.push(deco("clover", 648, 92, 0.8, t.tertiaryContainer, "spin"));
    head.push("</g>");
    head.push(blob(PAD, 32, 52, t.primaryContainer, "cloud", t.onPrimaryContainer));
    var titleFit = fit(cfg.title, 40, 700, 560);
    head.push(text(100, 78, titleFit.text, { size: titleFit.size, weight: 700, fill: t.onSurface, cls: "up", delay: 0.05 }));
    if (cfg.subtitle)
      head.push(text(100, 122, cfg.subtitle, { size: 24, weight: 500, fill: t.onSurfaceVariant, cls: "up", delay: 0.15 }));
    if (cfg.version) {
      var vc = chip(W - PAD - 100, 36, "v" + cfg.version, {
        fill: t.primaryContainer, textFill: t.onPrimaryContainer, h: 40, size: 16, delay: 0.25
      });
      var vx = W - PAD - vc.w;
      vc = chip(vx, 36, "v" + cfg.version, {
        fill: t.primaryContainer, textFill: t.onPrimaryContainer, h: 40, size: 16, delay: 0.25
      });
      head.push(vc.svg);
    }
    parts.push({ y: 0, h: hH, svg: head.join("") });

    
    var hP = 284;
    var prog = [];
    prog.push(
      '<clipPath id="' + uid + '-pc"><rect x="0" y="0" width="' + W +
      '" height="' + hP + '" rx="' + RX + '"/></clipPath>'
    );
    prog.push('<g clip-path="url(#' + uid + '-pc)">');
    prog.push(cardRect(0, 0, W, hP, v.cardStroke ? null : t.surfaceContainerLow, (v.cardStroke || theme === "light") ? t.outlineVariant : null));
    prog.push(deco("sunny", 800, 178, 0.7, t.secondaryContainer, "spin-r"));
    prog.push("</g>");
    prog.push(blob(PAD, 32, 52, t.primaryContainer, "monitoring", t.onPrimaryContainer));
    prog.push(text(100, 72, "Progress", { size: 36, weight: 600, fill: t.onSurface, cls: "up", delay: 0.1 }));

    var pctStr = pct + "%";
    prog.push(text(PAD, 144, pctStr, { size: 64, weight: 700, fill: t.onSurface, cls: "up", delay: 0.2 }));
    prog.push(text(W - PAD, 144, c.done + " of " + c.total + " done", {
      size: 26, weight: 600, fill: t.onSurfaceVariant, anchor: "end", cls: "up", delay: 0.28
    }));

    var barY = 168, barH = 20;
    prog.push(
      '<rect x="' + PAD + '" y="' + barY + '" width="' + INNER + '" height="' + barH +
      '" rx="7" fill="' + (v.cardStroke ? t.surfaceContainerHighest : t.surfaceContainerHighest) + '"/>'
    );
    var wDone = c.total ? (INNER * c.done) / c.total : 0;
    var wDoing = c.total ? (INNER * c.doing) / c.total : 0;
    prog.push('<g class="grow" style="animation-delay:.3s">');
    if (wDone > 0)
      prog.push('<rect x="' + PAD + '" y="' + barY + '" width="' + n(wDone) + '" height="' + barH + '" rx="7" fill="' + t.primary + '"/>');
    if (wDoing > 0)
      prog.push('<rect x="' + n(PAD + wDone) + '" y="' + barY + '" width="' + n(wDoing) + '" height="' + barH + '" rx="7" fill="' + t.secondary + '"/>');
    prog.push("</g>");

    
    var cy = 214;
    var chips = [
      { k: "done", fill: t.primaryContainer, tf: t.onPrimaryContainer },
      { k: "doing", fill: t.secondaryContainer, tf: t.onSecondaryContainer },
      { k: "todo", fill: t.surfaceContainerHighest, tf: t.onSurfaceVariant }
    ];
    var cx = PAD;
    chips.forEach(function (ch, i) {
      var r = chip(cx, cy, c[ch.k] + " " + STATUS[ch.k].label, {
        fill: ch.fill, textFill: ch.tf, h: v.chipH, size: v.chipSize, delay: 0.4 + i * 0.08
      });
      prog.push(r.svg);
      cx += r.w + 10;
    });
    parts.push({ y: hH + GAP, h: hP, svg: prog.join("") });

    
    var top = 122;
    var hT = top + c.total * v.pitch - (v.pitch - v.rowH) + 36;
    var list = [];
    list.push(
      '<clipPath id="' + uid + '-lc"><rect x="0" y="0" width="' + W +
      '" height="' + hT + '" rx="' + RX + '"/></clipPath>'
    );
    list.push('<g clip-path="url(#' + uid + '-lc)">');
    list.push(cardRect(0, 0, W, hT, v.cardStroke ? null : t.surfaceContainerLow, (v.cardStroke || theme === "light") ? t.outlineVariant : null));
    list.push("</g>");
    list.push(blob(PAD, 32, 52, t.primaryContainer, "check", t.onPrimaryContainer));
    list.push(text(100, 72, "Tasks", { size: 36, weight: 600, fill: t.onSurface, cls: "up", delay: 0.15 }));
    var tc = chip(0, 36, c.total + " tasks", {
      fill: t.surfaceContainer, textFill: t.onSurfaceVariant,
      stroke: v.cardStroke ? t.outlineVariant : null, h: 40, size: 16, delay: 0.2
    });
    var tx = W - PAD - tc.w;
    tc = chip(tx, 36, c.total + " tasks", {
      fill: v.cardStroke ? "none" : t.surfaceContainer, textFill: t.onSurfaceVariant,
      stroke: v.cardStroke ? t.outlineVariant : null, h: 40, size: 16, delay: 0.2
    });
    list.push(tc.svg);

    var cbSize = v.rowH >= 90 ? 36 : (v.rowH >= 70 ? 30 : 24);
    cfg.tasks.forEach(function (task, i) {
      var y = top + i * v.pitch;
      var row = [];
      var delay = n(0.3 + Math.min(i, 24) * 0.04);
      row.push('<g class="up" style="animation-delay:' + delay + 's">');
      var rowAttrs =
        ' x="' + PAD + '" y="' + y + '" width="' + INNER + '" height="' + v.rowH + '" rx="20"';
      if (v.rowBg) row.push("<rect" + rowAttrs + ' fill="' + t[v.rowBg] + '"/>');
      else if (v.rowStroke)
        row.push("<rect" + rowAttrs + ' fill="none" stroke="' + t[v.rowStroke] + '" stroke-width="1.5"/>');

      var cbX = PAD + 16;
      var cbY = y + (v.rowH - cbSize) / 2;
      row.push(checkbox(cbX, cbY, cbSize, task.status, t));

      var textX = cbX + cbSize + 16;
      var done = task.status === "done";
      var chipSvg = "";
      var cx2 = W - PAD - 16;
      if (v.chip) {
        var lab2 = STATUS[task.status].label;
        var fill, tFill, stroke = null;
        if (task.status === "done") { fill = t.primaryContainer; tFill = t.onPrimaryContainer; }
        else if (task.status === "doing") { fill = t.secondaryContainer; tFill = t.onSecondaryContainer; }
        else { fill = v.cardStroke ? "none" : t.surfaceContainerHighest; tFill = t.onSurfaceVariant; stroke = v.cardStroke ? t.outlineVariant : null; }
        var cyy = y + (v.rowH - v.chipH) / 2;
        var r2 = chip(0, cyy, lab2, {
          fill: fill, textFill: tFill, stroke: stroke, h: v.chipH, size: v.chipSize, rx: v.chipH >= 30 ? 12 : 10
        });
        cx2 = W - PAD - 16 - r2.w;
        r2 = chip(cx2, cyy, lab2, {
          fill: fill, textFill: tFill, stroke: stroke, h: v.chipH, size: v.chipSize, rx: v.chipH >= 30 ? 12 : 10
        });
        chipSvg = r2.svg;
      }
      var maxW = Math.max(64, cx2 - 20 - textX);
      var ls = lines2(task.text, v.size, 500, maxW);
      var tf = {
        size: v.size, weight: 500,
        fill: done ? t.onSurfaceVariant : t.onSurface,
        decoration: done ? "line-through" : null
      };
      var clipId = uid + "-tx" + i;
      row.push('<clipPath id="' + clipId + '"><rect x="' + n(textX) + '" y="' + n(y) +
        '" width="' + n(maxW) + '" height="' + n(v.rowH) + '"/></clipPath>');
      row.push('<g clip-path="url(#' + clipId + ')">');
      if (ls.length === 1) {
        row.push(text(textX, y + v.rowH / 2 + v.size * 0.36, ls[0], tf));
      } else {
        var mid = y + v.rowH / 2;
        row.push(text(textX, mid - v.size * 0.35, ls[0], tf));
        row.push(text(textX, mid + v.size * 0.85, ls[1], tf));
      }
      row.push("</g>");
      if (chipSvg) row.push(chipSvg);
      row.push("</g>");
      list.push(row.join(""));
    });
    parts.push({ y: hH + GAP + hP + GAP, h: hT, svg: list.join("") });

    var total = hH + GAP + hP + GAP + hT + GAP;

    var style =
      (FONT
        ? "@font-face{font-family:G;src:url(data:font/woff2;base64," + FONT +
          ") format('woff2');font-weight:400 800}"
        : "") +
      "text{font-family:G,'Google Sans','Segoe UI',Roboto,sans-serif;" +
      "font-variation-settings:'ROND' 100}" +
      ".up{animation:up .8s cubic-bezier(.05,.7,.1,1) both}" +
      ".pop{transform-box:fill-box;transform-origin:center;animation:pop .6s cubic-bezier(.34,1.56,.64,1) both}" +
      ".fade{animation:fade .9s ease both}" +
      ".grow{transform-box:fill-box;transform-origin:left center;animation:grow 1.1s cubic-bezier(.2,0,0,1) both}" +
      ".spin{transform-box:fill-box;transform-origin:center;animation:spin 40s linear infinite}" +
      ".spin-r{transform-box:fill-box;transform-origin:center;animation:spin 28s linear infinite reverse}" +
      ".bob{transform-box:fill-box;transform-origin:center;animation:bob 7s ease-in-out infinite}" +
      "@keyframes up{from{opacity:0;transform:translateY(14px)}to{opacity:1;transform:none}}" +
      "@keyframes pop{from{opacity:0;transform:scale(.6)}to{opacity:1;transform:scale(1)}}" +
      "@keyframes fade{from{opacity:0}to{opacity:1}}" +
      "@keyframes grow{from{transform:scaleX(0)}to{transform:scaleX(1)}}" +
      "@keyframes spin{to{transform:rotate(360deg)}}" +
      "@keyframes bob{0%,100%{transform:translateY(0) rotate(0)}50%{transform:translateY(-10px) rotate(12deg)}}" +
      "@media (prefers-reduced-motion:reduce){*{animation:none!important}}" +
      (motion ? "" : "*{animation:none!important}");

    var label = cfg.title + " — " + c.done + "/" + c.total + " done";
    var svg =
      '<svg xmlns="http://www.w3.org/2000/svg" width="' + W + '" height="' + total +
      '" viewBox="0 0 ' + W + " " + total + '" role="img" aria-label="' + esc(label) + '">' +
      "<title>" + esc(label) + "</title>" +
      "<style>" + style + "</style>" +
      parts
        .map(function (p) {
          return '<g transform="translate(0 ' + p.y + ')">' + p.svg + "</g>";
        })
        .join("") +
      "</svg>";
    return svg;
  }

  return {
    render: render,
    defaultConfig: defaultConfig,
    cycleStatus: cycleStatus,
    counts: counts,
    toYaml: toYaml,
    fromYaml: fromYaml,
    normalize: normalize,
    PALETTES: PALETTES,
    VARIANTS: VARIANTS,
    STATUS: STATUS,
    ORDER: ORDER
  };
});
