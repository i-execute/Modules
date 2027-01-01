
(function (root, factory) {
  if (typeof module === "object" && module.exports)
    module.exports = factory(require("./todo-svg.js"), require("./forge.js"));
  else root.ReadmeCards = factory(root.TodoSvg, root.Forge);
})(typeof self !== "undefined" ? self : this, function (T, Forge) {
  "use strict";

  var W = 840;

  function assets() {
    return (typeof globalThis !== "undefined" ? globalThis : window).__TODO_ASSETS__ || {};
  }
  function n(v) { return Math.round(v * 100) / 100; }
  function esc(s) {
    return String(s).replace(/&/g, "&amp;").replace(/</g, "&lt;")
      .replace(/>/g, "&gt;").replace(/\"/g, "&quot;");
  }
  function est(text, size, weight) {
    var f = weight >= 600 ? 0.565 : 0.545;
    return String(text).length * size * f;
  }

  function text(x, y, str, o) {
    o = o || {};
    var size = o.size || 17, weight = o.weight || 500;
    var attrs = ' x="' + n(x) + '" y="' + n(y) + '" font-size="' + size +
      '" font-weight="' + weight + '" fill="' + o.fill + '" xml:space="preserve"';
    if (o.anchor) attrs += ' text-anchor="' + o.anchor + '"';
    if (o.opacity != null) attrs += ' opacity="' + o.opacity + '"';
    if (o.cls) attrs += ' class="' + o.cls + '"';
    if (o.delay != null) attrs += ' style="animation-delay:' + o.delay + 's"';
    return "<text" + attrs + ">" + esc(str) + "</text>";
  }

  function icon(name, x, y, size, fill) {
    var d = (assets().icons || {})[name];
    if (!d) return "";
    var k = size / 960;
    return '<g transform="translate(' + n(x) + " " + n(y) + ") scale(" + k.toFixed(5) +
      ')"><g transform="translate(0 960)"><path d="' + d + '" fill="' + fill + '"/></g></g>';
  }

  function blob(x, y, size, fill, iconName, iconFill) {
    var C = assets().cookie;
    if (!C || !C.d) return "";
    var k = size / C.size;
    var g = '<g transform="translate(' + n(x) + " " + n(y) + ") scale(" + k.toFixed(5) +
      ") translate(" + -C.x + " " + -C.y + ')"><path d="' + C.d + '" fill="' + fill + '"/></g>';
    if (iconName) {
      var isz = Math.round(size * 0.55);
      g += icon(iconName, x + (size - isz) / 2, y + (size - isz) / 2, isz, iconFill);
    }
    return g;
  }

  function deco(key, cx, cy, k, fill, cls) {
    var s = (assets().shapes || {})[key];
    if (!s || !s.d) return "";
    var t = "translate(" + n(cx - s.cx * k) + " " + n(cy - s.cy * k) + ") scale(" + k + ")";
    var a = cls ? ' class="' + cls + '"' : "";
    return '<g transform="' + t + '"><path' + a + ' d="' + s.d + '" fill="' + fill + '"/></g>';
  }

  function chip(x, y, label, o) {
    o = o || {};
    var h = o.h || 32, size = o.size || 16, weight = o.weight || 600;
    var pad = 14;
    var w = Math.ceil(est(label, size, weight) + pad * 2);
    var s = '<rect x="' + n(x) + '" y="' + n(y) + '" width="' + w + '" height="' + h +
      '" rx="12" fill="' + (o.fill || "none") + '"/>';
    s += text(x + w / 2, y + h / 2 + size * 0.36, label, {
      size: size, weight: weight, fill: o.textFill, anchor: "middle"
    });
    return { svg: s, w: w };
  }

  function styleBlock(extra, skipFont = false) {
    var A = assets();
    return (!skipFont && A.font
      ? "@font-face{font-family:G;src:url(data:font/woff2;base64," + A.font +
        ") format('woff2');font-weight:400 800}"
      : "") +
      "text{font-family:G,'Google Sans','Segoe UI',Roboto,sans-serif;font-variation-settings:'ROND' 100}" +
      ".mono,text.mono{font-family:ui-monospace,'SF Mono','Cascadia Mono',Menlo,Consolas,monospace!important}" +
      ".spin{transform-box:fill-box;transform-origin:center;animation:spin 16s linear infinite}" +
      ".spin-r{transform-box:fill-box;transform-origin:center;animation:spin 8s linear infinite reverse}" +
      ".bob{transform-box:fill-box;transform-origin:center;animation:bob 7s ease-in-out infinite}" +
      ".wave{animation:wave 2.4s linear infinite}" +
      "@keyframes spin{to{transform:rotate(360deg)}}" +
      "@keyframes bob{0%,100%{transform:translateY(0) rotate(0)}50%{transform:translateY(-10px) rotate(12deg)}}" +
      "@keyframes wave{from{transform:translateX(0)}to{transform:translateX(-48px)}}" +
      "@media (prefers-reduced-motion:reduce){*{animation:none!important}}" +
      (extra || "");
  }

  function svgOpen(uid, h, title, useFont = false) {
    return '<svg xmlns="http://www.w3.org/2000/svg" width="' + W + '" height="' + h +
      '" viewBox="0 0 ' + W + " " + h + '" role="img" aria-label="' + esc(title) +
      '"><title>' + esc(title) + "</title><style>" + styleBlock("", !useFont) + "</style>";
  }

  function parseRuns(s) {
    var runs = [];
    var re = /\*\*([^*]+)\*\*|`([^`]+)`|\[([^\]]+)\]\(([^)\s]+)\)/g;
    var last = 0, m;
    while ((m = re.exec(s))) {
      if (m.index > last) runs.push({ k: "text", t: s.slice(last, m.index) });
      if (m[1] != null) runs.push({ k: "bold", t: m[1] });
      else if (m[2] != null) runs.push({ k: "code", t: m[2] });
      else runs.push({ k: "link", t: m[3] });
      last = re.lastIndex;
    }
    if (last < s.length) runs.push({ k: "text", t: s.slice(last) });
    if (!runs.length) runs.push({ k: "text", t: String(s || "") });
    return runs;
  }

  function runFont(k, bodySize) {
    if (k === "bold") return { size: bodySize, weight: 700 };
    if (k === "code") return { size: Math.max(18, bodySize - 4), weight: 500, mono: true };
    return { size: bodySize, weight: 500 };
  }

  function wrapRuns(runs, maxW, bodySize) {
    var lines = [];
    var line = [];
    var x = 0;
    function flush() {
      while (line.length && /^\s+$/.test(line[line.length - 1].t)) line.pop();
      if (line.length) lines.push(line);
      line = [];
      x = 0;
    }
    for (var i = 0; i < runs.length; i++) {
      var run = runs[i];
      var f = runFont(run.k, bodySize);
      var parts = String(run.t).split(/(\s+)/);
      for (var j = 0; j < parts.length; j++) {
        var part = parts[j];
        if (!part) continue;
        var isSp = /^\s+$/.test(part);
        var w = est(part, f.size, f.weight);
        if (!isSp && x + w > maxW && x > 0) flush();
        if (isSp && x === 0) continue;
        line.push({
          t: part, k: run.k, x: x, w: w,
          size: f.size, weight: f.weight, mono: !!f.mono
        });
        x += w;
      }
    }
    flush();
    return lines;
  }

  function mergeLine(segs) {
    var out = [];
    for (var i = 0; i < segs.length; i++) {
      var seg = segs[i];
      var last = out[out.length - 1];
      if (last && last.k === seg.k && last.size === seg.size && last.weight === seg.weight && last.mono === seg.mono) {
        last.t += seg.t;
        last.w += seg.w;
      } else {
        out.push({
          t: seg.t, k: seg.k, x: seg.x, w: seg.w,
          size: seg.size, weight: seg.weight, mono: seg.mono
        });
      }
    }
    return out;
  }

  function paintLines(x0, yTop, lines, pal, lh, opt) {
    opt = opt || {};
    if (!lines.length) return { svg: "", h: 0 };
    var s = "";
    var y = yTop;
    for (var i = 0; i < lines.length; i++) {
      var segs = mergeLine(lines[i]);
      var sz0 = segs[0] ? segs[0].size : 16;
      var baseline = y + sz0 * 0.8;
      var cls = [];
      if (opt.fade) cls.push("fade");
      if (opt.up) cls.push("up");
      var attrs = ' x="' + n(x0) + '" y="' + n(baseline) + '" xml:space="preserve"';
      if (cls.length) attrs += ' class="' + cls.join(" ") + '"';
      if (opt.delay != null) attrs += ' style="animation-delay:' + opt.delay + 's"';
      var inner = "";
      for (var j = 0; j < segs.length; j++) {
        var seg = segs[j];
        if (!seg.t) continue;
        var fill = seg.k === "link" ? pal.primary : pal.onSurface;
        var ta = ' fill="' + fill + '" font-size="' + seg.size + '" font-weight="' + seg.weight + '"';
        if (seg.mono) ta += ' class="mono"';
        if (seg.k === "link") ta += ' text-decoration="underline"';
        inner += "<tspan" + ta + ">" + esc(seg.t) + "</tspan>";
      }
      s += "<text" + attrs + ">" + inner + "</text>";
      y += lh;
    }
    return { svg: s, h: lines.length * lh };
  }

  function blockSvg(node, theme, opts) {
    opts = opts || {};
    theme = theme === "dark" ? "dark" : "light";
    const pal = {...T.PALETTES[theme], ...(theme === "dark"
      ? {surfaceContainer:"#221e41",outlineVariant:"#46508a",onSurface:"#f0efff",onSurfaceVariant:"#d9defd"}
      : {surfaceContainer:"#ded7f7",outlineVariant:"#bac4f1",onSurface:"#20254b",onSurfaceVariant:"#363e69"})};
    var uid = opts.uid || "b" + Math.random().toString(36).slice(2, 8);
    var PAD = 32;
    var INNER = W - PAD * 2;
    var BODY = 22;
    var LH = 32;
    var codeBg = theme === "dark" ? pal.surfaceContainerHigh : pal.surfaceContainerHighest;
    var parts = [];
    var y = PAD;

    function add(h, svg) {
      parts.push(svg);
      y += h;
    }

    if (node.title) {
      var tLines = wrapRuns([{ k: "bold", t: node.title }], INNER, 30);
      var tr = paintLines(PAD, y, tLines, pal, 38, { up: true, delay: 0.05 });
      add(tr.h + 10, tr.svg);
      parts.push('<line x1="' + PAD + '" y1="' + n(y) + '" x2="' + (W - PAD) + '" y2="' + n(y) +
        '" stroke="' + pal.outlineVariant + '" stroke-width="1"/>');
      y += 22;
    }

    (node.body || []).forEach(function (item) {
      if (item.type === "p") {
        var lines = wrapRuns(parseRuns(item.text), INNER, BODY);
        var r = paintLines(PAD, y, lines, pal, LH, { codeBg: codeBg, fade: true, delay: 0.12 });
        add(r.h + 16, r.svg);
      } else if (item.type === "ul" || item.type === "ol") {
        var indent = item.type === "ol" ? 48 : 40;
        (item.items || []).forEach(function (it, idx) {
          var lines = wrapRuns(parseRuns(it), INNER - indent, BODY);
          var mark = item.type === "ol"
            ? text(PAD, y + BODY * 0.78, (idx + 1) + ".", { size: 32, weight: 700, fill: pal.primary })
            : '<circle cx="' + n(PAD + 12) + '" cy="' + n(y + BODY * 0.5) +
              '" r="5.2" fill="' + pal.primary + '"/>';
          var r = paintLines(PAD + indent, y, lines, pal, LH, { codeBg: codeBg, fade: true, delay: 0.14 });
          add(Math.max(LH, r.h) + 8, mark + r.svg);
        });
        y += 8;
      } else if (item.type === "code") {
        var rawLines = String(item.text).split("\n");
        var padX = 24, padY = 22, clh = 32;
        var ch = padY * 2 + rawLines.length * clh;
        var s = '<rect x="' + PAD + '" y="' + n(y) + '" width="' + INNER + '" height="' + n(ch) +
          '" rx="16" fill="' + codeBg + '"/>';
        rawLines.forEach(function (ln, i) {
          s += text(PAD + padX, y + padY + i * clh + 22, ln, {
            size: 16, weight: 500, fill: pal.onSurface, cls: "mono"
          });
        });
        add(ch + 16, s);
      }
    });

    y += PAD - 6;
    var H = Math.max(88, Math.round(y));
    var label = node.title || node.key || "card";
    var out = svgOpen(uid, H, label, true);
    out += '<clipPath id="' + uid + '-c"><rect x="0" y="0" width="' + W + '" height="' + H + '" rx="32"/></clipPath>';
    out += '<g clip-path="url(#' + uid + '-c)">';
    out += '<rect x="0" y="0" width="' + W + '" height="' + H + '" rx="32" fill="' + pal.surfaceContainer +
      '" stroke="' + pal.outlineVariant + '" stroke-width="1.5"/>';
    out += parts.join("");
    out += "</g></svg>";
    return out;
  }

  function ellipsize(str, size, weight, maxW) {
    var s = String(str || "");
    if (est(s, size, weight) <= maxW) return s;
    while (s.length > 1 && est(s + "…", size, weight) > maxW) s = s.slice(0, -1);
    return s + "…";
  }

  function catalogSvg(items, theme, opts) {
    opts = opts || {};
    theme = theme === "dark" ? "dark" : "light";
    var pal = theme === "dark"
      ? {surfaceContainer:"#070d21",outlineVariant:"#273366",tertiaryContainer:"#242759",secondaryContainer:"#383c76",onSurface:"#e4eaff",primaryContainer:"#282d63",onPrimaryContainer:"#d2dbf9",primary:"#c1b4f4"}
      : {surfaceContainer:"#ecedff",outlineVariant:"#bfc8ef",tertiaryContainer:"#d5d9fa",secondaryContainer:"#dadffc",onSurface:"#0c1534",primaryContainer:"#d5d9fa",onPrimaryContainer:"#242759",primary:"#554986"};
    var uid = opts.uid || "c" + Math.random().toString(36).slice(2, 8);
    var title = opts.title || "All modules";
    var PAD = 32;
    var COLS = 2;
    var GAP = 28;
    var colW = (W - PAD * 2 - GAP) / COLS;
    var ROW = 48;
    var titleH = 90;
    var list = items || [];
    var rows = Math.max(1, Math.ceil(list.length / COLS));
    var H = Math.round(PAD + titleH + rows * ROW + PAD - 8);
    var s = svgOpen(uid, H, title);
    s += '<clipPath id="' + uid + '-c"><rect x="0" y="0" width="' + W + '" height="' + H + '" rx="32"/></clipPath>';
    s += '<g clip-path="url(#' + uid + '-c)">';
    s += '<rect x="0" y="0" width="' + W + '" height="' + H + '" rx="32" fill="' + pal.surfaceContainer +
      '" stroke="' + pal.outlineVariant + '" stroke-width="1.5"/>';
    s += deco("clover", 790, 16, 0.5, pal.tertiaryContainer, "spin");
    s += deco("sunny", 820, H - 70, 0.45, pal.secondaryContainer, "spin-r");
    s += "</g>";
    s += text(PAD, PAD + 46, title, { size: 46, weight: 700, fill: pal.onSurface, cls: "up", delay: 0.05 });
    var countLab = list.length + " modules";
    var cc = chip(W - PAD - Math.ceil(est(countLab, 14, 600) + 28), PAD + 10, countLab, {
      fill: pal.primaryContainer, textFill: pal.onPrimaryContainer, delay: 0.2
    });
    s += cc.svg;
    s += '<line x1="' + PAD + '" y1="' + n(PAD + 68) + '" x2="' + (W - PAD) + '" y2="' + n(PAD + 68) +
      '" stroke="' + pal.outlineVariant + '" stroke-width="1"/>';
    list.forEach(function (it, i) {
      var col = i % COLS;
      var row = Math.floor(i / COLS);
      var x = PAD + col * (colW + GAP);
      var y = PAD + titleH + row * ROW;
      var ver = it.version ? "v" + it.version : "";
      var verW = ver ? est(ver, 20, 600) + 10 : 0;
      var name = ellipsize(it.name || it.file || "", 26, 700, colW - verW);
      s += text(x, y + 30, name, { size: 26, weight: 700, fill: pal.onSurface, cls: "fade", delay: 0.08 });
      if (ver) {
        s += text(x + colW, y + 30, ver, {
          size: 20, weight: 600, fill: pal.primary, anchor: "end", cls: "fade", delay: 0.1
        });
      }
    });
    s += "</svg>";
    return s;
  }

  function sparkle(x, y, size, color) {
    return `<g transform="translate(${x} ${y}) scale(${size / 10})">
      <path class="spin" fill="${color}" d="M0-10Q1-1 10 0Q1 1 0 10Q-1 1-10 0Q-1-1 0-10"/>
    </g>`;
  }

  function wheel(teeth, color, detailed) {
    const pitch = 2 * Math.PI / teeth;
    const point = (angle, radius) => n(radius * Math.cos(angle)) + " " + n(radius * Math.sin(angle));
    const rim = Array.from({ length: teeth }, (_, i) => {
      const at = (phase, height) => point((i + phase) * pitch, 100 + height * 200 / teeth);
      return `${at(-0.39, -1.14)}Q${at(-0.29, -1.14)} ${at(-0.26, -0.75)}` +
        `L${at(-0.17, 0.53)}Q${at(-0.15, 0.82)} ${at(-0.07, 0.82)}` +
        `L${at(0.07, 0.82)}Q${at(0.15, 0.82)} ${at(0.17, 0.53)}` +
        `L${at(0.26, -0.75)}Q${at(0.29, -1.14)} ${at(0.39, -1.14)}`;
    }).join("L");
    const large = teeth === 20;
    const bore = detailed && large ? 28 : 39;
    const cutouts = detailed && large ? Array.from({ length: 6 }, (_, i) => {
      const a = i * Math.PI / 3;
      return `M${point(a, 57)}m-17 0a17 17 0 1 0 34 0a17 17 0 1 0-34 0Z`;
    }).join("") : "";
    return `<g class="${large ? "spin" : "spin-r"}">
      <path fill="${color}" fill-rule="evenodd" d="M${rim}Z M-${bore} 0a${bore} ${bore} 0 1 0 ${2*bore} 0a${bore} ${bore} 0 1 0 -${2*bore} 0Z${cutouts}"/>
    </g>`;
  }

  function mechanism(x, y, radius, angles, palette, detailed = false) {
    const scale = radius / 100;
    let s = `<g transform="translate(${x} ${y}) scale(${scale})">${wheel(20, palette.primary, detailed)}`;
    for (const [index, angle] of angles.entries()) {
      const rotation = (3 * angle + 18) % 36;
      s += `<g transform="rotate(${angle}) translate(151.5 0) rotate(${rotation - angle}) scale(.5)">${wheel(10, index ? palette.secondary : palette.tertiary, detailed)}</g>`;
    }
    return s + "</g>";
  }

  function heroSvg(theme, opts) {
    opts = opts || {};
    theme = theme === "dark" ? "dark" : "light";
    const t = {...T.PALETTES[theme], ...(theme === "dark"
      ? {surfaceContainer:"#302656",primary:"#c99bb3",secondary:"#89bbca",tertiary:"#9599d1",primaryContainer:"#5862ac",secondaryContainer:"#202c5c",onPrimaryContainer:"#ffffff",onSecondaryContainer:"#e3e7ff",onSurfaceVariant:"#eef0ff"}
      : {surfaceContainer:"#c5b7f0",primary:"#8a3862",secondary:"#1f6172",tertiary:"#493da1",primaryContainer:"#b3befb",secondaryContainer:"#eef0ff",onPrimaryContainer:"#212758",onSecondaryContainer:"#30366b",onSurfaceVariant:"#30345c",outlineVariant:"#aeb9ee"})};
    var uid = opts.uid || "h" + Math.random().toString(36).slice(2, 8);
    var H = 216;
    var s = svgOpen(uid, H, "Execute Forge · Modules", true).replace("@font-face{", "@font-face{font-display:swap;");
    s += '<clipPath id="' + uid + '-c"><rect x="0" y="0" width="' + W + '" height="' + H + '" rx="32"/></clipPath>';
    s += '<g clip-path="url(#' + uid + '-c)">';
    var heroStroke = theme === "light" ? ' stroke="' + t.outlineVariant + '" stroke-width="1.5"' : "";
    s += '<rect x="0" y="0" width="' + W + '" height="' + H + '" rx="32" fill="' + t.surfaceContainer + '"' + heroStroke + '/>';
    const tint = t.secondary;
    const accent = t.primary;
    s += mechanism(711, 107, 56, [216, 36], t, true);
    s += sparkle(711, 107, 12, accent);
    s += sparkle(780, 49, 18, tint);
    s += sparkle(801, 68, 8, accent);
    s += sparkle(637, 157, 14, accent);
    s += sparkle(622, 178, 6, tint);
    s += "</g>";
    s += Forge.logo(16).replace('width="512" height="512"', 'x="30" y="28" width="114" height="114"');
    s += text(170, 82, "Modules", { size: 56, weight: 700, fill: theme === "dark" ? "#f0eaff" : "#3e3887" });
    s += text(172, 121, "Telegram modules by Execute Forge", {
      size: 23, weight: 500, fill: t.onSurfaceVariant
    });
    var chips = ["Python 3.10+", "Telethon", "Rich messages", "Inline UI", "Linux"];
    var x = 28;
    chips.forEach(function (c, i) {
      var r = chip(x, 156, c, {
        fill: i === 0 ? t.primaryContainer : t.secondaryContainer,
        textFill: i === 0 ? t.onPrimaryContainer : t.onSecondaryContainer,
      });
      s += r.svg;
      x += r.w + 8;
    });
    s += text(426, 79, (opts.project?.version || "") + " modules", { size: 16, weight: 600, fill: t.primary });
    s += "</svg>";
    return s;
  }

  function waveSvg(theme, opts) {
    opts = opts || {};
    theme = theme === "dark" ? "dark" : "light";
    var t = {primary:theme === "dark" ? "#b3a5ed" : "#63579c"};
    var uid = opts.uid || "w" + Math.random().toString(36).slice(2, 8);
    var pts = [];
    for (var i = 0; i <= W + 96; i += 4)
      pts.push(i + " " + (14 + 5 * Math.sin((2 * Math.PI * i) / 48)).toFixed(1));
    return '<svg xmlns="http://www.w3.org/2000/svg" width="' + W + '" height="28" viewBox="0 0 ' +
      W + ' 28" role="img" aria-label="wave"><style>' + styleBlock("", true) + "</style>" +
      '<clipPath id="' + uid + '-w"><rect x="0" y="0" width="' + W + '" height="28"/></clipPath>' +
      '<g clip-path="url(#' + uid + '-w)"><path class="wave" d="M' + pts.join(" L") +
      '" fill="none" stroke="' + t.primary + '" stroke-width="5" stroke-linecap="round"/></g></svg>';
  }

  function progressLine(cfg) {
    var c = T.counts(cfg.tasks);
    var pct = c.total ? Math.round((c.done / c.total) * 100) : 0;
    return "**" + c.done + " / " + c.total + " done (" + pct + "%)** · " +
      c.doing + " in progress · " + c.todo + " planned";
  }

  function shieldsUrl(b) {
    function enc(s) {
      return encodeURIComponent(s).replace(/-/g, "--").replace(/_/g, "__");
    }
    var u = "https://img.shields.io/badge/" + enc(b.label) + "-" + enc(b.msg) + "-" + b.color +
      "?style=flat";
    if (b.labelColor) u += "&labelColor=" + b.labelColor;
    if (b.logo) u += "&logo=" + b.logo + "&logoColor=white";
    return u;
  }

  function pictureMd(srcL, srcD, alt, width) {
    return "<picture>\n" +
      '  <source media="(prefers-color-scheme: dark)" srcset="' + srcD + '">\n' +
      '  <img src="' + srcL + '" alt="' + esc(alt) + '"' + (width ? ' width="' + width + '"' : "") + ">\n" +
      "</picture>";
  }

  function pictureOrImg(s, imgs) {
    var pair = imgs[s.key];
    if (!pair) return "";
    var alt = s.alt || s.title || s.key || "";
    var width = s.width || (s.type === "image" ? s.width : 840);
    if (s.type === "image" && !Array.isArray(pair)) {
      return '<img src="' + pair + '" alt="' + esc(alt) + '"' + (s.width ? ' width="' + s.width + '"' : "") + ">";
    }
    if (Array.isArray(pair)) return pictureMd(pair[0], pair[1], alt, width || 840);
    return '<img src="' + pair + '" alt="' + esc(alt) + '" width="840">';
  }

  function navigation(items, embed) {
    return '<p align="center">' + items.map(({key, href, title}, index) => {
      const src = theme => embed
        ? "data:image/svg+xml;charset=utf-8," + encodeURIComponent(Forge.link(theme, key, title))
        : `Storage/link-${key}-${theme}.svg`;
      const picture = `<picture><source media="(prefers-color-scheme: dark)" srcset="${src("dark")}"><img src="${src("light")}" width="48%" alt="${esc(title)}"></picture>`;
      const item = href ? `<a href="${esc(href)}">${picture}</a>` : picture;
      return (index && index % 2 === 0 ? "<br>" : "") + item;
    }).join(" ") + "</p>";
  }

  function galleryCard(item, inline) {
    const stem = item.file.replace(/\.py$/, "");
    const base = "Storage/Cards/" + stem;
    const href = inline ? "https://github.com/i-execute/Modules/blob/main/" : "";
    const src = inline?.["banner-" + item.file] || base + ".webp";
    const button = inline?.["source-" + item.file] || base + ".svg";
    return `<a href="${href + esc(item.src)}"><img src="${src}" width="840" alt="${esc(item.name)}"></a><br><a href="${href + esc(item.file)}"><img src="${button}" width="840" alt="Source · ${esc(item.name)} v${esc(item.version)}"></a>`;
  }

  function gallery(items, inline) {
    return '<p align="center">' + items.map(item => galleryCard(item, inline)).join("<br>\n") + "</p>";
  }

  function toMd(sec, imgs) {
    imgs = imgs || {};
    var out = [];
    sec.forEach(function (s) {
      switch (s.type) {
        case "navigation": out.push(navigation(s.items, false)); break;
        case "badges":
          out.push('<p align="center">\n  ' + s.items.map(function (b) {
            var img = '<img src="' + shieldsUrl(b) + '" alt="' + esc(b.alt) + '">';
            return b.href ? '<a href="' + b.href + '">' + img + "</a>" : img;
          }).join("\n  ") + "\n</p>");
          break;
        case "image":
        case "block":
        case "catalog": {
          var inner = pictureOrImg(s, imgs);
          if (!inner) break;
          out.push(s.center !== false ? '<p align="center">\n  ' + inner.split("\n").join("\n  ") + "\n</p>" : inner);
          break;
        }
        case "h2": out.push("## " + s.text); break;
        case "p": out.push((s.center ? '<p align="center">' : "") + s.text + (s.center ? "</p>" : "")); break;
        case "raw": out.push(s.text); break;
        case "ul": out.push(s.items.map(function (i) { return "- " + i; }).join("\n")); break;
        case "ol": out.push(s.items.map(function (i, k) { return (k + 1) + ". " + i; }).join("\n")); break;
        case "gallery": {
          out.push(gallery(s.items));
          break;
        }
        case "code": out.push("```" + (s.lang || "") + "\n" + s.text + "\n```"); break;
        case "table":
          out.push("| " + s.head.join(" | ") + " |\n|" +
            s.head.map(function () { return "---"; }).join("|") + "|\n" +
            s.rows.map(function (r) { return "| " + r.join(" | ") + " |"; }).join("\n"));
          break;
      }
      out.push("");
    });
    return out.join("\n").replace(/\n{3,}/g, "\n\n").trim() + "\n";
  }

  function inlineHtml(s) {
    var h = esc(s);
    h = h.replace(/\*\*([^*]+)\*\*/g, "<strong>$1</strong>");
    h = h.replace(/`([^`]+)`/g, "<code>$1</code>");
    h = h.replace(/\[([^\]]+)\]\(([^)\s]+)\)/g, '<a href="$2" target="_blank" rel="noopener">$1</a>');
    return h;
  }

  function badgeHtml(b) {
    var left = b.labelColor ? ' style="background:#' + b.labelColor + '"' : "";
    var right = '<span class="bdg-r" style="background:#' + b.color + '">' +
      esc(b.msg.replace(/%2B/g, "+").replace(/__/g, "_").replace(/%20/g, " ")) + "</span>";
    var inner = '<span class="bdg-l"' + left + ">" + esc(b.label) + "</span>" + right;
    if (b.href)
      return '<a class="bdg" href="' + b.href + '" target="_blank" rel="noopener">' + inner + "</a>";
    return '<span class="bdg">' + inner + "</span>";
  }

  function pairHtml(cls, style, L, D) {
    if (L && D) {
      return '<div class="' + cls + ' rd-pair" style="' + style + '">' +
        '<div class="rd-light">' + L + "</div>" +
        '<div class="rd-dark">' + D + "</div></div>";
    }
    return '<div class="' + cls + '" style="' + style + '">' + (L || D) + "</div>";
  }

  function toHtml(sec, inline) {
    inline = inline || {};
    var out = [];
    sec.forEach(function (s) {
      switch (s.type) {
        case "navigation": out.push(navigation(s.items, true)); break;
        case "badges":
          out.push('<div class="rmd-badges">' + s.items.map(badgeHtml).join("") + "</div>");
          break;
        case "image": {
          var L = inline[s.key + "Light"] || inline[s.key];
          var D = inline[s.key + "Dark"];
          if (!L && !D) break;
          var cls = s.key === "logo" ? "rmd-logo" : "rmd-img";
          var style = "max-width:" + (s.width || 840) + "px";
          out.push(pairHtml(cls, style, L, D));
          break;
        }
        case "block":
        case "catalog": {
          var bL = inline["block-" + s.key + "Light"] || inline[s.key + "Light"];
          var bD = inline["block-" + s.key + "Dark"] || inline[s.key + "Dark"];
          if (!bL && s.type === "block") bL = blockSvg(s, "light", { uid: "ibl-" + s.key });
          if (!bD && s.type === "block") bD = blockSvg(s, "dark", { uid: "ibd-" + s.key });
          if (!bL && !bD) break;
          out.push(pairHtml("rmd-img", "max-width:840px", bL, bD));
          break;
        }
        case "h2": out.push('<h2 id="' + esc(s.text.toLowerCase()) + '">' + inlineHtml(s.text) + "</h2>"); break;
        case "p": out.push("<p" + (s.center ? ' class="rmd-center"' : "") + ">" + inlineHtml(s.text) + "</p>"); break;
        case "raw": out.push(s.text.replace(/align="center"/g, 'class="rmd-center"')); break;
        case "ul": out.push("<ul>" + s.items.map(function (i) { return "<li>" + inlineHtml(i) + "</li>"; }).join("") + "</ul>"); break;
        case "ol": out.push("<ol>" + s.items.map(function (i) { return "<li>" + inlineHtml(i) + "</li>"; }).join("") + "</ol>"); break;
        case "gallery": {
          out.push(gallery(s.items, inline));
          break;
        }
        case "code": out.push('<pre class="rmd-code"><code>' + esc(s.text) + "</code></pre>"); break;
        case "table":
          out.push("<table><thead><tr>" + s.head.map(function (h) { return "<th>" + inlineHtml(h) + "</th>"; }).join("") +
            "</tr></thead><tbody>" +
            s.rows.map(function (r) { return "<tr>" + r.map(function (c) { return "<td>" + inlineHtml(c) + "</td>"; }).join("") + "</tr>"; }).join("") +
            "</tbody></table>");
          break;
      }
    });
    return out.join("\n");
  }

  function create(project) {
    project = project || {};
    return {
      project: project,
      toMd: toMd,
      toHtml: toHtml,
      heroSvg: function (theme, opts) {
        opts = opts || {};
        if (!opts.project) opts.project = project;
        return heroSvg(theme, opts);
      },
      waveSvg: waveSvg,
      blockSvg: blockSvg,
      catalogSvg: catalogSvg,
      progressLine: progressLine
    };
  }

  return {
    create: create,
    toMd: toMd,
    toHtml: toHtml,
    heroSvg: heroSvg,
    waveSvg: waveSvg,
    blockSvg: blockSvg,
    catalogSvg: catalogSvg,
    progressLine: progressLine
  };
});
