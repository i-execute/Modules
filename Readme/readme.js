
(function (root, factory) {
  if (typeof module === "object" && module.exports)
    module.exports = factory(require("./todo-svg.js"));
  else root.ReadmeCards = factory(root.TodoSvg);
})(typeof self !== "undefined" ? self : this, function (T) {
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
    var h = o.h || 32, size = o.size || 14, weight = o.weight || 600;
    var pad = 14;
    var w = Math.ceil(est(label, size, weight) + pad * 2);
    var s = '<rect x="' + n(x) + '" y="' + n(y) + '" width="' + w + '" height="' + h +
      '" rx="12" fill="' + (o.fill || "none") + '"/>';
    s += text(x + w / 2, y + h / 2 + size * 0.36, label, {
      size: size, weight: weight, fill: o.textFill, anchor: "middle", cls: "fade", delay: o.delay
    });
    return { svg: s, w: w };
  }

  function styleBlock(extra) {
    var A = assets();
    return (A.font
      ? "@font-face{font-family:G;src:url(data:font/woff2;base64," + A.font +
        ") format('woff2');font-weight:400 800}"
      : "") +
      "text{font-family:G,'Google Sans','Segoe UI',Roboto,sans-serif;font-variation-settings:'ROND' 100}" +
      ".mono,text.mono{font-family:ui-monospace,'SF Mono','Cascadia Mono',Menlo,Consolas,monospace!important}" +
      ".up{animation:up .8s cubic-bezier(.05,.7,.1,1) both}" +
      ".fade{animation:fade .9s ease both}" +
      ".pop{transform-box:fill-box;transform-origin:center;animation:pop .6s cubic-bezier(.34,1.56,.64,1) both}" +
      ".spin{transform-box:fill-box;transform-origin:center;animation:spin 40s linear infinite}" +
      ".spin-r{transform-box:fill-box;transform-origin:center;animation:spin 28s linear infinite reverse}" +
      ".bob{transform-box:fill-box;transform-origin:center;animation:bob 7s ease-in-out infinite}" +
      ".wave{animation:wave 2.4s linear infinite}" +
      "@keyframes up{from{opacity:0;transform:translateY(14px)}to{opacity:1;transform:none}}" +
      "@keyframes fade{from{opacity:0}to{opacity:1}}" +
      "@keyframes pop{from{opacity:0;transform:scale(.6)}to{opacity:1;transform:scale(1)}}" +
      "@keyframes spin{to{transform:rotate(360deg)}}" +
      "@keyframes bob{0%,100%{transform:translateY(0) rotate(0)}50%{transform:translateY(-10px) rotate(12deg)}}" +
      "@keyframes wave{from{transform:translateX(0)}to{transform:translateX(-48px)}}" +
      "@media (prefers-reduced-motion:reduce){*{animation:none!important}}" +
      (extra || "");
  }

  function svgOpen(uid, h, title) {
    return '<svg xmlns="http://www.w3.org/2000/svg" width="' + W + '" height="' + h +
      '" viewBox="0 0 ' + W + " " + h + '" role="img" aria-label="' + esc(title) +
      '"><title>' + esc(title) + "</title><style>" + styleBlock() + "</style>";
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
    var pal = T.PALETTES[theme];
    var uid = opts.uid || "b" + Math.random().toString(36).slice(2, 8);
    var PAD = 44;
    var INNER = W - PAD * 2;
    var BODY = 38;
    var LH = 54;
    var codeBg = theme === "dark" ? pal.surfaceContainerHigh : pal.surfaceContainerHighest;
    var parts = [];
    var y = PAD;

    function add(h, svg) {
      parts.push(svg);
      y += h;
    }

    if (node.title) {
      var tLines = wrapRuns([{ k: "bold", t: node.title }], INNER, 46);
      var tr = paintLines(PAD, y, tLines, pal, 58, { up: true, delay: 0.05 });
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
    var out = svgOpen(uid, H, label);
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
    var pal = T.PALETTES[theme];
    var uid = opts.uid || "c" + Math.random().toString(36).slice(2, 8);
    var title = opts.title || "All modules";
    var PAD = 44;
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

  function heroSvg(theme, opts) {
    opts = opts || {};
    theme = theme === "dark" ? "dark" : "light";
    var t = T.PALETTES[theme];
    var uid = opts.uid || "h" + Math.random().toString(36).slice(2, 8);
    var p = opts.project || {};
    var name = p.name || "README";
    var subtitle = p.subtitle || "";
    var version = p.version != null ? String(p.version) : "";
    var chips = p.chips || [];
    var iconName = p.icon || "code";
    var chipY = 156;
    var H = 236;
    var placed = [];
    var x = 28;
    chips.forEach(function (c, i) {
      var w = Math.ceil(est(c, 14, 600) + 28);
      if (x > 28 && x + w > W - 28) {
        chipY += 40;
        x = 28;
        H = Math.max(H, chipY + 32 + 28);
      }
      placed.push({ x: x, y: chipY, label: c, i: i, w: w });
      x += w + 8;
    });
    var s = svgOpen(uid, H, name + (subtitle ? " — " + subtitle : ""));
    s += '<clipPath id="' + uid + '-c"><rect x="0" y="0" width="' + W + '" height="' + H + '" rx="32"/></clipPath>';
    s += '<g clip-path="url(#' + uid + '-c)">';
    var heroStroke = theme === "light" ? ' stroke="' + t.outlineVariant + '" stroke-width="1.5"' : "";
    s += '<rect x="0" y="0" width="' + W + '" height="' + H + '" rx="32" fill="' + t.surfaceContainer + '"' + heroStroke + "/>";
    s += deco("flower", 790, 8, 0.55, t.primaryContainer, "spin");
    s += deco("sunny", 818, 200, 0.55, t.secondaryContainer, "spin-r");
    s += deco("clover", 700, 200, 0.7, t.tertiaryContainer, "spin");
    s += "</g>";
    s += blob(28, 32, 48, t.primaryContainer, iconName, t.onPrimaryContainer);
    s += text(90, 72, name, { size: 44, weight: 700, fill: t.onSurface, cls: "up", delay: 0.05 });
    if (subtitle) {
      s += text(90, 110, ellipsize(subtitle, 24, 500, W - 120), {
        size: 24, weight: 500, fill: t.onSurfaceVariant, cls: "up", delay: 0.15
      });
    }
    placed.forEach(function (c) {
      var r = chip(c.x, c.y, c.label, {
        fill: c.i === 0 ? t.primaryContainer : t.secondaryContainer,
        textFill: c.i === 0 ? t.onPrimaryContainer : t.onSecondaryContainer,
        delay: 0.35 + c.i * 0.08
      });
      s += r.svg;
    });
    if (version) {
      var vLabel = /^v/i.test(version) ? version : version;
      var vc = chip(W - 28 - Math.ceil(est(vLabel, 14, 600) + 28), 32, vLabel, {
        fill: t.primaryContainer, textFill: t.onPrimaryContainer, delay: 0.25
      });
      s += vc.svg;
    }
    s += "</svg>";
    return s;
  }

  function waveSvg(theme, opts) {
    opts = opts || {};
    theme = theme === "dark" ? "dark" : "light";
    var t = T.PALETTES[theme];
    var uid = opts.uid || "w" + Math.random().toString(36).slice(2, 8);
    var pts = [];
    for (var i = 0; i <= W + 96; i += 4)
      pts.push(i + " " + (14 + 5 * Math.sin((2 * Math.PI * i) / 48)).toFixed(1));
    return '<svg xmlns="http://www.w3.org/2000/svg" width="' + W + '" height="28" viewBox="0 0 ' +
      W + ' 28" role="img" aria-label="wave"><style>' + styleBlock() + "</style>" +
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

  function toMd(sec, imgs) {
    imgs = imgs || {};
    var out = [];
    sec.forEach(function (s) {
      switch (s.type) {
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
          var gItems = s.items || [];
          var rows = [];
          function gCell(it) {
            if (!it) return '<td width="50%"></td>';
            var href = it.file || (it.name + ".py");
            var cap = '<a href="' + esc(href) + '"><strong>' + esc(it.name) + '</strong></a>' + (it.version ? " · v" + esc(it.version) : "");
            if (it.original) cap += ' · <a href="' + esc(it.original) + '">Original</a>';
            return '<td width="50%" valign="top" align="center">' +
              "<p>" + cap + "</p>\n" +
              '  <a href="' + esc(it.src) + '"><img src="' + esc(it.src) + '" alt="' + esc(it.name) + '" width="400"></a></td>';
          }
          for (var gi = 0; gi < gItems.length; gi += 2) {
            rows.push("  <tr>\n    " + gCell(gItems[gi]) + "\n    " + gCell(gItems[gi + 1]) + "\n  </tr>");
          }
          if (rows.length) out.push('<table width="100%">\n' + rows.join("\n") + "\n</table>");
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
        case "h2": out.push("<h2>" + inlineHtml(s.text) + "</h2>"); break;
        case "p": out.push("<p" + (s.center ? ' class="rmd-center"' : "") + ">" + inlineHtml(s.text) + "</p>"); break;
        case "raw": out.push(s.text.replace(/align="center"/g, 'class="rmd-center"')); break;
        case "ul": out.push("<ul>" + s.items.map(function (i) { return "<li>" + inlineHtml(i) + "</li>"; }).join("") + "</ul>"); break;
        case "ol": out.push("<ol>" + s.items.map(function (i) { return "<li>" + inlineHtml(i) + "</li>"; }).join("") + "</ol>"); break;
        case "gallery": {
          var hItems = s.items || [];
          var hRows = [];
          function hCell(it) {
            if (!it) return "<td></td>";
            var src = (inline && (inline["banner-" + it.name] || inline["banner-" + it.file])) || it.src;
            var cap = esc(it.name) + (it.version ? ' <span>v' + esc(it.version) + "</span>" : "");
            return '<td><div class="mod-name">' + cap + '</div><img src="' + src + '" alt="' + esc(it.name) + '"></td>';
          }
          for (var hi = 0; hi < hItems.length; hi += 2) {
            hRows.push("<tr>" + hCell(hItems[hi]) + hCell(hItems[hi + 1]) + "</tr>");
          }
          if (hRows.length) out.push('<table class="mod-grid">' + hRows.join("") + "</table>");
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
