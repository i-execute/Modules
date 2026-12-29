(function (root, factory) {
  if (typeof module === "object" && module.exports) module.exports = factory();
  else root.Forge = factory();
})(typeof self !== "undefined" ? self : this, function () {
  "use strict";

  const path = (d, fill) => `<path d="${d}" fill="${fill}"/>`;
  const group = (t, content) => `<g transform="${t}">${content}</g>`;
  const paint = (id, name) => `url(#${id}-${name})`;

  function metals(id) {
    return Object.entries({
      ice: ["#ffffff", "#d2dbf9", "#a7b7e2"],
      top: ["#e3eaff", "#aabdfc", "#7e8fcd"],
      edge: ["#91a7ff", "#5f71bb", "#383c76"],
      side: ["#5f71bb", "#313f89", "#17275a"],
    })
      .map(
        ([name, colors]) =>
          `<linearGradient id="${id}-${name}" x2="0.35" y2="1">${colors.map((c, i) => `<stop offset="${i / 2}" stop-color="${c}"/>`).join("")}</linearGradient>`,
      )
      .join("");
  }

  function mark(id) {
    const face = (d, name) => path(d, paint(id, name));
    const planes = [
      ["bottom", face("M0 66H72V82H0Z", "edge")],
      ["shelf", face("M0 0H72V44H0Z", "side")],
      ["middle", face("M0 0H59V44H0Z", "top")],
      ["side", face("M0 0H44V82H0Z", "side") + path("M9 23 34 37V44L9 58V48L24 40 9 33Z", "#d2dbf9")],
      ["top", face("M0 0H72V44H0Z", "top")],
      ["front", face("M0 0H72V17H18V32H59V49H18V82H0Z", "ice") + path("M0 0H72L0 1.5Z", "#ffffff")],
    ];
    const frames = Array.from({ length: 17 }, (_, i) => {
      const t = (Math.PI * i) / 8;
      const yaw = 0.64 + 0.24 * Math.sin(t);
      const pitch = 0.46 + 0.09 * Math.cos(t);
      const a = Math.cos(yaw),
        b = Math.sin(yaw);
      const c = Math.sin(pitch),
        d = Math.cos(pitch);
      const x = 53 - 36 * a + 22 * b;
      const y = 55 + 36 * b * c + 22 * a * c - 41 * d;
      const front = [a, -b * c, 0, d, x, y];
      const top = [a, -b * c, b, a * c, x - 44 * b, y - 44 * a * c];
      const shelf = (h) => [...top.slice(0, 5), top[5] + h * d];
      return {
        top,
        front,
        bottom: front,
        side: [b, a * c, 0, d, top[4], top[5]],
        middle: shelf(32),
        shelf: shelf(66),
      };
    });
    return planes
      .map(([key, shape]) => {
        const name = id + "-" + key;
        const matrices = frames.map((frame) => frame[key].map((v) => +v.toFixed(4)).join(","));
        const steps = matrices.map((m, i) => `${i * 6.25}%{transform:matrix(${m})}`).join("");
        return `<style>@keyframes ${name}{${steps}}</style><g transform="matrix(${matrices[0]})" style="animation:${name} 8s linear infinite">${shape}</g>`;
      })
      .join("");
  }

  function gear(x, y, teeth, color, reverse = false, phase = 0) {
    const r = teeth * 3.4;
    const point = (angle, radius) =>
      [Math.cos(angle) * radius, Math.sin(angle) * radius].map((v) => +v.toFixed(2)).join(" ");
    let d = "M";
    for (let i = 0; i < teeth; i++) {
      for (const [a, h] of [
        [-0.35, -3.6],
        [-0.18, 3],
        [0.18, 3],
        [0.35, -3.6],
      ]) {
        d += point(((i + a) * 2 * Math.PI) / teeth, r + h) + " ";
      }
    }
    const holes = Array.from({ length: 6 }, (_, i) =>
      group(
        "rotate(" + i * 60 + ")",
        `<rect x="${-r * 0.064}" y="${-r * 0.76}" width="${r * 0.128}" height="${r * 0.56}" rx="2" fill="${color}"/>`,
      ),
    ).join("");
    return group(
      `translate(${x} ${y}) rotate(${phase})`,
      `<g style="animation:turn ${teeth * 1.6}s linear infinite ${reverse ? "reverse" : "normal"}">` +
        `<path fill="${color}" fill-rule="evenodd" d="${d}Z M${-r * 0.73} 0a${r * 0.73} ${r * 0.73} 0 1 0 ${r * 1.46} 0a${r * 0.73} ${r * 0.73} 0 1 0 ${-r * 1.46} 0"/>` +
        holes +
        `<circle r="${r * 0.24}" fill="none" stroke="${color}" stroke-width="${r * 0.14}"/></g>`,
    );
  }

  const motion = `@keyframes turn{to{transform:rotate(360deg)}}@keyframes drift{50%{transform:translateY(-5px)}}@keyframes pulse{50%{opacity:.28;transform:scale(.62)}}.float{animation:drift 4s ease-in-out infinite}.shine{animation:pulse 4s ease-in-out infinite}@media(prefers-reduced-motion:reduce){svg *{animation:none!important}}`;

  function star(x, y, s, c) {
    return group(
      `translate(${x} ${y}) scale(${s})`,
      '<g class="shine">' + path("M0 -12Q1 -1 10 0Q1 1 0 12Q-1 1 -10 0Q-1 -1 0 -12", c) + "</g>",
    );
  }

  function logo() {
    return `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 160 160" role="img" aria-label="Execute Forge"><title>Execute Forge</title><style>${motion}</style><defs>${metals("ef")}</defs><rect width="160" height="160" rx="38" fill="#080f23"/>${group("translate(27 25)", '<g class="float">' + mark("ef") + "</g>")}${star(130, 31, 0.74, "#d2dbf9")}</svg>`;
  }

  function header(theme, count, id, font) {
    const dark = theme === "dark";
    const bg = dark ? "#080f23" : "#e4eaff";
    const ink = dark ? "#eef2ff" : "#0c1534";
    const muted = dark ? "#a7b7e2" : "#383c76";
    const accent = dark ? "#91a7ff" : "#4f569c";
    const label = (x, y, str, size, weight, color, attrs = "") =>
      `<text x="${x}" y="${y}" font-size="${size}" font-weight="${weight}" fill="${color}" ${attrs}>${str}</text>`;
    const dots = Array.from({ length: 60 }, (_, i) =>
      group(`rotate(${i * 6})`, `<path d="M0 -88v${i % 5 ? 2 : 6}" stroke="${accent}" stroke-width="1.5"/>`),
    ).join("");
    const chips = [
      ["Python 3.10+", 137],
      ["Telethon", 105],
      [count + " modules", 128],
    ];
    let left = 36;
    const tags = chips
      .map(([name, w]) => {
        const svg = group(
          `translate(${left} 172)`,
          `<rect width="${w}" height="36" rx="13" fill="${dark ? "#223267" : "#cad5fb"}"/>` +
            label(w / 2, 24, name, 16, 650, ink, 'text-anchor="middle"'),
        );
        left += w + 10;
        return svg;
      })
      .join("");
    const assembly = group(
      "translate(692 120)",
      `<circle r="101" fill="${dark ? "#0c1534" : "#d2dbf9"}"/>` +
        dots +
        gear(0, 0, 20, accent) +
        gear(82.52, -59.95, 10, muted, true, 18) +
        gear(-82.52, 59.95, 10, muted, true, 18) +
        '<circle r="50" fill="#080f23"/>' +
        group("translate(-36 -36) scale(.68)", '<g class="float">' + mark(id) + "</g>"),
    );
    return (
      `<svg xmlns="http://www.w3.org/2000/svg" width="840" height="240" viewBox="0 0 840 240" role="img" aria-label="Execute Forge, ${count} modules for Feroku"><title>Execute Forge</title><style>${font}${motion}</style><defs>${metals(id)}</defs><rect width="840" height="240" rx="34" fill="${bg}"/>` +
      label(38, 45, ">_  I-EXECUTE / MODULES", 15, 700, accent, 'class="mono" letter-spacing="2"') +
      label(34, 107, "Execute Forge", 58, 800, ink, 'letter-spacing="-2"') +
      label(37, 143, "Telegram modules for Feroku", 24, 500, muted) +
      tags +
      assembly +
      star(575, 63, 1.3, accent) +
      star(556, 83, 0.55, muted) +
      star(790, 182, 1.15, accent) +
      star(755, 208, 0.64, muted) +
      "</svg>"
    );
  }

  function link(theme, key, title) {
    const bg = theme === "dark" ? "#17275a" : "#d2dbf9";
    const fg = theme === "dark" ? "#e4eaff" : "#17275a";
    const icons = {
      feroku: "M8 5 1 12l7 7M16 5l7 7-7 7M14 2l-4 20",
      gallery: "M2 2h8v8H2zM14 2h8v8h-8zM2 14h8v8H2zM14 14h8v8h-8z",
      telegram: "M1 11 23 3l-5 18-8-6 7-7-10 6zM10 15v5l3-3",
    };
    const arrow = key === "gallery" ? "M231 20v16m-7-7 7 7 7-7" : "M225 34l12-12m-12 0h12v12";
    return `<svg xmlns="http://www.w3.org/2000/svg" width="264" height="56" viewBox="0 0 264 56" role="img" aria-label="${title}"><title>${title}</title><rect width="264" height="56" rx="20" fill="${bg}"/><circle cx="31" cy="28" r="20" fill="${fg}" opacity=".085"/><g stroke="${fg}" stroke-width="2" fill="none" stroke-linecap="round" stroke-linejoin="round"><path transform="translate(19 16)" d="${icons[key]}"/><path opacity=".8" d="${arrow}"/></g><text x="64" y="35" font-family="Arial,sans-serif" font-size="20" font-weight="600" fill="${fg}">${title}</text></svg>`;
  }

  return { logo, header, link };
});
