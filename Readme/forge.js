(function (root, factory) {
  if (typeof module === "object" && module.exports) module.exports = factory();
  else root.Forge = factory();
})(typeof self !== "undefined" ? self : this, function () {
  "use strict";

  const group = (t, content) => `<g transform="${t}">${content}</g>`;
  function mark(id, animated = true) {
    const samples = animated ? Array.from({length: 41}, (_,i) => i/40) : [0];
    const clamp = x => Math.max(0, Math.min(1, x));
    const poses = samples.map(t => {
      const yaw = .51 + .14 * Math.sin(2*Math.PI*t);
      const step = (3.75*t-.875)/2.1;
      const p = clamp((step-.11)/.285);
      const split = p**3*(10+p*(-15+6*p))*(1-clamp((step-.46)/.29)**3);
      return {sin:Math.sin(yaw),cos:Math.cos(yaw),lift:8*Math.sin(Math.PI*t)**2,split};
    });
    const blocks = [
      [-22,-44,0,63,18,22,11,-13,0],
      [-22,-9,0,47,18,22,24,0,14],
      [-22,26,-9,63,18,13,11,13,-15],
      [-42,-44,0,20,88,22,-10,0,0]
    ];
    let css = "";
    const pieces = blocks.map(([x,y,z,w,h,d,dx,dy,dz],i) => {
      const planes = poses.map(({sin,cos,lift,split})=>{
        const X=x+dx*split, Y=y+dy*split-lift, Z=(z+d+dz*split)*.92;
        const u=X*cos+Z*sin, v=Y*Math.cos(.48)+(X*sin-Z*cos)*Math.sin(.48);
        const a=sin*Math.sin(.48), b=Math.cos(.48), c=cos*Math.sin(.48);
        return [[-sin,c,0,b,u,v],[cos,a,-sin,c,u,v+h*b],[cos,a,0,b,u,v]];
      });
      return [0,1,2].map(j=>{
        const name = `${id}-b${i}-p${j}`;
        const transforms = planes.map(frame=>frame[j].map(v=>+v.toFixed(4)).join(","));
        const width=j===0?1.84*d:w, height=j===1?1.84*d:h;
        const color=["#403773","#211e45",i===2?"#655b9b":"#aea3e2"][j];
        if(animated) css+=`@keyframes ${name}{${transforms.map((v,k)=>`${k*2.5}%{transform:matrix(${v})}`).join("")}}`;
        const outline=i===3 ? "M20 17.8V35.2 M20 52.8V88H0V0H20.2" : `M-.25 0H${w}V${h}H-.25`;
        const glow=animated && j===2 ? `<path class="rim" d="${outline}" stroke="#edeaff" fill="none" stroke-width="1.7"/>`:"";
        return `<g transform="matrix(${transforms[0]})" ${animated?`style="animation:${name} 3.75s linear infinite"`:""}><rect width="${width}" height="${height}" fill="${color}" stroke="${color}" stroke-width=".28"/>${glow}</g>`;
      }).join("");
    }).join("");
    return (animated?`<style>${css}</style>`:"")+pieces;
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

  const motion = `@keyframes turn{to{transform:rotate(360deg)}}@keyframes edge{0%,64%,78%,100%{opacity:0}65%{opacity:1}69%{opacity:.42}}.rim{opacity:0;animation:edge 3.75s linear infinite;filter:drop-shadow(0 0 2px #917aff)}@media(prefers-reduced-motion:reduce){svg *{animation:none!important}}`;

  function logo() {
    return `<svg xmlns="http://www.w3.org/2000/svg" width="512" height="512" viewBox="-80 -80 160 160" role="img" aria-label="Execute Forge"><title>Execute Forge</title><style>${motion}</style><rect x="-80" y="-80" width="160" height="160" rx="36" fill="#060a1a"/>${mark("ef")}</svg>`;
  }

  function header(theme, count, id, font) {
    const dark = theme === "dark";
    const bg = dark ? "#070d21" : "#ecedff";
    const ink = dark ? "#eef2ff" : "#0c1534";
    const muted = dark ? "#aebfee" : "#383c76";
    const accent = dark ? "#b3a5ed" : "#63579c";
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
          `<rect width="${w}" height="36" rx="13" fill="${dark ? "#282d63" : "#d5d9fa"}"/>` +
            label(w / 2, 24, name, 16, 650, ink, 'text-anchor="middle"'),
        );
        left += w + 10;
        return svg;
      })
      .join("");
    const assembly = group(
      "translate(692 120)",
      `<circle r="101" fill="${dark ? "#0c1534" : "#dadffc"}"/>` +
        dots +
        gear(0, 0, 20, accent) +
        gear(82.52, -59.95, 10, muted, true, 18) +
        gear(-82.52, 59.95, 10, muted, true, 18) +
        '<circle r="50" fill="#070d21"/>' +
        group("scale(.59)", mark(id)),
    );
    return (
      `<svg xmlns="http://www.w3.org/2000/svg" width="840" height="240" viewBox="0 0 840 240" role="img" aria-label="Execute Forge, ${count} modules for Feroku"><title>Execute Forge</title><style>${font}${motion}</style><rect width="840" height="240" rx="34" fill="${bg}"/>` +
      label(38, 45, "I-EXECUTE / MODULES", 15, 700, accent, 'class="mono" letter-spacing="2"') +
      label(34, 107, "Execute Forge", 58, 800, ink, 'letter-spacing="-2"') +
      label(37, 143, "Telegram modules for Feroku", 24, 500, muted) +
      tags +
      assembly +
      "</svg>"
    );
  }

  function link(theme, key, title) {
    const bg = theme === "dark" ? "#242759" : "#dadffc";
    const fg = theme === "dark" ? "#ecedff" : "#242759";
    const icons = {
      feroku: "M8 5 1 12l7 7M16 5l7 7-7 7M14 2l-4 20",
      gallery: "M2 2h8v8H2zM14 2h8v8h-8zM2 14h8v8H2zM14 14h8v8h-8z",
      telegram: "M1 11 23 3l-5 18-8-6 7-7-10 6zM10 15v5l3-3",
    };
    const arrow = key === "gallery" ? "M231 20v16m-7-7 7 7 7-7" : "M225 34l12-12m-12 0h12v12";
    return `<svg xmlns="http://www.w3.org/2000/svg" width="264" height="56" viewBox="0 0 264 56" role="img" aria-label="${title}"><title>${title}</title><rect width="264" height="56" rx="20" fill="${bg}"/><circle cx="31" cy="28" r="20" fill="${fg}" opacity=".085"/><g stroke="${fg}" stroke-width="2" fill="none" stroke-linecap="round" stroke-linejoin="round"><path transform="translate(19 16)" d="${icons[key]}"/><path opacity=".8" d="${arrow}"/></g><text x="64" y="35" font-family="Arial,sans-serif" font-size="20" font-weight="600" fill="${fg}">${title}</text></svg>`;
  }

  return { logo, header, link, mark };
});
