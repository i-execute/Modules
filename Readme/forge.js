(function (root, factory) {
  if (typeof module === "object" && module.exports) module.exports = factory();
  else root.Forge = factory();
})(typeof self !== "undefined" ? self : this, function () {
  "use strict";

  const group = (t, content) => `<g transform="${t}">${content}</g>`;
  function mark(id, animated = true, steps = 40) {
    const samples = animated ? Array.from({length: steps+1}, (_,i) => i/steps) : [0];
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
        if(animated) css+=`@keyframes ${name}{${transforms.map((v,k)=>`${k*100/steps}%{transform:matrix(${v})}`).join("")}}`;
        const outline=i===3 ? "M20 17.8V35.2 M20 52.8V88H0V0H20.2" : `M-.25 0H${w}V${h}H-.25`;
        const glow=animated && j===2 ? `<path class="rim" d="${outline}" stroke="#edeaff" fill="none" stroke-width="1.7"/>`:"";
        return `<g transform="matrix(${transforms[0]})" ${animated?`style="animation:${name} 3.75s linear infinite"`:""}><rect width="${width}" height="${height}" fill="${color}" stroke="${color}" stroke-width=".28"/>${glow}</g>`;
      }).join("");
    }).join("");
    return (animated?`<style>${css}</style>`:"")+pieces;
  }

  const motion = `@keyframes turn{to{transform:rotate(360deg)}}@keyframes edge{0%,64%,78%,100%{opacity:0}65%{opacity:1}69%{opacity:.42}}.rim{opacity:0;animation:edge 3.75s linear infinite;filter:drop-shadow(0 0 2px #917aff)}@media(prefers-reduced-motion:reduce){svg *{animation:none!important}}`;

  function logo(steps = 40) {
    return `<svg xmlns="http://www.w3.org/2000/svg" width="512" height="512" viewBox="-80 -80 160 160" role="img" aria-label="Execute Forge"><title>Execute Forge</title><style>${motion}</style><rect x="-80" y="-80" width="160" height="160" rx="36" fill="#060a1a"/>${mark("ef",true,steps)}</svg>`;
  }

  function link(theme, key, title) {
    const dark = theme === "dark";
    const colors = {
      feroku: ["#363377", "#adaaf1"],
      gallery: ["#583b76", "#d0afe3"],
      telegram: ["#27486d", "#9fc7e8"],
      stars: ["#443168", "#bfa9e4"]
    };
    const bg = colors[key][dark ? 0 : 1];
    const fg = dark ? "#faf9ff" : "#24295b";
    const accent = dark ? "#e6e2ff" : "#493e9c";
    const border = dark ? "#585f99" : "#909cd5";
    const icons = {
      feroku: "M8 5 1 12l7 7M16 5l7 7-7 7M14 2l-4 20",
      gallery: "M2 2h8v8H2zM14 2h8v8h-8zM2 14h8v8H2zM14 14h8v8h-8z",
      stars: "M12 1.5l3.3 6.8 7.5 1-5.4 5.3 1.3 7.5-6.7-3.6-6.7 3.6 1.3-7.5-5.4-5.3 7.5-1z",
      telegram: "M1 11 23 3l-5 18-8-6 7-7-10 6zM10 15v5l3-3",
    };
    const arrow = key === "gallery" ? "M231 20v16m-7-7 7 7 7-7" : "M225 34l12-12m-12 0h12v12";
    const label = key==="stars" ? "GitHub stars" : title;
    const count = key==="stars" ? title.split(" · ")[1] : null;
    const end = key==="stars" ? (count ? `<text x="238" y="35" text-anchor="end" fill="${accent}" font-weight="700">${count}</text>` : "") : `<path d="${arrow}" fill="none" stroke="${fg}" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" opacity=".75"/>`;
    return `<svg xmlns="http://www.w3.org/2000/svg" width="264" height="56" viewBox="0 0 264 56" role="img" aria-label="${title}" font-family="Arial,sans-serif" font-size="19" font-weight="600"><title>${title}</title>
      <rect x=".5" y=".5" width="263" height="55" rx="18" fill="${bg}" stroke="${border}"/>
      <circle cx="30" cy="28" r="18" fill="${accent}" opacity=".10"/>
      <path transform="translate(18 16)" d="${icons[key]}" fill="none" stroke="${fg}" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"/>
      <text x="59" y="34" fill="${fg}">${label}</text>
      ${end}
    </svg>`;
  }

  return { logo, link, mark };
});
