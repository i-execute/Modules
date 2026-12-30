"use strict";

const fs = require("node:fs");
const path = require("node:path");
const { chromium } = require("playwright-core");
const { mark } = require("./forge");
const { font } = require("./build-assets.json");
const modules = require("./artwork.json");
const root = path.resolve(__dirname, "..");
const icons = path.dirname(require.resolve("lucide-static/package.json"));
const names = fs.readFileSync(path.join(root, "full.txt"), "utf8").trim().split(/\s+/);

const tones = {
  midnight: ["#000005", "#070c1a", "#151f49", "#4656a3", "#94a8de"],
  frost:    ["#dee4fe", "#d0daf7", "#9bb9e0", "#6482c7", "#233d72"],
  violet:   ["#06061a", "#20204b", "#41427e", "#7679bc", "#d7dcfa"],
  cobalt:   ["#00021f", "#0c1a52", "#112861", "#5366b6", "#9bb9e0"],
  smoke:    ["#090f1c", "#10142f", "#1e264c", "#454e84", "#bac4ea"],
  lilac:    ["#d7dcfa", "#b0b6de", "#7679bc", "#565698", "#323268"],
  ocean:    ["#070c22", "#0c1735", "#233d72", "#7a98d4", "#c1cff2"],
  iris:     ["#0c0f27", "#323268", "#565698", "#7e8cca", "#dee4fe"],
  ink:      ["#000000", "#02020d", "#081432", "#182b62", "#6482c7"],
  cloud:    ["#c1cff2", "#94a8de", "#6482c7", "#334178", "#0c1c51"]
};

function palette(name, tone) {
  const anchors = tones[tone];
  const light = ["frost","lilac","cloud"].includes(tone);
  const seed = Array.from(name).reduce((a,c)=>(a*31+c.charCodeAt(0))>>>0,0);
  const mix = (a,b,f) => "#" + [1,3,5].map(i=>{
    const v = color => parseInt(color.slice(i,i+2),16);
    return Math.round(v(a)*(1-f)+v(b)*f).toString(16).padStart(2,"0");
  }).join("");
  const blend = .03 + (seed%101)/350;
  const [base,shade,mid,high,accent] = anchors.map((c,i)=>mix(c,anchors[Math.min(i+1,4)],blend));
  return {base,shade,mid,high,accent,light,
    title:light?"#080f25":"#f3f5ff", sub:light?"#181a3c":mix(accent,"#dee4fe",.5),
    shine:mix(high,"#dee4fe",.58), edge:light?"#151f49":mix(mid,high,.5),
    radius:57+seed%26, focus:33+(seed>>>8)%35};
}

function glyph(icon, x, y, scale, colors) {
  const shape = fs.readFileSync(path.join(icons, "icons", icon + ".svg"), "utf8").match(/<svg[^>]*>([\s\S]*)<\/svg>/)[1];
  const layers = Array.from({length: 10}, (_,i) =>
    `<use href="#object" transform="translate(${-.036*(10-i)} ${.068*(10-i)})" stroke="hsl(232 45% ${20+i*3}%)" stroke-width="2.25"/>`
  ).join("");
  return `<g transform="translate(${x} ${y}) rotate(-11) scale(${scale}) translate(-12 -12)" fill="none" stroke-linecap="round" stroke-linejoin="round">
    <defs><g id="object">${shape}</g></defs>
    <use href="#object" stroke="${colors.shine}" stroke-width="3" opacity=".58" filter="url(#glow)"/>
    ${layers}
    <use href="#object" stroke="url(#rim)" stroke-width="2.25"/>
    <use href="#object" stroke="url(#ice)" stroke-width="1.73"/>
    <use href="#object" stroke="#f8f6ff" stroke-width=".08" transform="translate(.1 -.7)" opacity=".6"/>
  </g>`;
}

function artwork(name, index, state, original) {
  const [icon, description, tone] = modules[name];
  const colors = palette(name, tone);
  const status = ["", "Module loaded", "Module reloaded"][state];
  const size = [1440,960,960][state];
  const serial = index < 0 ? "00" : String(index+1).padStart(2,"0");
  const phase = (index*137)%360;
  const lines = Array.from({length: 28},(_,i) =>
    `<path d="M-50 ${416+i*3} C${410+index} ${510-i*2} 520 ${136+i*7} 1030 ${-40+i*3}" fill="none" stroke="url(#thread)" stroke-width=".65"/>`
  ).join("");
  const picture = original ? `
    <g transform="translate(722 228) rotate(-8)">
      <rect x="-179" y="-107" width="358" height="214" rx="19" fill="#141d41" stroke="url(#metal)" stroke-width="3"/>
      <image href="${original}" x="-172" y="-100" width="344" height="200" preserveAspectRatio="xMidYMid meet" clip-path="url(#photo)"/>
    </g>
    <circle cx="595" cy="324" r="63" fill="#0b122d" stroke="url(#metal)" stroke-width="2"/>
    ${glyph(icon,595,324,3.8,colors)}` : glyph(icon,722,229,11.3,colors);
  return `<svg xmlns="http://www.w3.org/2000/svg" width="${size}" height="${size/2}" viewBox="0 0 960 480">
  <style>@font-face{font-family:Forge;src:url(data:font/woff2;base64,${font});font-weight:400 800}text{font-family:Forge,sans-serif}.mono{font-family:monospace}</style>
  <defs>
    <radialGradient id="sky" cx="76%" cy="${colors.focus}%" r="${colors.radius}%"><stop stop-color="${colors.high}"/><stop offset=".31" stop-color="${colors.mid}"/><stop offset=".65" stop-color="${colors.shade}"/><stop offset="1" stop-color="${colors.base}"/></radialGradient>
    <linearGradient id="pearl" x2=".49" y2="1"><stop stop-color="#f6f7ff"/><stop offset=".34" stop-color="${colors.shine}"/><stop offset=".66" stop-color="${colors.shine}"/><stop offset="1" stop-color="${colors.high}"/></linearGradient>
    <linearGradient id="metal" x2=".8" y2="1"><stop stop-color="${colors.high}"/><stop offset=".29" stop-color="#fbfaff"/><stop offset=".46" stop-color="${colors.edge}"/><stop offset=".7" stop-color="#e2deff"/><stop offset="1" stop-color="${colors.edge}"/></linearGradient>
    <linearGradient id="rim" href="#metal" gradientUnits="userSpaceOnUse" x2="18" y2="24"/>
    <linearGradient id="ice" href="#pearl" gradientUnits="userSpaceOnUse" x2="12" y2="24"/>
    <linearGradient id="thread"><stop stop-color="#505d9a" stop-opacity="0"/><stop offset=".45" stop-color="${colors.accent}" stop-opacity=".16"/><stop offset="1" stop-color="${colors.accent}" stop-opacity=".48"/></linearGradient>
    <filter id="glow" x="-60%" y="-60%" width="220%" height="220%"><feGaussianBlur stdDeviation="1.2"/></filter>
    <clipPath id="photo"><rect x="-172" y="-100" width="344" height="200" rx="13"/></clipPath>
  </defs>
  <rect width="960" height="480" fill="url(#sky)"/>
  ${lines}
  <g transform="translate(722 232) rotate(${phase})" fill="none">
    <circle r="193" stroke="${colors.accent}" stroke-opacity=".22"/>
    <circle r="204" stroke="${colors.accent}" stroke-width="5" stroke-dasharray="1 9" opacity=".39"/>
    <circle r="193" stroke="url(#pearl)" stroke-width="2" stroke-dasharray="79 527"/>
    <circle cx="193" r="4" fill="#e1e6ff"/>
    <circle cx="-193" r="4" fill="#e1e6ff"/>
  </g>
  ${picture}
  ${colors.light ? '<rect x="34" y="31" width="74" height="74" rx="22" fill="#080f25"/>' : ""}
  <g transform="translate(71 68) scale(.5)">${mark("badge",false)}</g>
  <text x="121" y="75" font-size="19" font-weight="750" letter-spacing="3.2" fill="${colors.title}">EXECUTE FORGE</text>
  <text id="name" x="42" y="251" font-size="85" font-weight="800" letter-spacing="-2.6" fill="${colors.title}">${name}</text>
  <text x="47" y="305" font-size="28" font-weight="500" fill="${colors.sub}">${description}</text>
  <g transform="translate(48 418)">
    <text class="mono" font-size="16" letter-spacing="2" fill="${colors.sub}">EF / ${serial}</text>
    <path d="M108 -5H173" stroke="${colors.accent}" stroke-width="3" stroke-dasharray="${state===2?'7 5':'none'}"/>
    <text x="194" class="mono" font-size="16" letter-spacing="2" fill="${colors.sub}">${status.toUpperCase() || "FEROKU"}</text>
  </g>
  </svg>`;
}

async function render() {
  const browser = await chromium.launch({executablePath:process.env.CHROMIUM_PATH});
  try {
    const page = await browser.newPage({viewport:{width:1440,height:720}});
    const targets = process.argv.slice(2);
    if (!targets.length || targets.includes("logo")) {
      await page.setViewportSize({width:512,height:512});
      await page.emulateMedia({reducedMotion:"reduce"});
      await page.setContent('<style>body{margin:0}</style>'+require("./forge").logo());
      await page.screenshot({path:path.join(root,"Storage","Modules.PNG"),type:"png",omitBackground:true});
      await page.setViewportSize({width:1440,height:720});
    }
    for(const name of targets.length ? targets : [...new Set([...names, "Manager"])]){
      if(name==="logo") continue;
      const index = names.indexOf(name);
      if((index<0 && name!=="Manager") || !Object.hasOwn(modules,name)) throw Error(name);
      const dir = path.join(root,"Storage",name);
      const src = path.join(dir,"Origin.jpeg");
      const original = index >= 0 && fs.existsSync(src) ? "data:image/jpeg;base64,"+fs.readFileSync(src).toString("base64") : "";
      for(const [state,kind] of ["MetaBanner","Greetings","Reloading"].entries()){
        if(index<0 && state) break;
        const svg = artwork(name,index,state,original);
        await page.setContent('<style>body{margin:0}</style>'+svg);
        await page.evaluate(async () => {
          await document.fonts.ready;
          const name=document.querySelector("#name");
          const ratio=465/name.getComputedTextLength();
          if(ratio<1) name.setAttribute("font-size",85*ratio);
          const photo=document.querySelector("image");
          if(photo){
            const image=new Image();
            image.src=photo.href.baseVal;
            await image.decode();
          }
        });
        const width=state?960:1440;
        await page.screenshot({path:path.join(dir,kind+".jpeg"),type:"jpeg",quality:95,clip:{x:0,y:0,width,height:width/2}});
      }
      console.log(index+1,name);
    }
  } finally {
    await browser.close();
  }
}

render().catch(error=>{console.error(error);process.exitCode=1;});
