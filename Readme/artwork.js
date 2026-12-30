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
  midnight: ["#020209","#0c0e21","#1e2756","#455294","#98b1df"],
  frost:    ["#dae0fc","#c9d5f5","#98b1df","#617ac0","#24376d"],
  violet:   ["#141634","#34366f","#585ba3","#7a83c3","#dae0fc"],
  cobalt:   ["#000215","#0c1a47","#10275f","#617ac0","#98b1df"],
  smoke:    ["#081127","#141634","#34366f","#7a83c3","#b5bde4"],
  lilac:    ["#dae0fc","#b5bde4","#7a83c3","#585ba3","#34366f"],
  ocean:    ["#070c21","#10275f","#24376d","#839cd6","#c9d5f5"],
  iris:     ["#1a204b","#3b427b","#5c66b6","#98b1df","#dae0fc"],
  ink:      ["#000002","#050512","#081127","#1f2c61","#839cd6"],
  cloud:    ["#c9d5f5","#98b1df","#839cd6","#455294","#0c1a47"]
};

function artwork(name, index, state, original) {
  const [icon, description, tone] = modules[name];
  const colors = tones[tone];
  const light = ["frost","lilac","cloud"].includes(tone);
  const seed = Array.from(name).reduce((a,c)=>(a*31+c.charCodeAt(0))>>>0,0);
  const mix = (a,b,f) => "#" + [1,3,5].map(i=>{
    const v = color => parseInt(color.slice(i,i+2),16);
    return Math.round(v(a)*(1-f)+v(b)*f).toString(16).padStart(2,"0");
  }).join("");
  const surface = mix(colors[0],colors[2],.06+.55*(seed%101)/100);
  const ink = light ? "#081127" : "#eef1ff";
  const sub = light ? "#1a204b" : mix(colors[4],"#dae0fc",.64);
  const fill = mix(surface,light?"#34366f":"#b5bde4",.23);
  const primary = light ? "#24376d" : "#c9d5f5";
  const size = [1440,960,960][state];
  const status = ["Feroku","Module loaded","Module reloaded"][state];
  const shape = fs.readFileSync(path.join(icons,"icons",icon+".svg"),"utf8").match(/<svg[^>]*>([\s\S]*)<\/svg>/)[1];
  const badge = ['<rect x="-56" y="-56" width="112" height="112" rx="35"/>','<circle r="58"/>','<rect x="-50" y="-50" width="100" height="100" rx="32" transform="rotate(45)"/>','<path d="M-58 0Q-58-55 0-55H56V0Q56 55 0 55H-58Z"/>'][index%4] || '<circle r="58"/>';
  const symbol = `<g transform="translate(${original?110:742} ${original?110:234}) scale(${original?1:2.55})">
    <g fill="${fill}">${badge}</g>
    <g transform="translate(-34 -34) scale(2.8333)" fill="none" stroke="${primary}" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round">${shape}</g>
  </g>`;
  const photo = original ? `<image href="${original}" x="511" y="52" width="403" height="376" preserveAspectRatio="xMidYMid meet"/>` : "";
  const brand = `<g transform="translate(54 398)">
    <g transform="translate(24 0) scale(.43)">${mark("badge",false)}</g>
    <text x="64" y="9" font-size="26" font-weight="700" fill="${sub}">Execute Forge</text>
  </g>`;
  return `<svg xmlns="http://www.w3.org/2000/svg" width="${size}" height="${size/2}" viewBox="0 0 960 480">
  <style>@font-face{font-family:Forge;src:url(data:font/woff2;base64,${font});font-weight:400 800}text{font-family:Forge,sans-serif}</style>
  <rect width="960" height="480" fill="${surface}"/>
  ${symbol}
  ${brand}
  <text id="name" x="51" y="256" font-size="80" font-weight="750" letter-spacing="-2" fill="${ink}">${name}</text>
  <text id="desc" x="54" y="309" font-size="35" font-weight="500" fill="${sub}">${description}</text>
  <g transform="translate(${original?196:54} 79)">
    <rect width="${[146,235,260][state]}" height="62" rx="21" fill="${fill}"/>
    <text x="${[73,117.5,130][state]}" y="41" text-anchor="middle" font-size="27" font-weight="650" fill="${ink}">${status}</text>
  </g>
  ${photo}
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
          const photo=document.querySelector("image");
          for (const label of document.querySelectorAll("#name,#desc")) {
            const ratio=(photo?431:503)/label.getComputedTextLength();
            if(ratio<1) label.setAttribute("font-size",Number(label.getAttribute("font-size"))*ratio);
          }
          if(photo){
            const image=new Image();
            image.src=photo.href.baseVal;
            await image.decode();
          }
        });
        const width=state?960:1440;
        await page.screenshot({path:path.join(dir,kind+".jpeg"),type:"jpeg",quality:96,clip:{x:0,y:0,width,height:width/2}});
      }
      console.log(index+1,name);
    }
  } finally {
    await browser.close();
  }
}

render().catch(error=>{console.error(error);process.exitCode=1;});
