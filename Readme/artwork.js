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

const faces = {H:"BigShoulders-Bold", I:"InstrumentSans-Bold", O:"Outfit-Bold", D:"DMMono-Regular"};
const css = Object.entries(faces).map(([key,file])=>{
  const data = fs.readFileSync(path.join(__dirname,"fonts",file+".ttf")).toString("base64");
  return `@font-face{font-family:${key};src:url(data:font/ttf;base64,${data})}`;
}).join("") + `@font-face{font-family:G;src:url(data:font/woff2;base64,${font});font-weight:400 800}`;

function artwork(name,index,original) {
  const [icon, description, tone, style] = modules[name];
  const seed = Array.from(name).reduce((a,c)=>(a*31+c.charCodeAt(0))>>>0,0);
  const W="#f4f4ff", L="#c4b8ff", B="#91b6ff", P="#e8b6d2", N="#101635";
  const bg = style===20 ? ["#dce2ff","#ccd9fd","#e4e0ff"][seed%3] :
    style===16 ? [L,"#b9beef","#a5c1f5"][seed%3] :
    ["#111530","#141b3f","#090e24","#171732","#050719",["cloud","frost","lilac"].includes(tone) ? tones[tone][4] : tones[tone][0]][seed%6];
  const ink=style===20?N:W, sub=style===20?"#343a69":"#c7cbe3";
  const accents=[B,L,P,W];
  const group=(x,y,s,body,r=0)=>`<g transform="translate(${x} ${y}) rotate(${r}) scale(${s})">${body}</g>`;
  const box=(x,y,w,h,fill,r=0)=>`<rect x="${x}" y="${y}" width="${w}" height="${h}" rx="${r}" fill="${fill}"/>`;
  const text=(v,x,y,z,f,face,max,space=0)=>`<text x="${x}" y="${y}" font-weight="${face==="G"&&z>48?750:450}" data-max="${max}" font-family="${face}" font-size="${z}" letter-spacing="${space}" fill="${f}">${v}</text>`;
  const logo=(x,y,size)=>group(x,y,size/160,box(-80,-80,160,160,"#060a1a",36)+mark("badge",false));
  const brand=logo(78,66,54)+text("EXECUTE FORGE",121,73,20,ink,"O",315,2);
  const serial=text("EF / "+String(index+1).padStart(2,"0")+"    FEROKU",53,423,20,style===20?sub:L,"D",400,2);
  const shape=fs.readFileSync(path.join(icons,"icons",icon+".svg"),"utf8").match(/<svg[^>]*>([\s\S]*)<\/svg>/)[1];
  const seq=(n,fn)=>Array.from({length:n},(_,i)=>fn(i)).join("");
  const glyph=(x,y,s,c,angle=0)=>group(x,y,s,`<g fill="none" stroke="${c}" stroke-width="2.15" stroke-linecap="round" stroke-linejoin="round" transform="translate(-12 -12)">${shape}</g>`,angle);
  const image=(x,y,w,h)=>`<image href="${original}" x="${x}" y="${y}" width="${w}" height="${h}" preserveAspectRatio="xMidYMid meet"/>`;
  const title=(x,y,max,z=98,face="O")=>text(name,x,y,z,ink,face,max,-3)+text(description,x+4,y+55,32,sub,"G",max);
  const iso=(x,y,h,c,d,e)=>group(x,y,1,`<path d="M0 0l44 23v-${h}l-44 -23Z" fill="${d}"/><path d="M44 23l44 -23v-${h}l-44 23Z" fill="${e}"/><path d="M0 -${h}l44 23 44 -23 -44 -23Z" fill="${c}"/>`);
  let body=box(0,0,960,480,bg);
  if(style===15){
    body+=brand+text(name.toUpperCase(),42,336,224,"#d7dcff","H",520,-3)+text(description,50,415,32,sub,"G",520);
    if(original){
      body+=image(590,75,336,330);
    } else {
      const tilt=seed%2?10:-10;
      body+=group(761,240,1,box(-157,-157,314,314,"#303660",92),tilt);
      body+=group(746,222,1,box(-157,-157,314,314,accents[seed%3],92),tilt);
      body+=glyph(746,222,10.4,"#161a3d",tilt);
    }
  } else if(style===16){
    body+=box(30,30,900,420,"#141634",60)+logo(127,121,99)+text("EXECUTE FORGE",532,102,22,L,"D",343,2);
    body+=title(74,316,original?430:500,108);
    body+=original?image(533,130,353,270):glyph(744,274,11,accents[seed%3]);
  } else if(style===21){
    body+=brand+title(49,214,original?445:690,104)+seq(40,i=>{
      const h=12+Math.abs(Math.round(15*Math.cos(i*.8)+i*2.7+Math.sin(i*.47+seed%9)*26));
      return box(48+i*22,430-h,14,h,[L,B,P][Math.floor(i/14)],7);
    })+(original?image(532,32,378,237):glyph(821,142,7,L));
  } else if(style===22){
    body+=brand+title(47,247,original?436:492,92,"G")+serial;
    const grid=seq(49,i=>box(i%7*48,Math.floor(i/7)*48,40,40,["#383951","#555b90","#bdc2ff",L,P][(i*i+Math.floor(i/3)*7+seed)%5],10));
    body+=original?image(511,77,400,280)+group(517,386,.27,seq(30,i=>box(i*48,0,40,40,accents[(i*3+seed)%4],10))):
      group(573,75,1,grid)+box(644,146,187,187,bg,28)+glyph(738,239,5.7,L);
  } else {
    body+=brand+title(48,254,original?440:460,style===3?96:99,style===3?"I":"O")+serial;
    if(original){
      body+=image(515,55,398,370);
      body+=glyph(433,406,2.4,style===20?"#4a54ac":accents[seed%3]);
    } else if(style===3){
      body+=name==="Statistics"?group(594,345,.98,iso(97,-52,232,W,"#6674cc","#354284")+iso(0,0,124,"#cee5ff","#77a3ec","#455fab")+iso(194,0,168,"#e1ccff","#9681de","#5546a5")+iso(97,52,80,"#fcedff","#dda4cb","#966a9f")):
        seq(22,i=>group(723-i,254-i,1,glyph(0,0,13,i===21?W:i<11?"#5266bc":"#9788df"),-12));
    } else if(style===5){
      body+=glyph(743,254,13.8,"#474a88",-10)+glyph(729,241,13.8,accents[seed%3],-10);
    } else {
      body+=glyph(738,238,14,"#4a54ac");
    }
  }
  return `<svg xmlns="http://www.w3.org/2000/svg" width="1440" height="720" viewBox="0 0 960 480"><style>${css}</style>${body}</svg>`;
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
      await page.setContent('<style>body{margin:0}</style>'+artwork(name,index,original));
      await page.evaluate(async () => {
        await document.fonts.ready;
        const photo=document.querySelector("image");
        for (const label of document.querySelectorAll("text")) {
          const max=Number(label.dataset.max);
          for(let i=0;i<4 && label.getComputedTextLength()>max;i++){
            label.setAttribute("font-size",Number(label.getAttribute("font-size"))*max/label.getComputedTextLength()*.99);
          }
          const b=label.getBBox();
          if(b.x<0||b.y<0||b.x+b.width>960||b.y+b.height>480) throw Error(label.textContent);
          if(photo && b.x<photo.x.baseVal.value+photo.width.baseVal.value && b.x+b.width>photo.x.baseVal.value && b.y<photo.y.baseVal.value+photo.height.baseVal.value && b.y+b.height>photo.y.baseVal.value) throw Error("Overlap "+label.textContent);
        }
        if(photo){
          const image=new Image();
          image.src=photo.href.baseVal;
          await image.decode();
        }
      });
      await page.screenshot({path:path.join(dir,"MetaBanner.jpeg"),type:"jpeg",quality:96});
      console.log(index+1,name);
    }
  } finally {
    await browser.close();
  }
}

render().catch(error=>{console.error(error);process.exitCode=1;});
