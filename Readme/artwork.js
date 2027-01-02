"use strict";

const fs = require("node:fs");
const path = require("node:path");
const { chromium } = require("playwright-core");
const { mark } = require("./forge");
const { font } = require("./build-assets.json");
const modules = require("./artwork.json");
const root = path.resolve(__dirname, "..");
const icons = path.dirname(require.resolve("lucide-static/package.json"));
const catalog = require("./project").scan(root);
const names = catalog.map(m => path.basename(m.file, ".py"));
const palette = require("../Storage/Assets/Pallet.json");
const tones = Object.fromEntries(palette.map(({name,hex}) => [name,hex]));
const metadata = new Map(catalog.map(({file,version}) => {
  const name = path.basename(file, ".py");
  const source = fs.readFileSync(path.join(root,file),"utf8");
  const color = source.match(/^# pallet\s*=\s*(#[a-f0-9]{6})\s*$/im)?.[1].toLowerCase();
  if (!version || !Object.values(tones).includes(color)) throw Error(`Invalid __version__ or # pallet in ${file}`);
  return [name,{version,color}];
}));

const descriptions = JSON.parse(require("node:child_process").execFileSync("python3", ["-c", `
import ast, json, pathlib
docs = {}
for path in pathlib.Path(".").glob("*.py"):
    for cls in ast.parse(path.read_text(encoding="utf8")).body:
        if isinstance(cls, ast.ClassDef) and any(ast.unparse(base) == "loader.Module" for base in cls.bases):
            docs[path.stem] = " ".join((ast.get_docstring(cls) or "").split())
print(json.dumps(docs))
`], { cwd: root, encoding: "utf8" }));

const faces = {H:"BigShoulders-Bold", I:"InstrumentSans-Bold", O:"Outfit-Bold", D:"DMMono-Regular"};
const css = Object.entries(faces).map(([key,file])=>{
  const data = fs.readFileSync(path.join(__dirname,"fonts",file+".ttf")).toString("base64");
  return `@font-face{font-family:${key};src:url(data:font/ttf;base64,${data})}`;
}).join("") + `@font-face{font-family:G;src:url(data:font/woff2;base64,${font});font-weight:400 800}`;

function artwork(name,index,original,ratio) {
  const [icon, fallback, tone, style] = modules[name] || ["box", name, "ink", 5];
  const seed = Array.from(name).reduce((a,c)=>(a*31+c.charCodeAt(0))>>>0,0);
  const W="#f4f4ff", L="#b6abed", B="#87a9ed", P="#d8a9c3", N="#101635";
  const description=descriptions[name] || fallback;
  const long=description.length>68;
  const {color,version}=metadata.get(name) || {color:tones[tone]};
  const inset=style===16 && !long;
  const bg=inset?tones[tone]:color;
  const ink=style===20?N:W, sub=style===20?N:"#eef0ff";
  const accents=[B,L,"#a2c2ed",W];
  const group=(x,y,s,body,r=0)=>`<g transform="translate(${x} ${y}) rotate(${r}) scale(${s})">${body}</g>`;
  const box=(x,y,w,h,fill,r=0)=>`<rect x="${x}" y="${y}" width="${w}" height="${h}" rx="${r}" fill="${fill}"/>`;
  const text=(v,x,y,z,f,face,max,space=0)=>`<text x="${x}" y="${y}" font-weight="${face==="G"&&z>48?750:450}" data-max="${max}" font-family="${face}" font-size="${z}" letter-spacing="${space}" fill="${f}">${v}</text>`;
  const logo=(x,y,size)=>group(x,y,size/160,box(-80,-80,160,160,"#060a1a",36)+mark("badge",false));
  const badge=version?text("v"+version,inset?190:320,inset?128:74,23,ink,"D",116):"";
  const brand=badge+logo(78,66,54)+text("EXECUTE FORGE",121,73,20,ink,"O",315,2);
  const serial=box(51,391,86,44,ink,22)+text(String(index+1).padStart(2,"0"),78,422,24,bg,"D",58,1)+text("FEROKU",156,421,22,ink,"D",200,3);
  const shape=fs.readFileSync(path.join(icons,"icons",icon+".svg"),"utf8").match(/<svg[^>]*>([\s\S]*)<\/svg>/)[1];
  const seq=(n,fn)=>Array.from({length:n},(_,i)=>fn(i)).join("");
  const glyph=(x,y,s,c,angle=0)=>group(x,y,s,`<g fill="none" stroke="${c}" stroke-width="2.15" stroke-linecap="round" stroke-linejoin="round" transform="translate(-12 -12)">${shape}</g>`,angle);
  const image=(x,y,w,h)=>{
    const width=Math.min(w-18,(h-20)*ratio);
    const height=width/ratio;
    const left=x+(w-width)/2, top=y+(h-height)/2;
    const r=Math.min(width,height)*.155;
    const accent=[B,L,P][seed%3];
    const tilt=seed%2?4:-4;
    const mount=group(x+w/2,y+h/2,1,box(-width/2-3,-height/2-3,width+6,height+6,accent,r+4),tilt);
    const mat=box(left-5,top-5,width+10,height+10,style===20?"#32335e":"#c7cded",r+5);
    return mount+mat+`<clipPath id="frame">${box(left,top,width,height,W,r)}</clipPath><image href="${original}" x="${left}" y="${top}" width="${width}" height="${height}" clip-path="url(#frame)"/>`;
  };
  const caption=(x,y,max,lines)=>text(description.replaceAll("&","&amp;").replaceAll("<","&lt;").replaceAll(">","&gt;"),x,y,32,sub,"G",max).replace("<text ",`<text data-lines="${lines}" `);
  const title=(x,y,max,z=98,face="O")=>text(name,x,y,z,ink,face,max,-3)+caption(x+3,y+50,max,3);
  const iso=(x,y,h,c,d,e)=>group(x,y,1,`<path d="M0 0l44 23v-${h}l-44 -23Z" fill="${d}"/><path d="M44 23l44 -23v-${h}l-44 23Z" fill="${e}"/><path d="M0 -${h}l44 23 44 -23 -44 -23Z" fill="${c}"/>`);
  let body=box(0,0,960,480,bg);
  if(name==="Stories" && original){
    body+=brand+text(name,46,203,104,ink,"O",432,-3)+caption(50,263,438,5);
    body+=image(518,42,397,396);
  } else if(long){
    body+=brand+text(style===15?name.toUpperCase():name,46,246,style===15?158:105,ink,style===15?"H":"O",original?480:548,-3);
    body+=caption(51,343,858,3);
    body+=original?image(550,28,360,262):group(751,156,1,box(-125,-125,250,250,style===20?"#a9b8e9":"#2f3561",80)+glyph(0,0,8.5,style===20?N:accents[seed%3]),seed%2?9:-9);
  } else if(style===15){
    body+=brand+text(name.toUpperCase(),42,278,191,"#d7dcff","H",520,-3)+caption(50,329,520,3);
    if(original){
      body+=image(590,75,336,330);
    } else {
      const tilt=seed%2?10:-10;
      body+=group(761,240,1,box(-157,-157,314,314,"#2d3259",92),tilt);
      body+=group(746,222,1,box(-157,-157,314,314,accents[seed%3],92),tilt);
      body+=glyph(746,222,10.4,"#141839",tilt);
    }
  } else if(style===16){
    body+=box(30,30,900,420,color,60)+badge+logo(127,121,99)+text("EXECUTE FORGE",532,102,22,sub,"D",343,2);
    body+=title(74,271,original?430:500,108);
    body+=original?image(533,130,353,270):glyph(750,281,11,"#1b2449")+glyph(744,274,11,accents[seed%3]);
  } else if(style===21){
    body+=brand+title(49,176,original?445:640,104)+seq(40,i=>{
      const h=12+Math.abs(Math.round(15*Math.cos(i*.8)+i*2.7+Math.sin(i*.47+seed%9)*26));
      return box(48+i*22,436-h*.67,14,h*.67,[L,B,P][Math.floor(i/14)],7);
    })+(original?image(532,32,378,237):glyph(821,142,7,L));
  } else if(style===22){
    body+=brand+title(47,222,original?436:492,92,"G")+serial;
    const grid=seq(49,i=>box(i%7*48,Math.floor(i/7)*48,40,40,["#34354b","#4f5586","#b0b4ed",L,P][(i*i+Math.floor(i/3)*7+seed)%5],10));
    body+=original?image(511,77,400,280)+group(517,386,.27,seq(30,i=>box(i*48,0,40,40,accents[(i*3+seed)%4],10))):
      group(573,75,1,grid)+box(644,146,187,187,bg,28)+glyph(738,239,5.7,L);
  } else {
    body+=brand+title(48,222,original?440:460,style===3?96:99,style===3?"I":"O")+serial;
    if(original){
      body+=image(515,55,398,370);
      body+=glyph(433,406,2.4,style===20?N:accents[seed%3]);
    } else if(style===3){
      body+=name==="Statistics"?group(594,345,.98,iso(97,-52,232,W,"#5f6cbe","#313d7b")+iso(0,0,124,"#c0d5ed","#6f98db","#40589f")+iso(194,0,168,"#d1beed","#8c78ce","#4f4199")+iso(97,52,80,"#eadced","#ce99bd","#8c6394")):
        seq(22,i=>group(723-i,254-i,1,glyph(0,0,13,i===21?W:i<11?"#4c5faf":"#8c7ecf"),-12));
    } else if(style===5){
      body+=glyph(743,254,13.8,"#42457e",-10)+glyph(729,241,13.8,accents[seed%3],-10);
    } else {
      body+=group(738,239,1,box(-168,-165,336,330,["#acbbe7","#b4ade3","#a8b5e5"][seed%3],110),-9);
      body+=glyph(738,238,11,N);
    }
  }
  if(original && (long || ![3,5,20].includes(style))){
    body+=glyph(style===16 && !long?419:473,style===16 && !long?121:67,2.4,ink);
  }
  return `<svg xmlns="http://www.w3.org/2000/svg" width="1440" height="720" viewBox="0 0 960 480"><style>${css}</style>${body}</svg>`;
}

async function render() {
  const browser = await chromium.launch({executablePath:process.env.CHROMIUM_PATH});
  try {
    const page = await browser.newPage({viewport:{width:1440,height:720}});
    const targets = process.argv.slice(2);
    if (targets.includes("logo")) {
      await page.setViewportSize({width:512,height:512});
      await page.emulateMedia({reducedMotion:"reduce"});
      await page.setContent('<style>body{margin:0}</style>'+require("./forge").logo());
      await page.screenshot({path:path.join(root,"Storage","Assets","Modules.PNG"),type:"png",omitBackground:true});
      await page.setViewportSize({width:1440,height:720});
    }
    for(const name of targets.length ? targets : names){
      if(name==="logo") continue;
      const index = names.indexOf(name);
      if(index<0 && name!=="Manager") throw Error(name);
      const dir = path.join(root,"Storage",name);
      fs.mkdirSync(dir,{recursive:true});
      const src = path.join(dir,"Origin.jpeg");
      const original = index >= 0 && fs.existsSync(src) ? "data:image/jpeg;base64,"+fs.readFileSync(src).toString("base64") : "";
      const ratio=original ? await page.evaluate(async src=>{
        const img=new Image();
        img.src=src;
        await img.decode();
        return img.naturalWidth/img.naturalHeight;
      },original) : 1;
      await page.setContent('<style>body{margin:0}</style>'+artwork(name,index,original,ratio));
      await page.evaluate(async () => {
        await document.fonts.ready;
        const photo=document.querySelector("image");
        for (const label of document.querySelectorAll("text")) {
          const max=Number(label.dataset.max);
          if(label.dataset.lines){
            const words=label.textContent.split(" ");
            const x=label.getAttribute("x");
            for(let size=32;size>=20;size--){
              label.setAttribute("font-size",size);
              const lines=[];
              let line="";
              for(const word of words){
                const next=line?line+" "+word:word;
                label.textContent=next;
                if(line && label.getComputedTextLength()>max){
                  lines.push(line);
                  line=word;
                } else line=next;
              }
              lines.push(line);
              if(lines.length>Number(label.dataset.lines)) continue;
              label.replaceChildren();
              lines.forEach((value,i)=>{
                const span=document.createElementNS(label.namespaceURI,"tspan");
                span.setAttribute("x",x);
                span.setAttribute("dy",i?size*1.16:0);
                span.textContent=value;
                label.append(span);
              });
              break;
            }
            if(!label.children.length || label.getBBox().width>max+3) throw Error(label.textContent);
          } else for(let i=0;i<4 && label.getComputedTextLength()>max;i++){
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
