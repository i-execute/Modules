
const vm=require('node:vm'),assert=require('node:assert/strict'),fs=require('node:fs');
const src=fs.readFileSync(0,'utf8');
const lang='en', make=()=>{
  const shape={style:{},removeAttribute(k){delete this[k]},setAttribute(k,v){this[k]=v}};
  const z=()=>Object.assign({},shape,{style:{}});
  const image=z(),link=z(),note=z(),title=z(),btn=z(),share=z(),modal=z();
  let labels=[],marks=[],mode='ok',encodes=0,pics=0;
  Object.assign(modal,{open:false,querySelector:n=>({img:image,a:link,small:note,strong:title,button:btn})[n],
    close(){this.open=false;},showModal(){this.open=true;}});
  function canvas(){pics++;
    const ctx={measureText(t){return {width:String(t).length*20};},
      fillRect(x,y,w,h){marks.push([x,y,w,h,this.fillStyle]);},
      fillText(t,x,y,...a){labels.push([String(t),x,y]);}};
    return {getContext(){return mode==='context'?null:ctx;},toDataURL(){encodes++;if(mode==='throw')throw Error('blocked');
      return mode==='invalid'?'data:,':'data:image/png;base64,fixture';}};
  }
  const doc={fonts:{ready:Promise.resolve()},createElement:()=>canvas()};
  const sandbox={q:k=>k==='#share'?share:modal,document:doc,tr:(r,e)=>e,fmt:n=>String(n)};
  vm.createContext(sandbox);vm.runInContext(src,sandbox);
  return {image,link,note,modal,share,doc,labels,marks,init(d,v){sandbox.postcard(d,v);},
    mode(x){mode=x;}, stats:()=>({encodes,pics}), open:()=>share.onclick()};
};
function data(type){
  const n=type==='feb'?60:31;
  const d={year:2024,start:'2024-01-01',end:type==='feb'?'2024-02-29':'2024-01-31',
    since:'2024-01-01',months:Array(12).fill(0),series:Array.from({length:n},()=>[0,0]),active:1};
  d.series[n-1]=[7,13];d.months[type==='feb'?1:0]=7;
  return d;
}
(async()=>{
  for(const mode of ['context','throw','invalid']){
    const h=make(),d=data('jan');h.mode(mode);h.init(d,{messages:7,active:1});
    await Promise.all([h.open(),h.open()]);assert.equal(h.modal.open,true);assert.match(h.note.textContent,/Could not create/);
    assert.equal(h.link.textContent,'Try again');assert.equal(h.link.href,'#postcard');assert(!h.image.src);
    assert.equal(h.stats().pics,1);
    h.mode('ok');await h.link.onclick({preventDefault(){}});
    assert.match(h.image.src,/^data:image\/png/);assert.equal(h.link.download,'Execute-Forge-2024.png');
    assert.match(h.note.textContent,/touch and hold/);assert.equal(h.link.onclick,null);
    assert.equal(h.stats().pics,2);
  }
  const h=make(),jan=data('jan'),feb=data('feb');
  h.init(jan,{messages:7,active:1});
  await Promise.all([h.open(),h.open(),h.open()]);assert.equal(h.stats().encodes,1);assert.equal(h.stats().pics,1);
  assert(h.labels.some(([l])=>l==='Received'));assert(h.labels.some(([l])=>l==='Max. 13'));
  assert(h.labels.some(([l])=>l==='×'));
  h.init(feb,{messages:7,active:1});assert(!h.modal.open);assert(!h.image.src);assert.equal(h.link.href,undefined);
  await h.open();assert.equal(h.stats().encodes,2);assert(h.labels.some(([l])=>l==='0'));
  for(const variant of ['row-missing','mismatch','invalid-day','nan']){
    const c=make(),d=data('jan');
    if(variant==='row-missing')d.series.pop();
    if(variant==='mismatch')d.months[0]=6;
    if(variant==='invalid-day')d.start='2024-02-30';
    if(variant==='nan')d.series[0][1]=NaN;
    c.init(d,{messages:7,active:1});await c.open();
    assert(!c.labels.some(([s])=>s==='Received'),variant);
  }
  const missing=make(),missingD=data('jan');missingD.months=Array(12).fill(null);missingD.series=[];
  missing.init(missingD,{messages:undefined,active:0});await missing.open();
  assert(missing.labels.some(([l])=>l==='No monthly observations'));
  assert(missing.labels.some(([l])=>l==='N/A'));assert(!missing.labels.some(([l])=>l==='Max. 0'));
  assert(missing.labels.filter(([l])=>l==='×').length===12);
  assert(!missing.marks.some(([x,y,w,h])=>[31,52].includes(w)&&y>780&&y<970&&h>2));
  const waiting=make();let wake;waiting.doc.fonts.ready=new Promise(r=>wake=r);
  waiting.init(jan,{messages:7,active:1});const old=waiting.open();
  waiting.init(feb,{messages:99,active:2});wake();await old;
  assert.equal(waiting.stats().encodes,0);assert(!waiting.modal.open);
  await waiting.open();assert(waiting.image.alt.includes('99'));assert.equal(waiting.stats().encodes,1);
  console.log('PASS: context unavailable/throw/invalid PNG + local retry, duplicate-click and stale-render races, actual daily totals and absence including leap day, explicit invalid and zero states.');
})().catch(err=>{console.error(err);process.exit(1)});
