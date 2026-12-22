(() => {
  const doc=document, root=doc.documentElement;
  const contents=doc.getElementById('contents'), share=doc.getElementById('share');
  const menu=doc.querySelector('dialog:not(#postcard)'), card=doc.getElementById('postcard');
  if(!menu || !card || !contents || !share)return;
  if(!menu.id)menu.id='atlas-contents-dialog';
  const pairs=[[menu,contents],[card,share]];
  const view=()=>root.dataset.atlasView || 'cover';
  const order=pairs.map(([dlg])=>dlg).filter(dlg=>dlg.open);
  const activeDialog=()=>[...order].reverse().find(dlg=>dlg.open) ||
    doc.activeElement?.closest?.('dialog[open]') || pairs.find(([dlg])=>dlg.open)?.[0];
  const host=window.Telegram?.WebApp;
  let nativeBack=null,owned=false,suspended=false;
  try{
    if(host && host.platform!=='unknown' && host.isVersionAtLeast?.('6.1')){
      const b=host.BackButton;
      if(b && ['onClick','offClick','show','hide'].every(k=>typeof b[k]==='function'))nativeBack=b;
    }
  }catch(_){}
  const goBack=()=>{
    const dlg=activeDialog();
    if(dlg){dlg.close();return;}
    const current=view();
    if(current==='cover')return;
    doc.dispatchEvent(new CustomEvent('atlas:navigate',{detail:{id:current==='atlas'?'cover':'atlas'}}));
  };
  function release(){
    if(!owned || !nativeBack)return;
    owned=false;
    try{nativeBack.offClick(goBack);}catch(_){}
    try{nativeBack.hide();}catch(_){}
  }
  function sync(){
    for(const [dlg,trigger] of pairs)trigger.setAttribute('aria-expanded',String(dlg.open));
    if(!nativeBack || suspended)return;
    const wants=!!activeDialog() || view()!=='cover';
    if(!wants){release();return;}
    try{
      if(!owned && !nativeBack.isVisible){
        owned=true;nativeBack.onClick(goBack);nativeBack.show();
      }
    }catch(_){release();}
  }
  const returns=new Map();
  doc.addEventListener('click',event=>{
    const button=event.target?.closest?.('button');
    if(button!==contents && button!==share)return;
    const active=doc.activeElement;
    const origin=!event.isTrusted && active?.matches('button,a[href]') && !active.closest('dialog')
      ?active:button;
    returns.set(button===contents?menu:card,{origin,id:view()});
  },true);
  for(const [dlg,trigger] of pairs){
    dlg.addEventListener('close',()=>{
      const entry=returns.get(dlg);returns.delete(dlg);
      if(entry?.id===view() && doc.activeElement===doc.body && entry.origin.isConnected &&
         !entry.origin.disabled && entry.origin.getClientRects().length){
        entry.origin.focus({preventScroll:true});
      }
    });
    trigger.setAttribute('aria-haspopup','dialog');
    trigger.setAttribute('aria-controls',dlg.id);
    const heading=dlg.querySelector('form strong');
    if(heading){
      if(!heading.id)heading.id=dlg.id+'-title';
      dlg.setAttribute('aria-labelledby',heading.id);
    }
    const tip=dlg===card && dlg.querySelector('small');
    if(tip){if(!tip.id)tip.id=dlg.id+'-help';dlg.setAttribute('aria-describedby',tip.id);}
    const nav=dlg.querySelector('nav');
    if(nav && heading)nav.setAttribute('aria-labelledby',heading.id);
  }
  const obs=new MutationObserver(records=>{
    for(const {target:dlg} of records){
      const i=order.indexOf(dlg);if(i!==-1)order.splice(i,1);
      if(dlg.open)order.push(dlg);
    }
    sync();
  });
  for(const [dlg] of pairs)obs.observe(dlg,{attributes:true,attributeFilter:['open']});
  doc.addEventListener('atlas:view',sync);
  window.addEventListener('pagehide',()=>{suspended=true;release()});
  window.addEventListener('pageshow',()=>{suspended=false;sync()});
  sync();
})()