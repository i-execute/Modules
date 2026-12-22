function winter(canvas, toggle, card=false) {
  let x, g; const still = document.createElement('canvas')
  try { x=canvas.getContext('2d'); g=still.getContext('2d') } catch (_) {}
  if(!x || !g || typeof ResizeObserver !== 'function' || typeof IntersectionObserver !== 'function') { if(toggle){toggle.disabled=true;toggle.hidden=true}return }
  const reduce = matchMedia('(prefers-reduced-motion: reduce)')
  let w, h, flakes, frame, last = 0, visible = true, snow = !reduce.matches
  let seed, wish
  function rnd() {
    seed = seed * 16807 % 2147483647
    return seed / 2147483647
  }
  function dot(ctx, a, b, r, color) {
    ctx.fillStyle = color
    ctx.beginPath()
    ctx.arc(a, b, r, 0, Math.PI * 2)
    ctx.fill()
  }
  function path(points, color) {
    g.beginPath()
    for (const [a,b] of points) g.lineTo(a,b)
    g.closePath()
    g.fillStyle = color
    g.fill()
  }
  function fir(a, b, size, color, frost) {
    const lean = (rnd()-.5)*size*.047
    const width = .13+rnd()*.058
    const tall = size>90
    const tiers = tall ? 38 : 14
    path([[a+lean,b-size],[a-size*.011,b],[a+size*.011,b]],color)
    for(let i=tiers;i>0;i--){
      const t=i/tiers
      for(const sign of [-1,1]){
        const mid=a+lean*(1-t), y=b-size*(1-.89*t+rnd()*.019)
        const span=sign*size*width*t**.8*(.52+rnd()*.61)
        const fall=Math.abs(span)*(.18+rnd()*.55)
        const count=tall?Math.ceil(7+t*16):6
        const ridge=[], lower=[], snowline=[]
        for(let j=0;j<=count;j++){
          const f=j/count
          const px=mid+span*f
          const py=y+fall*(1-(1-f)**2)
          const depth=size*(.013+.033*t)*(1-f*.77)
          ridge.push([px,py-depth*rnd()*.46])
          snowline.push([px,py+depth*(.1+.36*rnd())])
          lower.push([px+span*.045,py+depth*(.55+1.5*rnd())],[px,py+depth*.39])
        }
        path([...ridge,...lower.reverse()],color)
        if(frost&&rnd()>.28){
          g.globalAlpha=(sign===Math.sign(w/2-a) ? .95 : .46)*(.3+.7*rnd())
          path([...ridge,...snowline.reverse()],frost)
          g.globalAlpha=1
        }
      }
    }
  }
  function star(ctx,a,b,r){
    const glow=ctx.createRadialGradient(a,b,0,a,b,r*2)
    glow.addColorStop(0,'#ffffff88')
    glow.addColorStop(.28,'#ffffff23')
    glow.addColorStop(1,'#ffffff00')
    dot(ctx,a,b,r*2,glow)
    ctx.fillStyle='#fff'
    ctx.beginPath()
    for(let i=0;i<8;i++){
      const len=i%2?r*.092:r*1.28
      ctx.lineTo(a+Math.cos(i*Math.PI/4)*len*.72,b+Math.sin(i*Math.PI/4)*len)
    }
    ctx.fill()
  }
  function shootingStar(ctx,a,b,progress){
    const len=Math.min(w*.28,125), dx=len*progress, dy=dx*.47
    const px=a-dx, py=b+dy
    const tail=ctx.createLinearGradient(px,py,px+len,py-len*.47)
    tail.addColorStop(0,'#ffffff')
    tail.addColorStop(.24,'#ffffff88')
    tail.addColorStop(1,'#ffffff00')
    ctx.save()
    ctx.globalAlpha=Math.sin(Math.PI*progress)
    ctx.fillStyle=tail
    ctx.beginPath()
    ctx.moveTo(px-.4,py-.8)
    ctx.lineTo(px+len,py-len*.47)
    ctx.lineTo(px+.4,py+.8)
    ctx.fill()
    star(ctx,px,py,5)
    ctx.restore()
  }
  function magic(time){
    const t=time/1000
    const phase=card ? .52 : ((t+1.05)%13)/2.1
    if(phase<1)shootingStar(x,w*.84,h*(card ? .09 : .124),phase)
    if(wish){
      const p=(time-wish.start)/1500
      if(p>=1)wish=null
      else if(p>=0)shootingStar(x,wish.a,wish.b,p)
    }
    for(let i=0;i<9;i++){
      const glow=Math.max(0,Math.sin(t*1.6+i*2.7))**5
      const a=w*.69+Math.sin(i*15+t*.54)*w*.034
      x.globalAlpha=glow*.84
      star(x,a,h*(.689+i*.011),2+i*.27)
    }
    x.globalAlpha=1
  }
  function veil(){
    const glow=g.createLinearGradient(0,.12*h,0,.52*h)
    glow.addColorStop(0,'#eef5ff00')
    glow.addColorStop(.8,'#eef5ffcc')
    glow.addColorStop(1,'#eef5ff00')
    g.fillStyle=glow
    for(let layer=0;layer<2;layer++){
      for(let i=-1;i<w+100;i++){
        const t=i/w
        const base=h*(.416+layer*.024+.047*Math.sin(t*7-1.6)+.012*Math.cos(t*18))
        const size=h*(.13+.045*Math.cos(23*t)+rnd()*.035)
        g.globalAlpha=(.07+rnd()*.08)*(.6+.4*Math.cos(10*t))*(layer ? .5 : 1)
        g.beginPath()
        g.moveTo(i,base)
        g.lineTo(i+1.2,base)
        g.lineTo(i-size*.48,base-size)
        g.fill()
      }
    }
    g.globalAlpha=1
  }
  function draw() {
    seed = 4098
    w = card ? 432 : canvas.clientWidth
    h = card ? 768 : canvas.clientHeight
    if(!w||!h){cancelAnimationFrame(frame);return}
    const scale = card ? 2.5 : Math.min(2.5, devicePixelRatio)
    canvas.width = still.width = w*scale
    canvas.height = still.height = h*scale
    g.scale(scale,scale)
    x.scale(scale,scale)
    const m = w*.69, y = h*.445, radius = Math.min(w*.068,h*.038)
    const sky = g.createLinearGradient(0,0,0,h)
    for (const [stop,color] of [[0,'#050607'],[.32,'#16191c'],[.59,'#979da1'],[.75,'#1d2022'],[1,'#08090a']]) sky.addColorStop(stop,color)
    g.fillStyle=sky
    g.fillRect(0,0,w,h)
    for (let i=0;i<420;i++) {
      const a=rnd()*w, b=rnd()*h*.56, r=rnd()
      dot(g,a,b,r*.9,'rgba(255,255,255,'+(.08+rnd()*.65)+')')
      if (i%43===0) {
        g.fillStyle='#ffffff88'
        g.fillRect(a-.35,b-4,.7,8)
        g.fillRect(a-3,b-.35,6,.7)
      }
    }
    veil()
    for(const [a,b,r] of [[.13,.29,5],[.86,.19,4],[.27,.45,6],[.51,.115,3],[.89,.38,5]])star(g,w*a,h*b,r)
    const glow = g.createRadialGradient(m,y,radius*.7,m,y,radius*6)
    glow.addColorStop(0,'#ffffffdd')
    glow.addColorStop(.15,'#ffffff44')
    glow.addColorStop(1,'#ffffff00')
    dot(g,m,y,radius*6,glow)
    dot(g,m,y,radius,'#fcfcfa')
    g.save()
    g.clip()
    for(let i=0;i<170;i++) dot(g,m+(rnd()-.5)*radius*2,y+(rnd()-.5)*radius*2,rnd()*radius*.17,'#171c2209')
    g.restore()
    const bank = h*.675
    for(let layer=0;layer<5;layer++) {
      const ridge = []
      const colors=['#83888c','#656b70','#454b50','#2b3034','#111519']
      const height = a => h*(.53+.034*layer+.023*Math.sin(7*a/w+layer*2)+.012*Math.cos(17*a/w+layer)) - Math.abs(a/w-.55)*h*.07
      for(let a=0;a<w+3;a+=2) ridge.push([a,height(a)-rnd()*4])
      path([...ridge,[w,bank],[0,bank]],colors[layer])
      for(const [a,b] of ridge) {
        const len = (1+rnd()*2)*(layer+1)*1.7
        path([[a-2,b+6],[a,b-len],[a+2,b+6]],colors[layer])
      }
      const haze=g.createLinearGradient(0,bank-h*.17+layer*11,0,bank)
      haze.addColorStop(0,'#eeeeee00')
      haze.addColorStop(1,'#eeeeee88')
      g.fillStyle=haze
      g.fillRect(0,bank-h*.22,w,h*.22)
    }
    g.save()
    g.globalAlpha=.5
    g.translate(0,bank*2)
    g.scale(1,-1)
    g.drawImage(still,0,0,still.width,bank*scale,0,0,w,bank)
    g.restore()
    const lake=g.createLinearGradient(0,bank,0,h*.84)
    lake.addColorStop(0,'#43494f55')
    lake.addColorStop(1,'#08090aff')
    g.fillStyle=lake
    g.fillRect(0,bank,w,h-bank)
    for(let i=0;i<2400;i++){
      const depth=rnd(), a=rnd()*w, b=bank+depth*h*.16
      g.fillStyle=rnd()<.5?'#ffffff0d':'#03050722'
      g.fillRect(a,b,1+rnd()*depth*18,.35+depth*.7)
    }
    for(let i=0;i<540;i++){
      const d=rnd(), spread=radius*(.54+d*.84)
      const width=(1+rnd()*12)*(1-d*.4)
      g.globalAlpha=(1-d)*rnd()*.75
      g.fillStyle='#fff'
      g.fillRect(m+(rnd()-rnd())*spread-width/2,bank+1+d*h*.145,width,.3+rnd()*.82)
    }
    g.globalAlpha=1
    for (const side of [0,1]) {
      const coast = []
      for(let i=0;i<=70;i++){
        const f=i/70
        const a=w*(side?1-f*.2:f*.535)
        const b=bank+4-(1-f)*(14+Math.cos(f*9)*6)+rnd()*.9
        coast.push([a,b])
        if(rnd()<.7)fir(a,b,(1-f)**.7*(24+rnd()*55)+7,'#171a1d','#b7bdc2')
      }
      const edge=coast.map(([a,b],i)=>[a,b+(1-i/70)*(23+Math.sin(i*.27)*6)])
      path([...coast,...edge.reverse()],'#bfc4c8')
      path([...edge,[side*w,bank+48]],'#101317')
    }
    const cx=w*.295, cy=bank-6, u=Math.min(w/395,h/730)
    g.save()
    g.translate(cx,cy)
    g.scale(u,u)
    g.fillStyle='#101113'
    g.fillRect(-28,-20,56,24)
    g.fillStyle='#22262b'
    for(let i=0;i<7;i++)g.fillRect(-28,-18+i*3,56,1)
    g.fillStyle='#101113'
    g.fillRect(13,-35,5,14)
    path([[-35,-16],[-13,-39],[18,-39],[35,-16]],'#d5d8d9')
    path([[-31,-16],[-13,-36],[5,-16]],'#121416')
    for(let i=0;i<28;i++){
      const drift=Math.sin(i/9)*3+i*.19
      dot(g,15+drift+rnd()*3,-37-i*1.3,1+i*.36,'rgba(238,238,238,'+(.085*(1-i/28))+')')
    }
    g.fillStyle='#fff'
    g.shadowColor='#fff'
    g.shadowBlur=10
    for(const a of [-20,-14,9,15])g.fillRect(a,-13,4,8)
    g.shadowBlur=0
    g.fillStyle='#101113'
    g.fillRect(-21,-10,12,1)
    g.fillRect(8,-10,12,1)
    g.restore()
    for(let i=0;i<56;i++){
      const f=rnd(), a=w*(.221+.3*f)
      g.fillStyle='#15191bbc'
      g.fillRect(a,bank+6+9*(1-f)+rnd()*8*(1-f),rnd()*6+.6,.75)
    }
    for(const [a,b,size] of [[.159,.733,.185],[.874,.749,.218],[.104,.744,.273],[.954,.739,.333],[.008,.759,.375],[1.028,.77,.41]]){
      fir(w*a,h*b,Math.min(w*.81,h*size),'#090c0f','#a6afb7')
    }
    for(let k=0;k<3;k++){
      const hill=[]
      for(let a=0;a<=w+2;a+=2){
        const f=a/w
        hill.push([a,h*(.807+k*.021+.024*Math.sin(f*6+k*2)-.164*Math.abs(f-.52)**1.3)+rnd()*.48])
      }
      path([...hill,[w,h],[0,h]],['#646971','#282d32','#0e1013'][k])
    }
    const shade=g.createLinearGradient(0,h*.72,0,h*.89)
    shade.addColorStop(0,'#08090a00')
    shade.addColorStop(1,'#08090a')
    g.fillStyle=shade
    g.fillRect(0,h*.72,w,h*.28)
    flakes=Array.from({length:135},()=>[rnd()*w,rnd()*h,.3+rnd()**3*1.6])
    start()
  }
  function paint(time) {
    if(snow && visible && !document.hidden) frame=requestAnimationFrame(paint)
    if(time && time-last<33)return
    last=time
    x.drawImage(still,0,0,w,h)
    if(snow || card)magic(time)
    if (snow) for(const [a,b,r] of flakes){
      const y=(b+time*r/70)%h
      dot(x,a+Math.cos(b+time/2400)*9,y,r,'rgba(255,255,255,'+(.65*Math.sin(Math.PI*y/h))+')')
    }
  }
  function start(){
    cancelAnimationFrame(frame)
    if (!card) toggle.setAttribute('aria-pressed',String(snow))
    if(w && h)paint(0)
  }
  if (card) {visible=false;draw();return}
  canvas.addEventListener('click',event=>{
    if(!snow || event.offsetY>h*.64)return
    wish={a:event.offsetX+Math.min(w*.14,62),b:event.offsetY-25,start:performance.now()}
  })
  toggle.onclick=()=>{snow=!snow;start()}
  reduce.addEventListener('change',()=>{snow=!reduce.matches;start()})
  new ResizeObserver(draw).observe(canvas)
  new IntersectionObserver(([entry])=>{visible=entry.isIntersecting;start()}).observe(canvas)
  document.addEventListener('visibilitychange',start)
}
