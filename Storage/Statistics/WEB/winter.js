function winter(canvas, toggle, card=false) {
  const x = canvas.getContext('2d')
  const still = document.createElement('canvas'), g = still.getContext('2d')
  const reduce = matchMedia('(prefers-reduced-motion: reduce)')
  let w, h, flakes, frame, last = 0, visible = true, snow = !reduce.matches
  let seed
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
    g.fillStyle = color
    g.fillRect(a-size*.009, b-size, size*.018, size)
    const lean = (rnd()-.5)*size*.06
    for (let j=0;j<20;j++) {
      const t = j/20, y = b-size+t*size*.85, mid = a+lean*(1-t)
      for (const side of [-1,1]) {
        const l = size*(.018+.12*t)*(.65+.55*rnd())*side
        const tip = y+Math.abs(l)*(.48+rnd()*.55)
        const branch = [[mid,y],[mid+l*.68,tip-3],[mid+l,tip]]
        for (let k=5;k>=0;k--) branch.push([mid+l*k/6, y+(tip-y)*k/6+size*(.018+rnd()*.05)])
        path(branch,color)
        if (frost && rnd()>.18) path([[mid,y],[mid+l,tip],[mid+l*.46,y+(tip-y)*.65+size*.014]],frost)
      }
    }
  }
  function draw() {
    seed = 4098
    w = card ? 432 : canvas.clientWidth
    h = card ? 768 : canvas.clientHeight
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
    const lake=g.createLinearGradient(0,bank,0,h*.93)
    lake.addColorStop(0,'#777e83')
    lake.addColorStop(1,'#08090a')
    g.fillStyle=lake
    g.fillRect(0,bank,w,h-bank)
    for(let i=0;i<3800;i++) {
      const depth=rnd(), a=rnd()*w, b=bank+depth*h*.25
      g.fillStyle=Math.abs(a-m)<radius*(.12+rnd()*1.25) ? '#ffffff55' : rnd()<.5?'#ffffff0d':'#03050722'
      g.fillRect(a,b,1+rnd()*depth*18,.35+depth*.7)
    }
    for (const side of [0,1]) {
      const edge=side?w*.775:w*.56
      for (let i=0;i<48;i++) {
        const t=rnd(), a=edge+(side?w-edge:-edge)*t
        fir(a,bank+4,(12+54*t)*(.4+rnd()),'#1b1e20','#c7cace48')
      }
      path([[side*w,bank-12],[edge,bank+1],[side*w,bank+35]],'#acb1b5')
      path([[side*w,bank+4],[edge,bank+2],[side*w,bank+52]],'#0c0e0f')
    }
    const cx=w*.295, cy=bank-4, u=Math.min(w/395,h/730)
    g.save()
    g.translate(cx,cy)
    g.scale(u,u)
    g.fillStyle='#101113'
    g.fillRect(-28,-20,56,22)
    g.fillRect(13,-35,5,14)
    path([[-35,-16],[-13,-39],[18,-39],[35,-16]],'#d5d8d9')
    path([[-31,-16],[-13,-36],[5,-16]],'#121416')
    for(let i=0;i<32;i++){
      const drift=Math.sin(i/9)*3+i*.19
      dot(g,15+drift+rnd()*3,-37-i*1.3,1+i*.24,'#eeeeee16')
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
    for (let i=0;i<16;i++) {
      const right=i%2, a=(right?1:0)*w+(right?-1:1)*rnd()*w*.16
      fir(a,h*.76,h*(.12+rnd()*.23),'#080a0c','#a0a5aa44')
    }
    for(let k=0;k<2;k++){
      const hill=[]
      for(let a=0;a<=w+2;a+=2) hill.push([a,h*(.797+k*.03+.032*Math.sin(a/w*4+k)-.08*Math.abs(a/w-.5))])
      path([...hill,[w,h],[0,h]],k?'#08090a':'#43474a')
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
  toggle.onclick=()=>{snow=!snow;start()}
  reduce.addEventListener('change',()=>{snow=!reduce.matches;start()})
  new ResizeObserver(draw).observe(canvas)
  new IntersectionObserver(([entry])=>{visible=entry.isIntersecting;start()}).observe(canvas)
  document.addEventListener('visibilitychange',start)
}
