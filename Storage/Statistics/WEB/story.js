
function reviewSnapshot(d){
  const obj=x=>x!==null&&typeof x==='object'&&!Array.isArray(x);
  const count=x=>typeof x==='number'&&Number.isFinite(x)&&x>=0;
  const whole=x=>Number.isSafeInteger(x)&&x>=0;
  const vec=(xs,n)=>Array.isArray(xs)&&xs.length===n&&xs.every(whole);
  const bounded=(xs,n,p)=>Array.isArray(xs)&&xs.length<=n&&xs.every(p);
  const dateOK=s=>typeof s==='string'&&/^\d{4}-\d{2}-\d{2}$/.test(s)&&
    Number.isFinite(Date.parse(s+'T12:00:00Z'))&&new Date(s+'T12:00:00Z').toISOString().slice(0,10)===s;
  const numericMap=m=>obj(m)&&Object.keys(m).length<=170&&Object.values(m).every(count);
  if(!obj(d)||!Number.isInteger(d.year)||d.year<1970||d.year>9999||!dateOK(d.start)||!dateOK(d.end)||
    d.start.slice(0,4)!==String(d.year)||d.end.slice(0,4)!==String(d.year)||d.end<d.start||
    !numericMap(d.totals)||!bounded(d.series,366,x=>vec(x,2))||d.series.length===0||
    !vec(d.months,12)||!vec(d.hours,24)||!Array.isArray(d.heat)||d.heat.length!==7||!d.heat.every(r=>vec(r,24)))return null;
  const dayCount=1+(Date.parse(d.end+'T00:00:00Z')-Date.UTC(d.year,0,1))/86400000;
  if(d.start!==String(d.year)+'-01-01'||d.series.length!==dayCount)return null;
  if(!dateOK(d.since)||(d.best!=null&&(!dateOK(d.best)||d.best<d.start||d.best>d.end))||
     !Number.isInteger(d.offset)||d.offset< -14||d.offset>14||typeof d.updated!=='string'||d.updated.length>64||
     !['active','streak','longest','peak'].every(key=>whole(d[key]))||(d.previous!=null&&!whole(d.previous)))return null;
  if(!['messages','incoming','active','commands','words'].every(k=>d.totals[k]==null||whole(d.totals[k])))return null;
  if(d.accountDate!=null&&(typeof d.accountDate!=='string'||d.accountDate.length>64))return null;
  const ranks=entry=>Array.isArray(entry)&&entry.length===2&&typeof entry[0]==='string'&&entry[0].length<=128&&whole(entry[1]);
  const top=d.top??{}, chats=d.chats??{}, account=d.account??{}, undated=d.undated??{};
  if(!obj(top)||!obj(chats)||!numericMap(account)||!numericMap(undated)||
     !bounded(d.packs??[],10,x=>vec(x,2))||!bounded(d.stickers??[],10,whole)||
     !bounded(d.disabled??[],24,k=>typeof k==='string'&&k.length<=40)||
     !['cmd','mod'].every(k=>bounded(top[k]??[],10,ranks))||
     !['private','groups','channels'].every(k=>bounded(chats[k]??[],10,whole)))return null;
  return {...d,account,undated,packs:d.packs??[],stickers:d.stickers??[],disabled:d.disabled??[],
    top:{cmd:top.cmd??[],mod:top.mod??[]},chats:{private:chats.private??[],groups:chats.groups??[],channels:chats.channels??[]}};
}

const app = window.Telegram?.WebApp
const ru = (app?.initDataUnsafe?.user?.language_code || navigator.language).startsWith('ru')
const locale = ru ? 'ru-RU' : 'en-US'
const tr = (r,e) => ru ? r : e
const q = s => document.querySelector(s)
const numberFormat=new Intl.NumberFormat(locale,{maximumFractionDigits:1}); const fmt=n=>numberFormat.format(Number(n||0))
const sum = list => list.reduce((a,b)=>a+b,0)
const pad = n => String(n).padStart(2,'0')
const hour = h => pad(h)+':00'
const peak = a => a.indexOf(Math.max(...a))
const defaultDate={day:'numeric',month:'long'}; const dateFormats=new Map(); const dateLabel=(d,options=defaultDate)=>{const k=JSON.stringify(options); if(!dateFormats.has(k))dateFormats.set(k,new Intl.DateTimeFormat(locale,options)); return dateFormats.get(k).format(d)}
const dateOf = s => new Date(s+'T12:00:00')
const duration = s => s>=3600 ? fmt(s/3600)+tr(' ч',' h') : s>=60 ? fmt(s/60)+tr(' мин',' min') : fmt(s)+tr(' с',' s')
const average = (a,b,unit='') => b ? fmt((a||0)/b)+unit : tr('Нет данных','No data')
const titles = []
function add(parent,tag,cls='',text=''){
  const node=document.createElement(tag)
  if(cls)node.className=cls
  node.textContent=text
  parent.append(node)
  return node
}
function button(parent,text,action,cls=''){
  const b=add(parent,'button',cls,text)
  b.onclick=action
  return b
}
function icon(parent,path){
  const node=document.createElementNS('http://www.w3.org/2000/svg','svg')
  node.setAttribute('viewBox','0 0 24 24')
  node.setAttribute('aria-hidden','true')
  const line=document.createElementNS(node.namespaceURI,'path')
  line.setAttribute('d',path)
  node.append(line)
  parent.append(node)
}
function chapter(id,name,heading,intro){
  titles.push(name)
  const section=add(q('main'),'section','chapter')
  section.id=id
  const title=add(section,'div','intro')
  const label=add(title,'div','folio')
  add(label,'span','',String(titles.length).padStart(2,'0')+' / '+name)
  add(title,'h2','',heading)
  if(intro)add(title,'p','lead',intro)
  return add(section,'div','inner')
}
function pair(parent,...items){
  const row=add(parent,'div','pair')
  for(const [label,n] of items){
    const cell=add(row,'div')
    add(cell,'strong','',typeof n==='number'?fmt(n):n)
    add(cell,'small','',label)
  }
}
function lines(parent,rows){
  const dl=add(parent,'dl')
  for(const [label,value] of rows){
    const row=add(dl,'div','line')
    add(row,'dt','',label)
    add(row,'dd','',typeof value==='number'?fmt(value):value)
  }
}
function detail(parent,label){
  const box=add(parent,'details')
  add(box,'summary','',label)
  return box
}
function tabs(parent,labels,change,initial=0,cls='tabs'){
  const row=add(parent,'div',cls)
  const panel=add(parent,'div')
  function choose(i){
    Array.from(row.children).forEach((b,k)=>b.setAttribute('aria-pressed',String(i===k)))
    panel.replaceChildren()
    change(panel,i)
  }
  labels.forEach((s,i)=>button(row,s,()=>choose(i)))
  choose(initial)
}
function bars(parent,rows){
  const max=Math.max(1,...rows.map(([,a,b])=>a+(b||0)))
  for(const [label,a,b] of rows){
    const box=add(parent,'div','meter')
    const caption=add(box,'label','',label)
    add(caption,'span','',fmt(a)+(b===undefined?'':' / '+fmt(b)))
    const track=add(box,'div','bar')
    add(track,'i').style.width=a*100/max+'%'
    if(b!==undefined)add(track,'i').style.width=b*100/max+'%'
  }
}
function legend(parent){
  const key=add(parent,'div','legend')
  for(const [i,s] of tr(['Отправлено','Получено'],['Sent','Received']).entries()){
    const item=add(key,'span','',s)
    item.prepend(add(document.createDocumentFragment(),'i',i?'swatch alt':'swatch'))
  }
}
function ranking(parent,rows){
  if(rows.length)bars(parent,rows)
  else add(parent,'p','muted',tr('За этот год нет записей.','No entries this year.'))
}
function navigation(){
  const pages=Array.from(document.querySelectorAll('section'))
  const modal=q('dialog')
  q('header').hidden=false
  q('#contents').onclick=()=>modal.showModal()
  modal.querySelector('button').ariaLabel=tr('Закрыть','Close')
  modal.onclick=e=>{if(e.target===modal)modal.close()}
  modal.querySelector('strong').textContent=tr('Содержание','Contents'); modal.setAttribute('aria-label',modal.querySelector('strong').textContent); const links=pages.map((page,i)=>{
    const b=button(q('nav'),titles[i],()=>{modal.close();page.scrollIntoView()})
    icon(b,'M6 12h12m-5-5 5 5-5 5')
    return b
  })
  let current=-1,queued=false
  function update(){
    queued=false
    let index=0
    pages.forEach((p,i)=>{if(p.getBoundingClientRect().top<=innerHeight*.42)index=i})
    if(innerHeight+scrollY>=document.documentElement.scrollHeight-4)index=pages.length-1
    if(index===current||index<0)return
    current=index
    q('#snow').hidden=index!==0
    q('#share').hidden=index===0
    links.forEach((b,i)=>{
      b.setAttribute('aria-current',String(i===index))
    })
    q('#contents').dataset.index=pad(index+1)+'/'+pad(pages.length);q('#contents span').textContent=titles[index]
    q('#contents').ariaLabel=tr('Все главы. ','All chapters. ')+titles[index]
  }
  addEventListener('scroll',()=>{if(!queued){queued=true;requestAnimationFrame(update)}},{passive:true})
  addEventListener('resize',update)
  update()
}

function chartStart(d){
  return Math.round((Date.parse(d.since+'T00:00:00Z')-Date.parse(d.start+'T00:00:00Z'))/864e5)
}
function chartSeen(row,i,from){return Boolean(row&&(i>=from||row[0]>0||row[1]>0))}
function messages(d,v){
  const body=chapter('messages',tr('Переписка','Messages'),tr('Год в сообщениях','A year in messages'),
    tr('Проведи по графику, чтобы увидеть сообщения за день или неделю.','Slide along the chart to explore each day or week.'))
  pair(body,[tr('Отправлено','Sent'),v.messages],[tr('Получено','Received'),v.incoming])
  const labels=tr(['Недели','Дни'],['Weeks','Days'])
  tabs(body,labels,(panel,mode)=>{
    const data=[],first=[],last=[],observed=[],partial=[],from=chartStart(d)
    d.series.forEach(([out,incoming],i)=>{
      if(!i||mode||new Date(d.year,0,i+1).getDay()===1){
        data.push([0,0])
        first.push(i);last.push(i);observed.push(false);partial.push(false)
      }
      const bin=data.length-1
      last[bin]=i
      if(!chartSeen(d.series[i],i,from)){partial[bin]=true;return}
      observed[bin]=true
      data[data.length-1][0]+=out
      data[data.length-1][1]+=incoming
    })
    const left=observed.indexOf(true),right=observed.lastIndexOf(true)
    if(left<0){add(panel,'p','muted',tr('За этот период нет наблюдений.','No observations in this period.'));return}
    for(const entries of [data,first,last,observed,partial]){
      entries.splice(right+1);entries.splice(0,left)
    }
    const largest=Math.max(0,...data.flat()),max=largest||1
    const xAt=i=>data.length===1?180:i*360/Math.max(1,data.length-1)
    const chunks=[]
    observed.forEach((ok,i)=>{if(ok){if(!i||!observed[i-1])chunks.push([]);chunks[chunks.length-1].push(i)}})
    const graph=add(panel,'div','plot')
    const grid=Array.from({length:5},(_,i)=>'<path d="M0 '+(8+i*43)+'H360" stroke="#ffffff21" stroke-dasharray="2 5"/>').join('')
    const curves=[1,0].map(k=>{
      const color=k?'#bdbdbd':'#fff'
      return chunks.map(indices=>{
        const coords=indices.map(i=>xAt(i).toFixed(2)+','+(180-data[i][k]*172/max).toFixed(2)).join(' ')
        if(indices.length===1){const [x,y]=coords.split(',');return '<circle cx="'+x+'" cy="'+y+'" r="'+(k?4:2)+'" fill="'+color+'"/>'}
        return '<polyline points="'+coords+'" stroke="'+color+'" stroke-width="'+(k?1.7:2.1)+'"'+(k?' stroke-dasharray="4 3"':'')+' fill="none"/>'
      }).join('')
    }).join('')
    graph.innerHTML='<svg viewBox="0 0 360 180" aria-hidden="true">'+grid+curves+'<g><path d="M0 0v180" stroke="#fff" opacity=".8"/><circle r="4" fill="white"/><circle r="3" fill="#aaa" stroke="white"/></g></svg>'
    const slider=add(graph,'input')
    slider.type='range'
    slider.min=0
    slider.max=data.length-1
    slider.value=peak(data.map((a,i)=>observed[i]?a[0]:-1))
    slider.ariaLabel=labels[mode]
    const caption=add(panel,'div','legend')
    const day=add(caption,'span'),value=add(caption,'strong')
    function select(){
      const n=+slider.value
      const marker=graph.querySelector('g')
      marker.style.display=observed[n]?'':'none'
      marker.setAttribute('transform','translate('+xAt(n)+' 0)')
      marker.querySelectorAll('circle').forEach((el,k)=>el.setAttribute('cy',180-data[n][k]*172/max))
      day.textContent=dateLabel(new Date(d.year,0,first[n]+1))
      if(!mode&&last[n]>first[n])day.textContent+=' - '+dateLabel(new Date(d.year,0,last[n]+1))
      if(!observed[n]){
        value.textContent=tr('Нет наблюдений','No observations')
        slider.setAttribute('aria-valuetext',day.textContent+': '+value.textContent);return
      }
      if(partial[n])day.textContent+=tr(' (часть периода)',' (partial)')
      value.textContent=fmt(data[n][0])+' / '+fmt(data[n][1])
      slider.setAttribute('aria-valuetext',day.textContent+': '+tr('отправлено ','sent ')+fmt(data[n][0])+', '+tr('получено ','received ')+fmt(data[n][1]))
    }
    slider.oninput=select
    select()
    legend(panel)
    const key=panel.lastElementChild
    key.querySelectorAll('i').forEach((el,k)=>{el.style.cssText='display:inline-block;width:17px;height:0;border-radius:0;background:none;vertical-align:middle;border-top:2px '+(k?'dashed #bdbdbd':'solid #fff')})
    const axis=add(panel,'p','muted plot-scale',largest?tr('Шкала: от 0 до ','Scale: 0 to ')+fmt(largest):
      tr('За этот период сообщения не записаны.','No messages recorded in this period.'))
    axis.style.marginTop='8px'
  })
  if(d.previous!=null)add(body,'p','note',tr('Годом ранее, ','Prior year, ')+dateLabel(new Date(d.year-1,0,1),{day:'numeric',month:'short'})+String.fromCharCode(8211)+dateLabel(new Date(d.year-1,dateOf(d.end).getMonth(),dateOf(d.end).getDate()),{day:'numeric',month:'short',year:'numeric'})+tr(': отправлено ',': ')+fmt(d.previous)+tr(' (по датированным записям).',' sent (dated records).'))
  if(Object.keys(d.undated).length)add(body,'p','note',tr('Старые счётчики входят в итоги. На графиках только записи с датами.','Totals include older counters. Charts show dated activity only.'))
  const total=v.messages+v.incoming
  lines(body,[
    [tr('Твоя доля сообщений','Your share'),average(v.messages*100,total,'%')],
    [tr('Ответы','Replies'),v.replies],[tr('Пересылки','Forwards'),v.forwards],[tr('Правки','Edits'),v.edits],
    [tr('Среднее время ответа в личных чатах','Average reply time in DMs'),v.answered?duration(v.reply_s/v.answered):tr('Нет данных','No data')]
  ])
  const more=detail(body,tr('Текст и реакции','Text and reactions'))
  lines(more,[
    [tr('Текстовые сообщения','Text messages'),v.texts],[tr('Слова','Words'),v.words],
    [tr('Символы','Characters'),v.letters],[tr('Символов в сообщении','Characters per text'),average(v.letters,v.texts)],
    [tr('Замеры ответов','Timed replies'),v.answered],
    [tr('Реакции от тебя','Reactions sent'),v.reactions_sent],[tr('Реакции от других','Reactions received'),v.reactions_received]
  ])
}
function calendar(d){
  const body=chapter('calendar',tr('Календарь','Calendar'),tr('День за днём','Day by day'))
  pair(body,[tr('Дней с отправками','Days you sent messages'),d.active],[tr('Дней подряд, рекорд','Longest streak'),d.longest])
  const nav=add(body,'div','monthbar')
  const last=dateOf(d.end).getMonth()
  let month=d.best?dateOf(d.best).getMonth():last
  const prev=button(nav,'',()=>show(month-1))
  icon(prev,'M15 5l-7 7 7 7')
  prev.ariaLabel=tr('Предыдущий месяц','Previous month')
  const label=add(nav,'b')
  const next=button(nav,'',()=>show(month+1))
  icon(next,'M9 5l7 7-7 7')
  next.ariaLabel=tr('Следующий месяц','Next month')
  const grid=add(body,'div','month')
  const legend=add(body,'div','legend')
  const day=add(legend,'span'),sent=add(legend,'strong')
  const first=Date.UTC(d.year,0,1),from=chartStart(d)
  function show(m){
    month=m
    prev.disabled=!m
    next.disabled=m===last
    const start=new Date(d.year,m,1)
    const offset=(Date.UTC(d.year,m,1)-first)/86400000
    const days=new Date(d.year,m+1,0).getDate()
    const counts=d.series.slice(offset,offset+days)
    const known=counts.map((row,i)=>chartSeen(row,offset+i,from))
    const none=tr('Нет наблюдений','No observations')
    const has=known.some(Boolean)
    label.textContent=dateLabel(start,{month:'long'})+' · '+(has?fmt(d.months[m]):none)
    day.textContent=dateLabel(start,{month:'long'})
    sent.textContent=has?'':none
    grid.replaceChildren()
    for(const s of tr('Пн Вт Ср Чт Пт Сб Вс','Mo Tu We Th Fr Sa Su').split(' '))add(grid,'small','',s)
    for(let i=0;i<(start.getDay()+6)%7;i++)add(grid,'span')
    let index=-1
    counts.forEach((row,i)=>{if(known[i]&&(index<0||row[0]>counts[index][0]||
      (row[0]===counts[index][0]&&row[1]>counts[index][1])))index=i})
    for(let i=0;i<days;i++){
      const n=counts[i]?.[0]||0
      const amount=Math.sqrt(n/(d.peak||1))
      const b=button(grid,i+1,()=>{
        grid.querySelectorAll('button').forEach(k=>k.setAttribute('aria-pressed',String(k===b)))
        day.textContent=dateLabel(new Date(d.year,m,i+1))
        sent.textContent=tr('Отправлено ','Sent ')+fmt(n)
      })
      b.disabled=!known[i]
      b.setAttribute('aria-label',dateLabel(new Date(d.year,m,i+1))+': '+(known[i]?tr('Отправлено ','Sent ')+fmt(n):
        (counts[i]?none:tr('Вне периода','Outside report period'))))
      const tone=Math.round(28+206*Math.min(1,amount)); b.style.background=`rgb(${tone} ${tone} ${tone})`
      b.style.color=tone>=118?'#000':'#fff'
      if(i===index)b.click()
    }
  }
  show(month)
  lines(body,[
    [tr('Лучший день','Best day'),d.best?dateLabel(dateOf(d.best))+' · '+fmt(d.peak):tr('Нет отправок с известной датой','No dated sends')],
    [tr('Дней подряд на конец периода','Streak at period end'),d.streak]
  ])
}
function rhythm(d){
  const h=peak(d.hours)
  const body=chapter('rhythm',tr('Ритм','Rhythm'),tr('Твой ритм','Your rhythm'),sum(d.hours)?
    tr('Чаще всего ты писал с ','Your busiest hour was ')+hour(h)+tr(' до ',' to ')+hour((h+1)%24)+'.':
    tr('Нет отправок с известным временем.','No sends with a recorded time.'))
  const dial=add(body,'div','clock')
  const days=tr('Все Пн Вт Ср Чт Пт Сб Вс','All Mo Tu We Th Fr Sa Su').split(' ')
  const caption=add(body,'div','legend')
  const range=add(body,'input')
  range.type='range'
  range.min=0
  range.max=23
  range.ariaLabel=tr('Час','Hour')
  tabs(body,days,(_,k)=>{
    const entries=k?d.heat[k-1]:d.hours
    const max=Math.max(1,...entries)
    const spokes=entries.map((n,i)=>{
      const height=62*n/max
      return '<g transform="rotate('+i*15+' 180 180)"><rect x="174" y="'+(81-height)+'" width="12" height="'+height+'" rx="6"/><path d="M180 87v4" stroke="#999"/></g>'
    }).join('')
    dial.innerHTML='<svg viewBox="0 0 360 360"><circle cx="180" cy="180" r="85" fill="none" stroke="#ffffff22"/>'+spokes+'</svg>'
    const center=add(dial,'div','center')
    const time=add(center,'strong'),count=add(center,'small')
    center.style.inset='0 26%'
    center.style.gridTemplateColumns='minmax(0,1fr)'
    count.style.overflowWrap='anywhere'
    function select(i,empty=false){
      range.value=i
      time.textContent=empty?String.fromCharCode(8212):hour(i)
      count.textContent=empty?tr('Нет данных','No hourly data'):tr('Отправлено ','Sent ')+fmt(entries[i])
      range.setAttribute('aria-valuetext',empty?tr('Нет отправок с известным временем','No timed sends'):hour(i)+': '+count.textContent)
      dial.querySelectorAll('rect').forEach((bar,j)=>bar.setAttribute('fill',i===j?'#fff':'rgba(222,222,222,'+(.14+.55*entries[j]/max)+')'))
    }
    range.oninput=()=>select(+range.value)
    dial.onclick=event=>{
      const r=dial.getBoundingClientRect()
      const a=Math.atan2(event.clientX-r.left-r.width/2,r.top+r.height/2-event.clientY)
      select((Math.round(a*12/Math.PI)+24)%24)
    }
    caption.replaceChildren()
    add(caption,'span','','00:00')
    add(caption,'span','','UTC'+(d.offset>=0?'+':'')+d.offset)
    add(caption,'span','','23:00')
    select(peak(entries),!entries.some(Boolean))
  },0,'week')
  add(body,'p','note',tr('Выбери день недели и коснись луча на циферблате. Полночь наверху, полдень внизу.','Choose a weekday and tap a bar. Midnight is at the top, noon at the bottom.'))
}
function dialogues(d,v){
  const body=chapter('dialogues',tr('Диалоги','Chats'),tr('На связи','In touch'))
  const names=tr(['Личные','Группы','Каналы'],['Direct','Groups','Channels'])
  const keys=['private','groups','channels']
  const rows=keys.map((k,i)=>[names[i],v['out_'+k],v['in_'+k]])
  const total=sum(rows.map(([,a,b])=>a+b))
  const rings=add(body,'div','orbit')
  const paths=rows.map(([,a,b],i)=>{
    const y=95+i*24
    const points=Array.from({length:Math.min(90,Math.round((a+b)*90/(total||1)))},(_,j)=>{
      const t=(j*.618+i*.25)%1*Math.PI*2
      return '<circle cx="'+(180+y*Math.cos(t))+'" cy="'+(105+42*Math.sin(t))+'" r="'+(1.2+j%3*.56)+'" fill="white"/>'
    })
    return '<g transform="rotate('+(i-1)*32+' 180 105)"><ellipse cx="180" cy="105" rx="'+y+'" ry="42" stroke="#ffffff45" fill="none"/>'+points.join('')+'</g>'
  })
  rings.innerHTML='<svg viewBox="0 0 360 210" aria-hidden="true"><radialGradient id="moon" cx=".28" cy=".2" r=".81"><stop stop-color="#fff"/><stop offset="1" stop-color="#4f5256"/></radialGradient>'+paths.join('')+'<circle cx="180" cy="105" r="31" fill="url(#moon)"/></svg>'
  pair(body,[tr('Активные диалоги','Active chats'),v.active],[tr('Замечены впервые','First seen'),v.new])
  legend(body)
  bars(body,rows)
  if(keys.some(k=>v[k]))lines(detail(body,tr('Ранние данные без направления','Older undirected counts')),keys.map((k,i)=>[names[i],v[k]]))
  const top=detail(body,tr('Где ты писал чаще','Where you wrote most'))
  tabs(top,names,(panel,i)=>{
    const counts=d.chats[keys[i]]
    ranking(panel,counts.map((n,j)=>[tr('Диалог ','Chat ')+(j+1),n]))
    add(panel,'p','note',tr('В отчёте нет названий чатов. Здесь только отправленные сообщения.','Chat names are omitted. These counts include only sent messages.'))
  })
}
function media(d,v){
  const body=chapter('media',tr('Медиа','Media'),tr('Не только слова','Beyond words'))
  const keys='photos videos stickers gifs documents music voice round'.split(' ')
  const names=tr(['Фото','Видео','Стикеры','GIF','Файлы','Музыка','Голосовые','Видеосообщения'],['Photos','Videos','Stickers','GIFs','Files','Music','Voice notes','Video notes'])
  const values=keys.map((k,i)=>[names[i],v[k],v['in_'+k]])
  pair(body,[tr('Отправлено','Sent'),sum(values.map(a=>a[1]))],[tr('Получено','Received'),sum(values.map(a=>a[2]))])
  tabs(body,tr(['Все медиа','Записи','Стикеры'],['All media','Recordings','Stickers']),(panel,i)=>{
    legend(panel)
    if(i===0)bars(panel,values)
    if(i===1){
      for(const [key,label] of [['voice',names[6]],['round',names[7]]]){
        add(panel,'h3','',label)
        bars(panel,[[tr('Количество','Count'),v[key],v['in_'+key]]])
        lines(panel,[[tr('Длительность','Duration'),duration(v[key+'_s'])+' / '+duration(v['in_'+key+'_s'])]])
      }
    }
    if(i===2){
      bars(panel,[values[2]])
      add(panel,'h3','',tr('Популярные наборы','Favourite packs'))
      ranking(panel,d.packs.map(([a,b],j)=>[tr('Набор ','Pack ')+(j+1),a,b]))
      if(d.stickers.length)bars(panel,d.stickers.map((n,j)=>[tr('Стикер ','Sticker ')+(j+1),n]))
    }
  })
}
function automation(d,v){
  const body=chapter('automation',tr('Юзербот','Userbot'),tr('Год с юзерботом','Your year with Userbot'))
  add(body,'p','big',fmt(v.commands))
  add(body,'small','',tr('Команд запущено','Commands run'))
  tabs(body,tr(['Команды','Модули','Инлайн'],['Commands','Modules','Inline']),(panel,i)=>{
    if(i===2){
      bars(panel,[
        [tr('Через ботов','Via bots'),v.inline],[tr('Открыто форм','Forms opened'),v.forms],
        [tr('Нажатия','Button taps'),v.buttons],[tr('Ввод данных','Inputs'),v.inputs],
        [tr('Инлайн-запросы','Inline queries'),v.queries]
      ])
    }else ranking(panel,d.top[i?'mod':'cmd'])
  })
  lines(body,[
    [tr('Успешно','Successful'),v.success],[tr('Ошибки','Failed'),v.failed],
    [tr('Среднее время','Average runtime'),average(v.ms,v.success+v.failed,tr(' мс',' ms'))],
    [tr('Запуски юзербота','Userbot launches'),v.starts],[tr('Время работы','Uptime'),duration(v.seconds)]
  ])
}
function finale(d,v){
  const body=chapter('final',tr('Итоги','Summary'),tr('Вот таким был твой ','That was your ')+d.year,
    dateLabel(dateOf(d.start))+' / '+dateLabel(dateOf(d.end)))
  const total=v.messages+v.incoming
  pair(body,[tr('Всего сообщений','Total messages'),total],[tr('Дней с отправками','Days you sent messages'),d.active])
  lines(body,[
    [tr('Активные диалоги','Active chats'),v.active],
    [tr('Пиковый час','Peak hour'),sum(d.hours)?hour(peak(d.hours)):tr('Нет данных','No data')],
    [tr('За самый активный день','Best day, sent'),d.peak],
    [tr('Твоих слов','Your words'),v.words],
    [tr('Твоих команд','Your commands'),v.commands]
  ])
  const account=detail(body,tr('Снимок аккаунта','Account snapshot'))
  const keys='chats users bots groups forums channels monoforums deleted archived contacts folders blocked'.split(' ')
  const labels=tr(['Диалоги','Пользователи','Боты','Группы','Форумы','Каналы','Личные чаты каналов','Удалённые аккаунты','В архиве','Контакты','Папки','Заблокировано'],
    ['Chats','Users','Bots','Groups','Forums','Channels','Channel direct messages','Deleted accounts','Archived','Contacts','Folders','Blocked'])
  if(Object.keys(d.account).length){
    add(account,'small','',d.accountDate||'')
    lines(account,keys.map((k,i)=>[labels[i],d.account[k]]).filter(r=>r[1]!==undefined))
  }else add(account,'p','muted',tr('Открой раздел «Аккаунт» в .stat и обнови итоги.','Open Account in .stat and refresh your review.'))
  if(v.limited)add(body,'p','note',tr('Часть рейтингов ограничена по объёму.','Some rankings reached their storage limit.'))
  if(d.disabled.length){
    const labels=tr(['сообщения','текст','медиа','диалоги','реакции','команды','инлайн','время работы'],['messages','text','media','chats','reactions','commands','inline','uptime'])
    const keys='messages text media dialogs reactions commands inline runtime'.split(' ')
    add(body,'p','note',tr('Сейчас отключены: ','Currently disabled: ')+d.disabled.map(k=>labels[keys.indexOf(k)]||k).join(', '))
  }
  add(body,'p','note',tr('Сбор данных с ','Tracking since ')+dateLabel(dateOf(d.since),{day:'numeric',month:'long',year:'numeric'}))
  add(body,'p','note',tr('Обновлено ','Updated ')+d.updated+' UTC'+(d.offset>=0?'+':'')+d.offset)
  const card=button(body,tr('Моя открытка','My postcard'),()=>q('#share').click(),'pill')
  icon(card,'M5 10H3v11h18V10h-2M12 15V2m-5 5 5-5 5 5')
  const back=button(body,tr('В начало','Back to the beginning'),()=>q('#cover').scrollIntoView(),'home')
  icon(back,'M12 20V4m-7 7 7-7 7 7')
}
function postcard(d, v) {
  const modal = q('#postcard'), image = modal.querySelector('img'), link = modal.querySelector('a');
  const share = q('#share'), title = modal.querySelector('strong');
  const name = tr('Открытка года', 'Year postcard');
  if (title) title.textContent = name;
  modal.setAttribute?.('aria-label', name);
  modal.querySelector('button').ariaLabel = tr('Закрыть', 'Close');
  link.download = 'Execute-Forge-' + d.year + '.png';
  link.textContent = tr('Сохранить PNG', 'Save PNG');
  const noteNode=modal.querySelector('small');
  const saveTip = tr(
    'Если загрузка не началась, нажмите и удерживайте изображение.',
    'If the download doesn’t start, touch and hold the image.'
  );
  noteNode.textContent=saveTip;
  share.ariaLabel = tr('Создать открытку', 'Create postcard');
  let ready = false, failed = false, drawing = null;
  image.removeAttribute?.('src');image.alt='';
  link.removeAttribute?.('href');link.removeAttribute?.('role');link.onclick=link.onkeydown=null;
  if(modal.open)modal.close?.();

  function count(n) { return Number.isSafeInteger(n) && n >= 0 ? n : null; }
  function number(n) { const x = count(n); return x === null ? tr('н/д','N/A') : fmt(x); }
  function day(s) {
    if (typeof s !== 'string' || !/^\d{4}-\d{2}-\d{2}$/.test(s)) return null;
    const value = new Date(s + 'T12:00:00Z');
    return Number.isFinite(value.valueOf()) && value.toISOString().slice(0, 10) === s ? value : null;
  }
  async function draw() {
    await document.fonts?.ready;
    if (share.onclick !== open) return;
    const canvas = document.createElement('canvas');
    canvas.width = 1080; canvas.height = 1350;
    const g = canvas.getContext('2d');
    if (!g) throw new Error('Canvas unavailable');
    g.textAlign='left';g.direction='ltr';g.textBaseline='alphabetic';
    const ground='#121212', paper='#f5f5f5', white='#ffffff', muted='#bababa', rule='#595959';
    function rect(x,y,w,h,fill) {
      if (w <= 0 || h <= 0) return;
      g.fillStyle=fill; g.fillRect(x,y,w,h);
    }
    function outline(x,y,w,h,stroke,fill) {
      const t=Math.min(stroke,w/2,h/2);
      rect(x,y,w,t,fill);rect(x,y+h-t,w,t,fill);
      rect(x,y+t,t,h-2*t,fill);rect(x+w-t,y+t,t,h-2*t,fill);
    }
    function text(value,x,y,size,weight,color,max,align='left',family='Manrope,sans-serif') {
      const str=String(value);
      function setFont(){g.font=weight+' '+size+'px '+family;}
      setFont();
      while (size>26 && g.measureText(str).width>max) {size-=2;setFont();}
      const width=Math.min(g.measureText(str).width,max);
      g.fillStyle=color;g.fillText(str,align==='right'?x-width:x,y,max);
    }
    rect(0,0,1080,1350,ground);
    rect(60,60,15,37,white);
    text('EXECUTE FORGE',92,94,40,750,white,590);
    text('USERBOT',1018,94,32,650,muted,220,'right');
    rect(60,127,958,2,rule);
    text(d.year,58,279,159,500,white,460,'left','Story,Georgia,serif');
    text(tr('Год в Telegram','A year on Telegram'),1018,261,40,550,muted,488,'right');
    rect(60,328,958,271,paper);
    text(tr('Сообщений отправлено','Messages sent'),86,395,39,550,'#333333',900);
    text(number(v.messages),80,551,136,750,ground,902);

    const outbound=Array.from({length:12},(_,i)=>count(d.months?.[i]));
    const begin=day(d.start),end=day(d.end),since=day(d.since);
    const incoming=Array(12).fill(0),recomputed=Array(12).fill(0);
    let both=!!(begin && end && begin<=end && begin.getUTCFullYear()===Number(d.year) &&
      end.getUTCFullYear()===Number(d.year) && Array.isArray(d.series) &&
      d.series.length===1+(end-begin)/86400000 && d.series.length<=366);
    if(both) {
      for(let i=0;i<d.series.length;i++){
        const row=d.series[i], a=count(row?.[0]), b=count(row?.[1]);
        if(a===null||b===null){both=false;break;}
        const month=new Date(+begin+86400000*i).getUTCMonth();
        incoming[month]+=b;recomputed[month]+=a;
        if(!Number.isSafeInteger(incoming[month])||!Number.isSafeInteger(recomputed[month])){both=false;break;}
      }
      if(both && outbound.some((n,i)=>n===null||n!==recomputed[i]))both=false;
    }
    const visible=outbound.map((n,i)=>{
      if(n===null || (end && (end.getUTCFullYear()<Number(d.year)||i>end.getUTCMonth())))return false;
      if(n>0 || (both&&incoming[i]>0))return true;
      if(since && (since.getUTCFullYear()>Number(d.year) ||
           (since.getUTCFullYear()===Number(d.year) && i<since.getUTCMonth())))return false;
      return true;
    });
    let maximum=0;
    for(let i=0;i<12;i++)if(visible[i])maximum=Math.max(maximum,outbound[i],both?incoming[i]:0);
    const sent=tr('Отправлено','Sent'), received=tr('Получено','Received');
    const points=visible.filter(Boolean).length;
    const topic=both?tr('Переписка по месяцам','Messages by month'):tr('Отправлено по месяцам','Sent per month');
    text(topic,60,687,43,750,paper,606);
    if(maximum>0) text(tr('Макс. ','Max. ')+number(maximum),1018,685,36,600,muted,302,'right');
    rect(62,733,34,18,paper);text(sent,108,753,41,600,muted,355);
    if(both){
      outline(486,733,34,18,3,paper);
      text(received,533,753,41,600,muted,450);
    }
    const baseline=970;
    if(maximum){
      for(let i=0;i<12;i++){
        if(!visible[i])continue;
        const x=65+80*i, n=outbound[i];
        if(n>0){
          const h=Math.max(1,Math.round(165*n/maximum));
          rect(x,baseline-h,both?31:52,h,paper);
        }
        if(both && incoming[i]>0){
          const h=Math.max(1,Math.round(165*incoming[i]/maximum));
          outline(x+35,baseline-h,31,h,4,paper);
        }
      }
    }else{
      text(points?tr('Нет записанных сообщений','No messages recorded'):tr('Помесячных данных нет','No monthly observations'),
           62,873,37,550,muted,940);
    }
    for(let i=0;i<12;i++){
      if(!visible[i] || ((maximum>0 || points<12) && outbound[i]===0 && (!both||incoming[i]===0))){
        text(visible[i]?'0':'×',73+80*i,baseline-12,26,550,muted,48);
      }
    }
    rect(60,baseline+2,958,2,rule);
    const names=tr('янв фев мар апр май июн июл авг сен окт ноя дек',
                   'Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec').split(' ');
    [0,3,6,9,11].forEach(i=>text(names[i],62+80*i,1023,36,550,muted,79));
    const dated = tr('Только данные с датами','Dated observations only');
    const coverage=points<12?tr('× вне наблюдения','× not observed'):'';
    const unplaced=count(d.undated?.messages);
    const note=unplaced>0?tr('Без даты: ','Undated: ')+number(unplaced):dated;
    text([note,coverage].filter(Boolean).join('   ·   '),62,1079,33,550,muted,952);
    rect(60,1117,958,2,rule);
    text(number(d.active),60,1232,85,750,paper,455);
    text(number(v.active),571,1232,85,750,paper,442);
    text(tr('Дней с отправками','Days you sent messages'),62,1294,37,550,muted,455);
    text(tr('Диалогов','Chats'),573,1294,37,550,muted,440);
    image.alt=[d.year,sent,number(v.messages),tr('Дней с отправками','Days you sent messages'),number(d.active),
      tr('Диалогов','Chats'),number(v.active),topic,tr('Максимум: ','Maximum: ')+(points?number(maximum):tr('н/д','N/A')),coverage].filter(Boolean).join(' · ');
    const png=canvas.toDataURL('image/png');
    if(typeof png!=='string' || !png.startsWith('data:image/png;base64,'))throw new Error('PNG unavailable');
    link.href=image.src=png;
    if(image.style)image.style.display='';
    link.download='Execute-Forge-'+d.year+'.png';
    link.textContent=tr('Сохранить PNG','Save PNG');
    link.removeAttribute?.('role');link.onclick=link.onkeydown=null;
    noteNode.textContent=saveTip;ready=true;failed=false;
  }
  async function open(){
    if(!ready){
      if(!drawing)drawing=draw().catch(()=>{
        if(share.onclick!==open)return;
        failed=true;
        image.removeAttribute?.('src'); if(image.style)image.style.display='none';
        noteNode.textContent=tr('Не удалось создать PNG на этом устройстве. Попробуйте ещё раз.',
          'Could not create the PNG on this device. Try again.');
        link.removeAttribute?.('download');link.setAttribute?.('role','button');link.href='#postcard';
        link.textContent=tr('Повторить','Try again');
        link.onclick=e=>{e?.preventDefault?.();return open();};
        link.onkeydown=e=>{if(e.key===' '&&!e.altKey&&!e.metaKey&&!e.ctrlKey&&!e.shiftKey){e.preventDefault();if(!e.repeat)link.click()}};
      }).finally(()=>{drawing=null;});
      await drawing;
    }
    if(share.onclick===open && (ready||failed) && !modal.open)modal.showModal();
  }
  share.onclick=open;
}

function mountYearAtlas(d,v){
  const root=document.documentElement, cover=q('#cover'), main=q('main'), toolbar=q('.toolbar');
  const sections=Array.from(main.querySelectorAll('section.chapter'));
  const modal=q('dialog:not(#postcard)'), contents=q('#contents'), share=q('#share'), snow=q('#snow');
  const indexName=tr('Обзор','Overview'), chapterName=tr('Главы','Chapters'), backName=tr('К обзору','Back to overview');
  const chapterIds=sections.map(el=>el.id), names=Object.fromEntries(sections.map((el,i)=>[el.id,titles[i+1]]));
  names.cover=tr('Обложка','Cover'); names.atlas=indexName;
  const monthValues=Array.from({length:12},(_,i)=>Math.max(0,Number(d.months?.[i])||0));
  const monthEnd=Math.max(0,Math.min(11,dateOf(d.end).getMonth()));
  const monthStart=Math.max(0,Math.min(monthEnd,dateOf(d.start).getMonth()));
  const last=dateOf(d.end), first=dateOf(d.start), since=dateOf(d.since);
  const imported=new Set();
  if(first<since){
    const epoch=Date.parse(d.start+'T00:00:00Z'), span=1+(Date.parse(d.end+'T00:00:00Z')-epoch)/86400000;
    for(let i=0,n=Math.min(d.series?.length||0,366,span);i<n;i++){
      const row=d.series[i];if(row&&(row[0]>0||row[1]>0))imported.add(new Date(epoch+i*86400000).getUTCMonth());
    }
  }
  const tracked=monthValues.map((n,i)=>i>=monthStart&&i<=monthEnd&&
    (n>0||imported.has(i)||new Date(d.year,i+1,0,23,59,59)>=since));
  const maxMonth=Math.max(0,...monthValues.filter((_,i)=>tracked[i]));
  const monthLabel=i=>dateLabel(new Date(d.year,i,15),{month:'long'});
  const prettyDate=t=>dateLabel(t,{month:'short',day:'numeric'});
  const dates=prettyDate(first)+' '+String.fromCharCode(0x2013)+' '+prettyDate(last);
  const meta={
    messages:tr('Отправленные и полученные','Sent and received'),
    calendar:tr('Активные дни и серии','Active days and streaks'),
    rhythm:tr('По часам и дням недели','By hour and weekday'),
    dialogues:tr('Личные чаты, группы и каналы','Direct chats, groups and channels'),
    media:tr('Фото, голосовые и файлы','Photos, voice notes and files'),
    automation:tr('Команды, модули и инлайн','Commands, modules and inline'),
    final:tr('Главные числа и снимок аккаунта','Key figures and account snapshot')
  };
  const views=new Map([[cover.id,cover],...sections.map(el=>[el.id,el])]);
  const shell=document.createElement('div'); shell.className='atlas-shell'; main.before(shell); shell.append(main);
  const rail=document.createElement('aside');rail.className='atlas-rail';rail.setAttribute('aria-label',tr('Навигация по отчёту','Report navigation'));shell.prepend(rail);
  const atlas=document.createElement('section');atlas.id='atlas';atlas.hidden=true;cover.after(atlas);views.set('atlas',atlas);
  const back=button(toolbar,'',()=>go('atlas'),'atlas-return');add(back,'span','',tr('К обзору','Overview'));back.id='atlas-return';back.setAttribute('aria-label',backName);
  icon(back,'M14.5 5.5 8 12l6.5 6.5');toolbar.prepend(back);
  const tocButtons=[], routeButtons=[], atlasButtons=new Map();
  const slice=(id)=>chapterIds.indexOf(id)+1;
  const routeButton=(host,label,id,cls='')=>{
    const b=button(host,label,()=>go(id),cls);b.dataset.atlasRoute=id;
    routeButtons.push(b);return b;
  };
  const mark=add(rail,'div','atlas-rail-mark','Execute Forge');
  add(mark,'span','',String(d.year));
  routeButton(rail,names.atlas,'atlas','atlas-rail-index');
  add(rail,'p','atlas-rail-label',chapterName);
  for(const id of chapterIds){
    const row=routeButton(rail,'',id,'atlas-rail-row');
    add(row,'span','atlas-order',pad(slice(id)));add(row,'span','',names[id]);
  }
  routeButton(rail,names.cover,'cover','atlas-rail-home');
  const paper=add(atlas,'div','atlas-paper');
  const edition=add(paper,'div','atlas-edition'); add(edition,'span','','Execute Forge');add(edition,'span','',String(d.year));
  const headline=add(paper,'h2','atlas-headline',tr('Год в цифрах','The year in numbers'));
  const period=add(paper,'p','atlas-period',dates);
  if(since>first&&since<=last){
    period.append(document.createTextNode(' · '+tr('сбор с ','tracking since ')+prettyDate(since)));
  }
  const score=add(paper,'div','atlas-score');
  const scoreText=add(score,'div','atlas-score-text');
  add(scoreText,'span','atlas-caption',tr('Отправлено сообщений','Messages sent'));
  const total=add(scoreText,'strong','atlas-number',fmt(v.messages));
  scoreText.style.setProperty('--digits',String(Math.max(4,total.textContent.length)));
  if(total.textContent.length>9){total.classList.add('atlas-number-long');score.classList.add('atlas-wide-total')}
  const figure=add(score,'figure','atlas-mini-chart');
  const chart=add(figure,'div','atlas-spark');chart.setAttribute('aria-hidden','true');
  if(maxMonth>0){
    for(let i=0;i<12;i++){
      const bar=add(chart,'i'), inPeriod=tracked[i];bar.dataset.active=String(inPeriod&&monthValues[i]>0);
      bar.dataset.observed=String(inPeriod);
      bar.style.setProperty('--height',(inPeriod?Math.max(0,Math.min(100,monthValues[i]/maxMonth*100)):0)+'%');
      if(inPeriod&&monthValues[i]===maxMonth)bar.classList.add('peak');
    }
  }else{
    chart.classList.add('atlas-no-months');
  }
  const cap=add(figure,'figcaption','atlas-chart-label',maxMonth>0?tr('По месяцам','By month'):tr('Нет отправок с известной датой','No dated sends'));
  const peaks=[];
  if(maxMonth>0){
    for(let i=monthStart;i<=monthEnd;i++)if(tracked[i]&&monthValues[i]===maxMonth)peaks.push(i);
    const month=monthLabel(peaks[0]);
    cap.textContent=peaks.length===1?tr('Пик: ','Peak: ')+month:tr('Пик в '+peaks.length+' месяцах',peaks.length+' months tied');
  }
  const zero=[], unknown=[];
  monthValues.forEach((n,i)=>{if(!tracked[i])unknown.push(monthLabel(i));else if(n===0)zero.push(monthLabel(i))});
  let desc=tr('Отправлено по месяцам. ','Messages sent by month. ')+cap.textContent;
  if(maxMonth>0)desc+=' · '+fmt(maxMonth);
  if(peaks.length>1)desc+='. '+tr('Месяцы пика: ','Peak months: ')+peaks.map(monthLabel).join(', ');
  if(zero.length)desc+='. '+tr('Без зарегистрированных отправок: ','Observed zero sends: ')+zero.join(', ');
  if(unknown.length)desc+='. '+tr('Нет наблюдений: ','Not observed: ')+unknown.join(', ');
  figure.setAttribute('role','img');figure.setAttribute('aria-label',desc);figure.title=desc;
  const metrics=add(paper,'dl','atlas-metrics');
  for(const [label,value] of [[tr('Дней с отправками','Days with sent messages'),d.active],[tr('Активных диалогов','Active chats'),v.active]]){
    const cell=add(metrics,'div');add(cell,'dt','',label);add(cell,'dd','',fmt(value));
  }
  const index=add(atlas,'div','atlas-directory');
  const titleRow=add(index,'div','atlas-directory-head');add(titleRow,'h3','',chapterName);add(titleRow,'span','',String(sections.length));
  const list=add(index,'ol','atlas-list');
  for(const id of chapterIds){
    const row=routeButton(add(list,'li'),'',id,'atlas-list-row');atlasButtons.set(id,row);
    const order=add(row,'span','atlas-order',pad(slice(id)));order.setAttribute('aria-hidden','true');
    const words=add(row,'span','atlas-row-copy');add(words,'strong','',names[id]);add(words,'small','',meta[id]||'');
    icon(row,'M5 12h13m-5-5 5 5-5 5');
  }
  const sideline=add(index,'div','atlas-side-actions');
  const postcardAction=button(sideline,tr('Открытка года','Year postcard'),()=>share.click(),'atlas-card-action');
  icon(postcardAction,'M4 5h16v14H4zM4 15l4-4 4 3 3-4 5 5');
  shell.style.setProperty('--atlas-count',String(sections.length));
  for(const [i,el] of sections.entries()){
    el.style.setProperty('--atlas-step',String(i));
    const folio=el.querySelector('.folio span'); if(folio)folio.textContent=tr('Глава ','Chapter ')+pad(i+1)+' / '+pad(sections.length);
    const h=el.querySelector('h2'); h.tabIndex=-1;
    const foot=add(el,'div','atlas-chapter-foot');
    const nextId=chapterIds[i+1]||'atlas';
    const b=routeButton(foot,'',nextId,'atlas-next');
    const wording=add(b,'span');add(wording,'small','',nextId==='atlas'?tr('Завершение отчёта','End of report'):tr('Следующая глава','Next chapter'));
    add(wording,'strong','',nextId==='atlas'?backName:names[nextId]);icon(b,'M4 12h15m-6-6 6 6-6 6');
    const home=el.querySelector('.home');if(home)home.onclick=()=>go('cover');
  }
  const nav=modal.querySelector('nav');nav.replaceChildren();nav.setAttribute('aria-label',chapterName);
  const tocTitle=modal.querySelector('strong');tocTitle.textContent=tr('Содержание','Contents'); modal.setAttribute('aria-label',tocTitle.textContent);
  modal.querySelector('button').ariaLabel=tr('Закрыть','Close');
  modal.onclick=e=>{if(e.target===modal)modal.close()};
  for(const id of ['cover','atlas',...chapterIds]){
    const b=button(nav,names[id],()=>{modal.close();go(id)},'atlas-menu-row');b.dataset.atlasRoute=id;
    b.dataset.number=id==='cover'?'◌':id==='atlas'?'≡':pad(slice(id));
    icon(b,'M6 12h12m-5-5 5 5-5 5');tocButtons.push(b);
  }
  let current=null,scrollIndex=0;
  function go(id,initial=false){
    if(!views.has(id))return;
    if(id===current){ if(!initial&&id==='atlas')window.scrollTo({top:0,behavior:'instant'});return; }
    const before=current;
    if(before==='atlas')scrollIndex=window.scrollY;
    if(before && views.get(before)?.contains(document.activeElement))document.activeElement.blur();
    current=id;root.dataset.atlasView=id;
    const onCover=id==='cover', onIndex=id==='atlas';
    cover.inert=!onCover;if(onCover)cover.removeAttribute('aria-hidden');else cover.setAttribute('aria-hidden','true');
    for(const [key,el] of views)if(key!=='cover')el.hidden=key!==id;
    const active=views.get(id);
    rail.hidden=onCover||onIndex;back.hidden=onCover||onIndex;share.hidden=onCover;snow.hidden=!onCover||snow.disabled;
    q('header').hidden=false;
    const label=contents.querySelector('span');label.textContent=chapterName;
    contents.dataset.index=onCover||onIndex?'':pad(slice(id))+'/'+pad(chapterIds.length);
    contents.ariaLabel=tr('Содержание. ','Contents. ')+names[id];contents.setAttribute('aria-haspopup','dialog');
    for(const b of [...tocButtons,...routeButtons]){
      if(b.dataset.atlasRoute===id)b.setAttribute('aria-current','page');else b.removeAttribute('aria-current');
    }
    const heading=onCover?cover.querySelector('h1'):active.querySelector('h2');
    heading.tabIndex=-1;
    const restore=onIndex&&before&&before!=='cover'&&atlasButtons.has(before);
    if(!initial){
      const target=restore?atlasButtons.get(before):heading;
      target.focus({preventScroll:true});
      if(restore){
        window.scrollTo({top:scrollIndex,behavior:'instant'});
        const rect=target.getBoundingClientRect();
        if(rect.top<65||rect.bottom>innerHeight)target.scrollIntoView({block:'center',behavior:'instant'});
      }else window.scrollTo({top:0,behavior:'instant'});
      active.classList.remove('atlas-arrive');
      if(!onCover){void active.offsetWidth;active.classList.add('atlas-arrive')}
    }
    document.dispatchEvent(new CustomEvent('atlas:view',{detail:{id,heading}}));
  }
  contents.onclick=()=>{if(!modal.open)modal.showModal()};
  const entry=q('#status .pill');entry.onclick=()=>go('atlas');
  entry.replaceChildren(document.createTextNode(tr('Открыть обзор','Open overview')));icon(entry,'M4 12h15m-6-6 6 6-6 6');
  q('#status small').textContent=tr('Итоги и главы за ','Highlights and chapters for ')+d.year;
  document.addEventListener('atlas:navigate',e=>{const id=e.detail?.id;if(id==='atlas'||id==='cover')go(id)});
  go('cover',true);
}

function render(d){
  const v=new Proxy(d.totals,{get:(obj,key)=>obj[key]??0})
  titles.push(tr('Итоги года','Year in review'))
  q('h1').textContent=d.year
  q('.title p').textContent=tr('Твой год в Telegram','Your year on Telegram')
  const status=q('#status')
  status.replaceChildren()
  const next=button(status,tr('Смотреть итоги','Explore my year'),()=>q('#messages').scrollIntoView(),'pill')
  icon(next,'M12 4v16m-7-7 7 7 7-7')
  add(status,'small','',tr('или листай вниз','or scroll down'))
  for(const page of [messages,calendar,rhythm,dialogues,media,automation,finale])page(d,v)
  postcard(d,v)
  mountYearAtlas(d,v)
}

function recapAccountHint(){try{const id=window.Telegram?.WebApp?.initDataUnsafe?.user?.id;return Number.isSafeInteger(id)?id:null}catch(_){return null}}
function protectResumedReport(d,original) {
  const root=document.documentElement;
  const from=Date.UTC(d.year,11,1)-d.offset*3600000, cutoff=Date.UTC(d.year+1,0,11)-d.offset*3600000;
  const started=Date.now(), clockTrusted=started>=from && started<cutoff;
  let parked=false,reloading=false,priorFocus=null;
  function mask(){if(reloading)return;if(!parked)priorFocus=document.activeElement;parked=true;root.setAttribute('data-recap-parked','')}
  function resume(force=false){
    if(reloading || (!parked && !force) || document.hidden || app?.isActive===false)return;
    const hint=recapAccountHint(),now=Date.now();
    const expired=clockTrusted && now>=cutoff;
    if(hint===original && !expired){
      parked=false;root.removeAttribute('data-recap-parked');
      if(document.activeElement===document.body && priorFocus?.isConnected && priorFocus!==document.body)priorFocus.focus({preventScroll:true});
      priorFocus=null;return;
    }
    reloading=true;parked=false;
    for(const dlg of document.querySelectorAll('dialog[open]'))dlg.close();
    for(const el of document.querySelectorAll('#postcard img,#postcard a')){el.removeAttribute('src');el.removeAttribute('href')}
    for(const node of document.querySelectorAll('#atlas,.chapter,.atlas-rail'))node.replaceChildren();
    const notice=document.createElement('div');notice.className='recap-private-notice';const status=document.createElement('p');status.setAttribute('role','status');
    status.textContent=tr('Сеанс изменился. Если сводка не откроется, откройте её заново в Telegram.','Your session changed. If the recap does not open, reopen it in Telegram.');
    const retry=document.createElement('button');retry.type='button';retry.textContent=tr('Обновить','Reload');
    const reload=()=>{try{location.reload()}catch(_){}};retry.onclick=reload;notice.append(status,retry);document.body.append(notice);
    root.setAttribute('data-recap-parked','');retry.focus({preventScroll:true});
    if(hint!==null)reload();
  }
  document.addEventListener('visibilitychange',()=>document.hidden?mask():resume());
  window.addEventListener('pagehide',e=>{if(e.persisted)mask()});
  window.addEventListener('pageshow',e=>{if(e.persisted)resume(true)});
  window.addEventListener('focus',()=>resume());
  try{app?.onEvent?.('deactivated',mask);app?.onEvent?.('activated',()=>resume());}catch(_){}
  if(document.hidden || app?.isActive===false)mask();
}

function load(){
  const requestHint=recapAccountHint();
  const status=q('#status')
  q('.title p').textContent=tr('Итоги года','Year in review'); status.textContent=tr('Собираем итоги…','Gathering your year…')
  function failure(retry){
    status.textContent=retry?tr('Не удалось получить итоги.','Could not load your year.'):tr('Итоги доступны владельцу в Telegram с 1 декабря по 10 января.','Open in Telegram as the owner from December 1 through January 10.')
    const note=status.textContent; status.replaceChildren(); add(status,'p','status-note',note); if(retry){const again=button(status,tr('Повторить','Try again'),()=>{if(again.isConnected&&!again.disabled){again.disabled=true;load()}},'pill')}
  }
  if(!app?.Serverless?.call)return failure(false)
  let pending=true
  function done(error,data){
    if(!pending)return
    pending=false
    clearTimeout(timeout)
    if(error||!data)return failure(Boolean(error))
    const checked=reviewSnapshot(data); if(!checked)return failure(true); if(recapAccountHint()!==requestHint)return failure(false); render(checked); protectResumedReport(checked,requestHint)
  }
  const timeout=setTimeout(()=>done(true),15000)
  try{app.Serverless.call('Feroku_Statistics',{},done)}catch(e){done(true)}
}
document.documentElement.lang=locale
q('#snow').ariaLabel=tr('Снег','Snow')
winter(q('#landscape'),q('#snow'))
app?.ready?.()
;(() => {
  if (!app || app.isFullscreen) return;
  const expand = () => { try { app.expand?.(); } catch (_) {} };
  const failed = () => { app.offEvent?.("fullscreenFailed", failed); expand(); };
  try {
    if (!app.isVersionAtLeast?.("8.0") || typeof app.requestFullscreen !== "function") return expand();
    app.onEvent?.("fullscreenFailed", failed);
    app.requestFullscreen();
  } catch (_) { failed(); }
})();
app?.setHeaderColor?.('#0b0b0b')
load()
