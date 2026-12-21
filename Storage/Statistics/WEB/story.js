const app = window.Telegram?.WebApp
const ru = (app?.initDataUnsafe?.user?.language_code || navigator.language).startsWith('ru')
const locale = ru ? 'ru-RU' : 'en-US'
const tr = (r,e) => ru ? r : e
const q = s => document.querySelector(s)
const fmt = n => Number(n || 0).toLocaleString(locale,{maximumFractionDigits:1})
const sum = list => list.reduce((a,b)=>a+b,0)
const pad = n => String(n).padStart(2,'0')
const hour = h => pad(h)+':00'
const peak = a => a.indexOf(Math.max(...a))
const dateLabel = (d,options={day:'numeric', month:'long'}) => d.toLocaleDateString(locale,options)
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
  add(label,'span','',String(titles.length-1).padStart(2,'0')+' / '+name)
  const sky=add(label,'div','ridge')
  const seed=titles.length
  const waves=[0,1,2].map(j=>{
    let path='M0 50'
    for(let i=0;i<=200;i++){
      const y=24+7*j+7*Math.sin(i/30+seed+j*3)+4*Math.cos(i/13+j+seed)+Math.sin(i*7+seed)*1.3
      path+='L'+i+' '+y.toFixed(1)
    }
    return '<path d="'+path+'V50Z" fill="rgb('+[69,44,23][j]+' '+[72,46,24][j]+' '+[76,49,26][j]+')" stroke="#ffffff55" stroke-width=".6"/>'
  })
  sky.innerHTML='<svg viewBox="0 0 200 50" aria-hidden="true"><circle cx="'+(45+seed*11)+'" cy="17" r="10" fill="#efefef"/>'+waves.join('')+'</svg>'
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
  const links=pages.map((page,i)=>{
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
    q('#contents span').textContent=titles[index]
    q('#contents').ariaLabel=tr('Все главы. ','All chapters. ')+titles[index]
  }
  addEventListener('scroll',()=>{if(!queued){queued=true;requestAnimationFrame(update)}},{passive:true})
  addEventListener('resize',update)
  update()
}
function messages(d,v){
  const body=chapter('messages',tr('Переписка','Messages'),tr('Год в сообщениях','A year in messages'),
    tr('Проведи по графику, чтобы увидеть сообщения за день или неделю.','Slide along the chart to explore each day or week.'))
  pair(body,[tr('Отправлено','Sent'),v.messages],[tr('Получено','Received'),v.incoming])
  const labels=tr(['Недели','Дни'],['Weeks','Days'])
  tabs(body,labels,(panel,mode)=>{
    const data=[],first=[]
    d.series.forEach(([out,incoming],i)=>{
      if(!i||mode||new Date(d.year,0,i+1).getDay()===1){
        data.push([0,0])
        first.push(i)
      }
      data[data.length-1][0]+=out
      data[data.length-1][1]+=incoming
    })
    const max=Math.max(1,...data.flat())
    const graph=add(panel,'div','plot')
    const grid=Array.from({length:5},(_,i)=>'<path d="M0 '+i*45+'H360" stroke="#ffffff21" stroke-dasharray="2 5"/>').join('')
    const curves=[1,0].map(k=>{
      const coords=data.map((a,i)=>[i*360/(data.length-1),180-a[k]*172/max].map(n=>n.toFixed(2)).join(',')).join(' ')
      const color=k?'#8f99a4':'#ffffff'
      return '<linearGradient id="fill'+k+'" x2="0" y2="1"><stop stop-color="'+color+'" stop-opacity=".64"/><stop offset="1" stop-color="'+color+'" stop-opacity=".04"/></linearGradient><polygon points="0,180 '+coords+' 360,180" fill="url(#fill'+k+')"/><polyline points="'+coords+'" stroke="'+color+'" stroke-width=".92" fill="none"/>'
    }).join('')
    graph.innerHTML='<svg viewBox="0 0 360 180" aria-hidden="true">'+grid+curves+'<g><path d="M0 0v180" stroke="#fff" opacity=".8"/><circle r="4" fill="white"/><circle r="3" fill="#aaa" stroke="white"/></g></svg>'
    const slider=add(graph,'input')
    slider.type='range'
    slider.min=0
    slider.max=data.length-1
    slider.value=peak(data.map(a=>a[0]))
    slider.ariaLabel=labels[mode]
    const caption=add(panel,'div','legend')
    const day=add(caption,'span'),value=add(caption,'strong')
    function select(){
      const n=+slider.value
      const marker=graph.querySelector('g')
      marker.setAttribute('transform','translate('+n*360/(data.length-1)+' 0)')
      marker.querySelectorAll('circle').forEach((el,k)=>el.setAttribute('cy',180-data[n][k]*172/max))
      day.textContent=dateLabel(new Date(d.year,0,first[n]+1))
      if(!mode)day.textContent+=' - '+dateLabel(new Date(d.year,0,first[n+1]||d.series.length))
      value.textContent=fmt(data[n][0])+' / '+fmt(data[n][1])
      slider.setAttribute('aria-valuetext',day.textContent+' '+value.textContent)
    }
    slider.oninput=select
    select()
    legend(panel)
  })
  if(d.previous)add(body,'p','note',tr('Отправлено за тот же период год назад: ','Sent in the same period last year: ')+fmt(d.previous))
  if(Object.keys(d.undated).length)add(body,'p','note',tr('Старые счётчики входят в итоги. На графиках только записи с датами.','Totals include older counters. Charts show dated activity only.'))
  const total=v.messages+v.incoming
  lines(body,[
    [tr('Твоя доля сообщений','Your share'),average(v.messages*100,total,'%')],
    [tr('Ответы','Replies'),v.replies],[tr('Пересылки','Forwards'),v.forwards],[tr('Правки','Edits'),v.edits],
    [tr('Время до ответа','Average reply time'),v.answered?duration(v.reply_s/v.answered):tr('Нет данных','No data')]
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
  pair(body,[tr('Дней с сообщениями','Active days'),d.active],[tr('Дней подряд, рекорд','Longest streak'),d.longest])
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
  const first=new Date(d.year,0,1)
  function show(m){
    month=m
    prev.disabled=!m
    next.disabled=m===last
    const start=new Date(d.year,m,1)
    const offset=Math.round((start-first)/86400000)
    const days=new Date(d.year,m+1,0).getDate()
    const counts=d.series.slice(offset,offset+days)
    label.textContent=dateLabel(start,{month:'long'})+' · '+fmt(d.months[m])
    grid.replaceChildren()
    for(const s of tr('Пн Вт Ср Чт Пт Сб Вс','Mo Tu We Th Fr Sa Su').split(' '))add(grid,'small','',s)
    for(let i=0;i<(start.getDay()+6)%7;i++)add(grid,'span')
    const index=peak(counts.map(a=>a[0]))
    for(let i=0;i<days;i++){
      const n=counts[i]?.[0]||0
      const amount=Math.sqrt(n/(d.peak||1))
      const b=button(grid,i+1,()=>{
        grid.querySelectorAll('button').forEach(k=>k.setAttribute('aria-pressed',String(k===b)))
        day.textContent=dateLabel(new Date(d.year,m,i+1))
        sent.textContent=tr('Отправлено ','Sent ')+fmt(n)
      })
      b.disabled=!counts[i]
      b.style.background='rgba(255,255,255,'+(.03+amount*.94)+')'
      b.style.color=amount>.44?'#08090a':'#fff'
      if(i===index)b.click()
    }
  }
  show(month)
  lines(body,[
    [tr('Лучший день','Best day'),d.best?dateLabel(dateOf(d.best))+' · '+fmt(d.peak):tr('Нет записей','No entries')],
    [tr('Дней подряд на конец периода','Streak at period end'),d.streak]
  ])
}
function rhythm(d){
  const h=peak(d.hours)
  const body=chapter('rhythm',tr('Ритм','Rhythm'),tr('Твой ритм','Your rhythm'),sum(d.hours)?
    tr('Чаще всего ты писал с ','Your busiest hour was ')+hour(h)+tr(' до ',' to ')+hour((h+1)%24)+'.':
    tr('Нет сообщений с отметкой времени.','No timestamped messages.'))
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
      const height=7+55*n/max
      return '<g transform="rotate('+i*15+' 180 180)"><rect x="174" y="'+(81-height)+'" width="12" height="'+height+'" rx="6"/><path d="M180 87v4" stroke="#999"/></g>'
    }).join('')
    dial.innerHTML='<svg viewBox="0 0 360 360"><circle cx="180" cy="180" r="85" fill="none" stroke="#ffffff22"/>'+spokes+'</svg>'
    const center=add(dial,'div','center')
    const time=add(center,'strong'),count=add(center,'small')
    function select(i){
      range.value=i
      time.textContent=hour(i)
      count.textContent=tr('Отправлено ','Sent ')+fmt(entries[i])
      dial.querySelectorAll('rect').forEach((bar,j)=>bar.setAttribute('fill',i===j?'#fff':'rgba(217,222,230,'+(.14+.55*entries[j]/max)+')'))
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
    select(peak(entries))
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
    add(panel,'p','note',tr('Названия остаются на устройстве. Показаны отправленные сообщения.','Names stay private. Counts show sent messages.'))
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
  const body=chapter('automation',tr('Юзербот','Userbot'),tr('Год с Feroku','Your year with Feroku'))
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
    [tr('Запуски Feroku','Feroku launches'),v.starts],[tr('Время работы','Uptime'),duration(v.seconds)]
  ])
}
function finale(d,v){
  const body=chapter('final',tr('Итоги','Summary'),tr('Вот таким был твой ','That was your ')+d.year,
    dateLabel(dateOf(d.start))+' / '+dateLabel(dateOf(d.end)))
  const total=v.messages+v.incoming
  pair(body,[tr('Всего сообщений','Total messages'),total],[tr('Дней на связи','Active days'),d.active])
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
function postcard(d,v){
  const modal=q('#postcard')
  modal.querySelector('button').ariaLabel=tr('Закрыть','Close')
  const image=modal.querySelector('img')
  const link=modal.querySelector('a')
  link.download='Feroku-'+d.year+'.png'
  link.textContent=tr('Сохранить PNG','Save PNG')
  modal.querySelector('small').textContent=tr('Можно также зажать открытку для сохранения.','You can also press and hold the image to save it.')
  q('#share').ariaLabel=tr('Создать открытку','Create postcard')
  q('#share').onclick=async()=>{
    if(!image.src){
      await document.fonts.ready
      const canvas=document.createElement('canvas')
      winter(canvas,null,true)
      const g=canvas.getContext('2d')
      g.fillStyle='white'
      g.textAlign='center'
      function write(text,y,font,x=216,max=400){
        g.font=font
        g.fillText(text,x,y,max)
      }
      write('Feroku',75,'600 19px Manrope')
      write(d.year,215,'500 155px Story')
      write(tr('Мой год в Telegram','My year on Telegram'),259,'500 22px Manrope')
      const data=[[v.messages,tr('Отправлено','Sent')],[d.active,tr('Дней на связи','Active days')],[v.active,tr('Диалоги','Chats')]]
      data.forEach(([n,label],i)=>{
        write(fmt(n),682,'600 27px Manrope',78+138*i,122)
        write(label,707,'500 14px Manrope',78+138*i,123)
      })
      image.alt=data.map(([n,label])=>label+' '+fmt(n)).join(', ')
      link.href=image.src=canvas.toDataURL('image/png')
    }
    if(!modal.open)modal.showModal()
  }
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
  navigation()
}
function load(){
  const status=q('#status')
  status.textContent=tr('Собираем итоги…','Gathering your year…')
  function failure(retry){
    status.textContent=retry?tr('Не удалось получить итоги.','Could not load your year.'):tr('Итоги доступны владельцу в Telegram с 1 декабря по 10 января.','Open in Telegram as the owner from December 1 through January 10.')
    if(retry)button(status,tr('Повторить','Try again'),load,'pill')
  }
  if(!app?.Serverless?.call)return failure(false)
  let pending=true
  function done(error,data){
    if(!pending)return
    pending=false
    clearTimeout(timeout)
    if(error||!data)return failure(Boolean(error))
    render(data)
  }
  const timeout=setTimeout(()=>done(true),15000)
  try{app.Serverless.call('Feroku_Statistics',{},done)}catch(e){done(true)}
}
document.documentElement.lang=locale
q('#snow').ariaLabel=tr('Снег','Snow')
winter(q('#landscape'),q('#snow'))
app?.ready?.()
app?.expand?.()
app?.setHeaderColor?.('#090a0b')
load()
