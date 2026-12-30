const $ = id => document.getElementById(id)
const html = value => String(value ?? '—').replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;')
const number = (n, digits=4) => n == null ? '—' : n.toLocaleString('en-US',{maximumFractionDigits:digits})
const clock = ms => ms ? new Date(ms).toISOString().slice(11,19) : '—'
const scaled = (value,unit) => value == null ? null : value * Number(unit || 1)
const status = (ok, yes, no) => '<span class="'+(ok?'buy':'warn')+'">'+(ok?yes:no)+'</span>'
const sourceLabel = {mock:'合成行情',synthetic:'合成录制',binance_spot:'Binance 现货',external_snapshot:'外部快照'}
let mode='live', symbol='', feed, epoch=0, latest, seenAt=0
const series = new Map()

function observe(v, time) {
  let h = series.get(v.symbol)
  if (!h) {
    h={samples:[], log:[]}
    series.set(v.symbol,h)
  }
  const prior=h.last
  const log = (at,label) => h.log.unshift([at,label])
  const breakLine = !v.valid || v.time_reversed || (prior && (prior.sync_round!==v.sync_round ||
    prior.active_connection!==v.active_connection || prior.gap_count!==v.gap_count))
  if (breakLine && h.samples.at(-1)) h.samples.push(null)
  if (prior?.gap_count !== v.gap_count && v.gaps?.length) {
    const gap=v.gaps.at(-1)
    log(gap.receive_ms,'行情缺口 '+gap.first+'–'+gap.last+' · 最后可信 L '+gap.L)
  }
  if (!prior || prior.valid!==v.valid || breakLine && v.valid)
    log(time, v.valid ? '盘口已同步 · L '+v.L : '盘口不可用 · '+(v.reason||'等待快照'))
  if (prior?.recording!==v.recording && v.recording)
    log(time,v.recording==='recording'?'录制正常':'录制中断 · '+v.recording_error)
  if (v.valid && (prior?.version!==v.version || v.sample_ms!==prior?.sample_ms))
    h.samples.push(v)
  h.last=v
  if (h.samples.length>240) h.samples.splice(0,h.samples.length-240)
  h.log.length=Math.min(h.log.length,40)
  return h
}

function drawDepth(v, sides) {
  if (!v.valid || !sides.every(side=>side.length)) {
    $('depth').innerHTML='<div class="empty">等待可信的双边盘口</div>'
    return
  }
  const w=Math.max(280,$('depth').clientWidth-32), height=205
  const prices=sides.flat().map(point=>point.price)
  const lo=Math.min(...prices), hi=Math.max(...prices)
  const peak=Math.max(...sides.flat().map(point=>point.sum))
  const x=p=>52+(w-90)*(p-lo)/(hi-lo||1)
  const y=q=>175-158*q/(peak||1)
  let graph=''
  for (let i=0;i<=4;i++) {
    const yPos=y(peak*i/4)
    graph+='<path d="M52 '+yPos+' H'+(w-38)+'" stroke="var(--line)" stroke-dasharray="3 4"/>'+
      '<text x="45" y="'+(yPos+4)+'" text-anchor="end">'+number(peak*i/4,2)+'</text>'
  }
  const ticks=w<500?2:4
  for (let i=0;i<=ticks;i++) {
    const price=lo+(hi-lo)*i/ticks
    graph+='<text x="'+x(price)+'" y="198" text-anchor="middle">'+number(price,5)+'</text>'
  }
  sides.forEach((rows,i)=>{
    const color=i?'var(--sell)':'var(--buy)'
    let d='M'+x(rows[0].price)+' 175'
    for (const point of rows) d+=' H'+x(point.price)+' V'+y(point.sum)
    graph+='<path d="'+d+' V175 Z" fill="'+color+'" opacity=".15"/><path d="'+d+'" fill="none" stroke="'+color+'" stroke-width="2"/>'
  })
  $('depth').innerHTML='<svg role="img" aria-label="累计数量与价格" viewBox="0 0 '+w+' '+height+'">'+graph+'</svg>'
}

function spark(samples,key,color) {
  const values=samples.map(row=>row?.[key]).filter(Number.isFinite)
  if (!values.length) return '<svg aria-hidden="true"></svg>'
  const lo=Math.min(...values), hi=Math.max(...values)
  let path='',start=true
  samples.forEach((row,i)=>{
    const n=row?.[key]
    if (n==null) {start=true;return}
    const y=hi===lo?24:44-40*(n-lo)/(hi-lo)
    path+=(start?' M':' L')+(i*300/Math.max(samples.length-1,1))+' '+y
    start=false
  })
  return '<svg aria-hidden="true" viewBox="0 0 300 48" preserveAspectRatio="none"><path d="'+path+
    '" stroke="'+color+'" fill="none" stroke-width="1.8" vector-effect="non-scaling-stroke"/></svg>'
}

function renderBook(v,h) {
  const price=n=>number(scaled(n,v.tick),9)
  const size=n=>number(scaled(n,v.step),9)
  const sides=['bids','asks'].map(key=>{
    let total=0
    return (v.valid?v[key]||[]:[]).map(([p,q],i)=>{
      total+=q
      return {price:scaled(p,v.tick),qty:size(q),sum:scaled(total,v.step),index:i+1}
    })
  })
  const max=Math.max(1,...sides.flat().map(point=>point.sum))
  sides.forEach((rows,i)=>{
    const htmlRows = rows.map(row=>'<div class="row '+(i?'sell':'buy')+'" style="--fill:'+row.sum/max*100+'%">'+
      '<span>'+(i?'卖':'买')+row.index+'</span><span>'+number(row.price,9)+'</span><span>'+row.qty+
      '</span><span>'+number(row.sum,9)+'</span></div>')
    $(i?'asks':'bids').innerHTML=(i?htmlRows.reverse():htmlRows).join('')||'<div class="empty">暂无可信档位</div>'
  })
  $('mid').innerHTML='<b>'+(v.valid?price(v.mid_price):'—')+'</b><span>中间价 · 价差 '+(v.valid?price(v.spread):'—')+'</span>'
  $('latest').textContent='最近有效 '+clock(v.last_valid_ms || (v.valid?v.receive_ms:null))+' UTC'
  $('position').textContent='记录 #'+(v.record??'—')+' · 更新 ID '+(v.L??'—')+' · 轮次 '+(v.sync_round??'—')
  drawDepth(v,sides)
  const points=h.samples
  $('features').innerHTML=[
    ['mid_price','中间价','var(--focus)'],['spread','买卖价差','var(--buy)'],
    ['imbalance5','前五档不平衡度','#bd9bff'],['avg_spread_60s','60 秒平均价差','#f7b666']
  ].map(([key,title,color])=>{
    const value=v.valid?v[key]:null
    const label=value==null?'—':key==='imbalance5'?number(value*100,2)+'%':price(value)
    const caption=value==null?(key==='avg_spread_60s'&&v.warming?'预热中':'暂无有效值'):key==='imbalance5'?'买卖量占比':'USDT'
    const sampleTime=row=>clock(row?.feature_event_ms || row?.sample_ms)
    return '<div class="feature"><div>'+title+'<span>'+caption+'</span></div><b>'+label+'</b>'+
      spark(points,key,color)+'<small>'+sampleTime(points[0])+'<span>'+sampleTime(points.at(-1))+'</span></small></div>'
  }).join('')
  $('timeline').innerHTML=h.log.map(([at,note])=>'<li><time>'+clock(at)+' UTC</time>'+html(note)+'</li>').join('')
  const errors=[]
  if (!v.valid) errors.push('盘口已失效，暂停报价 · '+(v.reason||'等待同步'))
  if (v.recording==='interrupted') errors.push('录制中断 · '+v.recording_error+' · 未确认 '+v.recording_missing+' 条')
  $('alert').textContent=errors.join('　')
  $('alert').hidden=!errors.length
}

function showLive(frame) {
  if (frame.mode!=='live' || mode!=='live') return
  if (latest?.task_id===frame.task_id && latest.revision>=frame.revision) return
  if (latest?.task_id!==frame.task_id) series.clear()
  latest=frame
  seenAt=Date.now()
  if (!frame.symbols.some(v=>v.symbol===symbol)) symbol=frame.symbols[0].symbol
  $('link').textContent='已连接'
  $('link').className='buy'
  $('task').textContent=frame.task_id
  $('clock').textContent=clock(frame.now_ms)+' UTC'
  $('source').textContent=sourceLabel[frame.symbols[0].source]
  $('disk').textContent=frame.free_bytes==null?'磁盘余量未知':'磁盘可用 '+number(frame.free_bytes/2**30,1)+' GiB'
  for (const v of frame.symbols) observe(v,v.receive_ms||frame.now_ms)
  $('metrics').innerHTML=frame.symbols.map(v=>'<tr><td>'+html(v.symbol)+'</td><td>'+
    status(v.connected??(v.type!=='disconnect'&&v.record),'在线','等待')+'</td><td>'+status(v.valid,'已同步','失效')+
    '</td><td>'+status(v.recording==='recording','正常','中断')+'</td><td>'+status(v.feature_ready,'就绪',v.warming?'预热':'缺失')+
    '</td><td>'+number(v.rate,1)+'</td><td>'+number(v.processing_p50_us)+' / '+number(v.processing_p99_us)+
    '</td><td>'+number(v.market_queue)+' / '+number(v.disk_queue)+'</td><td>'+
    (v.persist_lag_ms==null?number(v.lag_records)+' 条':number(v.persist_lag_ms)+' ms')+'</td><td>'+number(v.reconnects)+'</td></tr>').join('')
  if (!$('symbols').childElementCount || $('symbols').childElementCount!==frame.symbols.length)
    $('symbols').innerHTML=frame.symbols.map(v=>'<button>'+html(v.symbol)+'</button>').join('')
  selectSymbol(symbol)
}

function selectSymbol(next) {
  if (!latest || !series.has(next)) return
  symbol=next
  for (const button of $('symbols').children) button.setAttribute('aria-pressed',button.textContent===symbol)
  const h=series.get(symbol)
  renderBook(h.last,h)
}
$('symbols').onclick=event=>{if (event.target.matches('button')) selectSymbol(event.target.textContent)}

function disconnect() {
  seenAt=0
  $('link').textContent='重连中'
  $('link').className='warn'
  $('metrics').replaceChildren()
  $('symbols').replaceChildren()
  latest=null
  series.clear()
  renderBook({valid:false,reason:'看板连接中断'},{samples:[],log:[]})
}

async function connect() {
  const generation=++epoch
  feed?.close()
  function retry() {
    if (generation!==epoch) return
    feed?.close()
    disconnect()
    setTimeout(()=>{if (generation===epoch) connect()},1000)
  }
  try {
    const res=await fetch('/api/live',{cache:'no-store',signal:AbortSignal.timeout(3000)})
    if (!res.ok) throw Error()
    const frame=await res.json()
    if (generation!==epoch) return
    showLive(frame)
    feed=new EventSource('/events')
    feed.onmessage=e=>{if (generation===epoch) showLive(JSON.parse(e.data))}
    feed.onerror=retry
  } catch { retry() }
}
setInterval(()=>{if (seenAt && Date.now()-seenAt>2500){disconnect();connect()}},500)
window.onresize=()=>{if (mode==='live') selectSymbol(symbol)}
connect()
