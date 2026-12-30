const $ = id => document.getElementById(id)
const html = value => String(value ?? '—').replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;')
const number = (n, digits=4) => n == null ? '—' : n.toLocaleString('en-US',{maximumFractionDigits:digits})
const clock = ms => ms!=null ? new Date(ms).toISOString().slice(11,19) : '—'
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
  const breakLine = !v.valid || v.time_reversed || v.recording_gap_first && v.record!==prior?.record || (prior && (prior.sync_round!==v.sync_round ||
    prior.active_connection!==v.active_connection || prior.gap_count!==v.gap_count))
  if ((breakLine || v.sample_ms!=null && v.record!==prior?.record) && h.samples.at(-1)) h.samples.push(null)
  if (prior?.gap_count !== v.gap_count && v.gaps?.length) {
    const gap=v.gaps.at(-1)
    log(gap.receive_ms,'行情缺口 '+gap.first+'–'+gap.last+' · 最后可信 L '+gap.L)
  }
  if (!prior || prior.valid!==v.valid || breakLine && v.valid)
    log(time, v.sample_ms!=null ? '外部快照 · '+v.snapshot_id : v.valid ? '盘口已同步 · L '+v.L : '盘口不可用 · '+(v.reason||'等待快照'))
  if (prior?.recording!==v.recording && v.recording)
    log(time,v.recording==='recording'?'录制正常':'录制中断 · '+v.recording_error)
  if (v.valid && (prior?.version!==v.version || v.sample_ms!=null && v.record!==prior?.record))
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
    const average=scaled(value,v.tick)
    const label=value==null?'—':key==='imbalance5'?number(value*100,2)+'%':
      key==='avg_spread_60s'?number(average,average>=0.001?4:9):price(value)
    const caption=value==null?(key==='avg_spread_60s'&&v.warming?'预热中':'暂无有效值'):key==='imbalance5'?'买卖量占比':'USDT'
    const sampleTime=row=>clock(row?.feature_event_ms || row?.sample_ms)
    return '<div class="feature"><div>'+title+'<span>'+caption+'</span></div><b>'+label+'</b>'+
      spark(points,key,color)+'<small>'+sampleTime(points[0])+'<span>'+sampleTime(points.at(-1))+'</span></small></div>'
  }).join('')
  $('timeline').innerHTML=h.log.map(([at,note])=>'<li><time>'+clock(at)+' UTC</time>'+html(note)+'</li>').join('')
  const errors=[]
  if (!v.valid) errors.push('盘口已失效，暂停报价 · '+(v.reason||'等待同步'))
  if (!v.valid && v.unknown) errors.push('录制缺口 #'+v.unknown.join('–')+' · 下一位置 #'+(v.next_valid_record??'未知'))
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
    if (mode!=='live') {
      await connectOffline(generation,retry)
      return
    }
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
window.onresize=()=>selectSymbol(symbol)

let registry, taskId
const stateLabel={starting:'读取中',paused:'已暂停',running:'播放中',done:'已结束',stopped:'已停止',failed:'失败'}
function warn(text='') {
  $('warning').textContent=text
  $('warning').hidden=!text
}
function resetBook() {
  latest=null
  seenAt=0
  series.clear()
  $('source').textContent=''
  $('link').textContent='正在连接'
  $('progress').hidden=$('controls').hidden=true
  renderBook({valid:false},{samples:[],log:[]})
  $('alert').hidden=true
}
function chooseMode(next) {
  mode=next
  localStorage.setItem('tick.mode',mode)
  for (const button of document.querySelectorAll('[data-mode]'))
    button.setAttribute('aria-pressed',button.dataset.mode===mode)
  $('selection').hidden=$('operations').firstElementChild.hidden=mode!=='live'
  $('offline').hidden=mode==='live'
  taskId=localStorage.getItem('tick.'+mode)
  resetBook()
  warn()
  connect()
}
for (const button of document.querySelectorAll('[data-mode]'))
  button.onclick=()=>chooseMode(button.dataset.mode)

function dataset() {return registry.datasets.find(d=>d.id===$('dataset').value)}
function selectDataset() {
  const current=dataset()
  $('create').disabled=!current
  $('from').disabled=$('to').disabled=!current
  if (!current) {
    $('ranges').textContent='暂无可回放的登记数据。请在本机登记已封存的深度录制或 L2 快照 CSV。'
    return
  }
  for (const key of ['from','to']) {
    $(key).min=current.from
    $(key).max=current.to
    $(key).value=current[key]
  }
  const notes=['可回放 '+current.from+'–'+current.to+' ms']
  if (current.samples) {
    notes[0]='仅可见 '+current.count+' 个采样点 · '+current.samples.slice(0,16).join('、')+(current.count>16?'…':'')+' ms'
  }
  if (current.unknown) notes.push('待确认尾段 #'+current.unknown[0]+'–'+(current.unknown[1]??'未知'))
  for (const [first,last] of current.recording_gaps||[]) notes.push('录制缺口 #'+first+'–'+last)
  for (const gap of current.gaps||[]) notes.push('行情缺口 #'+gap.record+' · 更新 '+gap.first+'–'+gap.last)
  $('ranges').textContent=notes.join('　｜　')
}
$('dataset').onchange=selectDataset

function showJob(frame) {
  if (mode!==frame.mode || frame.task_id!==taskId || frame.symbol!==symbol) return
  if (latest?.revision>=frame.revision) return
  latest=frame
  seenAt=Date.now()
  $('link').textContent='已连接'
  $('link').className='buy'
  $('source').textContent=sourceLabel[registry.datasets.find(d=>d.id===frame.dataset)?.source]||'历史数据'
  $('controls').hidden=$('progress').hidden=false
  $('progress').textContent=frame.symbol+'　'+stateLabel[frame.state]+'　记录 #'+(frame.record??'—')+
    '　虚拟时间 '+(frame.record?frame.virtual_ms:'—')+' ms　区间 '+frame.from+'–'+frame.to+
    (frame.reason?'　'+(frame.reason==='user'?'手动停止':frame.reason):'')
  for (const field of $('controls').querySelectorAll('button,input,#speed'))
    field.disabled=!['paused','running','starting'].includes(frame.state)
  if (frame.speed!=null && document.activeElement!==$('speed')) $('speed').value=frame.speed
  if (frame.view) {
    const v=frame.view
    if (v.symbol!==symbol || v.task_id!==taskId || v.mode!==mode) return
    if (series.get(symbol)?.last?.record>v.record) series.clear()
    renderBook(v,observe(v,v.receive_ms))
  }
}

async function connectOffline(generation,retry) {
  const response=await fetch('/api/jobs',{cache:'no-store',signal:AbortSignal.timeout(3000)})
  if (!response.ok) throw Error()
  const state=await response.json()
  if (generation!==epoch) return
  registry=state
  warn(registry.rejected.map(d=>d.id+(d.type==='csv'?' 未通过 L2 快照校验，成交或 K 线无法重建深度。':' 无可用的封存深度。')).join('　'))
  const jobs=registry.jobs.filter(job=>job.mode===mode)
  const job=jobs.find(item=>item.task_id===taskId) || jobs.at(-1)
  $('dataset').replaceChildren(...registry.datasets.map(d=>new Option(d.symbol+' · '+d.id+(d.type==='csv'?' · 快照':''),d.id)))
  $('tasks').replaceChildren(...jobs.map(task=>new Option(task.symbol+' · '+task.dataset+' · '+task.task_id.slice(0,8),task.task_id)))
  if (job) $('dataset').value=job.dataset
  selectDataset()
  if (!job) {
    $('link').className='buy'
    $('link').textContent='已连接'
    return
  }
  taskId=job.task_id
  localStorage.setItem('tick.'+mode,taskId)
  symbol=job.symbol
  $('tasks').value=taskId
  $('target').min=job.from
  $('target').max=job.to
  $('target').value=job.virtual_ms||job.from
  showJob(job)
  feed=new EventSource('/events?task_id='+encodeURIComponent(taskId))
  feed.onmessage=e=>{if (generation===epoch) showJob(JSON.parse(e.data))}
  feed.onerror=retry
}

function openTask(id) {
  taskId=id
  resetBook()
  warn()
  connect()
}
$('tasks').onchange=()=>openTask($('tasks').value)

async function post(route,body) {
  const response=await fetch('/api/'+route,{method:'POST',headers:{'Content-Type':'application/json',
    'X-TickReplay-Session':registry.session},body:JSON.stringify(body),signal:AbortSignal.timeout(4000)})
  if (!response.ok) throw Error()
  return response.json()
}
$('plan').onsubmit=async event=>{
  event.preventDefault()
  const generation=epoch
  const current=dataset()
  $('create').disabled=true
  try {
    const job=await post('jobs',{mode,dataset:current.id,symbol:current.symbol,from:$('from').valueAsNumber,to:$('to').valueAsNumber})
    if (generation===epoch) openTask(job.task_id)
  } catch {
    if (generation===epoch) warn('未能确认创建结果。请刷新查看已有任务，检查登记数据、时间范围和会话。')
  } finally {if (generation===epoch) $('create').disabled=false}
}
async function control(action,value) {
  const generation=epoch
  warn()
  try {
    await post('control',{task_id:taskId,action,value})
    if (generation===epoch && action==='seek') series.clear()
  } catch {
    if (generation===epoch) warn('操作失败，请检查任务状态、时间范围和会话。')
  }
}
$('speed').onchange=()=>control('speed',$('speed').value)
for (const button of $('controls').querySelectorAll('button'))
  button.onclick=()=>control(button.dataset.action,button.dataset.action==='seek'?$('target').valueAsNumber:undefined)
chooseMode(localStorage.getItem('tick.mode')==='replay'?'replay':'live')
