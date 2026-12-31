const $ = id => document.getElementById(id)
const html = value => String(value ?? '—').replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;')
const number = (n, digits=4) => n == null ? '—' : n.toLocaleString('en-US',{maximumFractionDigits:digits})
const clock = ms => ms!=null ? new Date(ms).toISOString().slice(11,19) : '—'
const scaled = (value,unit) => value == null ? null : value * Number(unit || 1)
const status = (ok, yes, no) => '<span class="'+(ok?'buy':'warn')+'">'+(ok?yes:no)+'</span>'
const sourceLabel = {mock:'合成行情',synthetic:'合成录制',binance_spot:'Binance 现货',external_snapshot:'外部快照'}
let mode='live', symbol='', feed, epoch=0, latest, seenAt=0
const series = new Map()

function observe(view, time) {
  let symbolHistory = series.get(view.symbol)
  if (!symbolHistory) {
    symbolHistory={samples:[], log:[]}
    series.set(view.symbol,symbolHistory)
  }
  const prior=symbolHistory.last
  const log = (at,label) => symbolHistory.log.unshift([at,label])
  // 实时帧持续携带最近一次录制缺口，只有历史跨断档时才要断开走势。
  const discontinuity = view.record!==prior?.record && (view.time_reversed || mode!=='live' && view.recording_gap_first)
  const breakLine = !view.valid || discontinuity || (prior && (prior.sync_round!==view.sync_round ||
    prior.active_connection!==view.active_connection || prior.gap_count!==view.gap_count))
  if ((breakLine || view.sample_ms!=null && view.record!==prior?.record) && symbolHistory.samples.at(-1)) symbolHistory.samples.push(null)
  if (prior?.gap_count !== view.gap_count && view.gaps?.length) {
    const gap=view.gaps.at(-1)
    log(gap.receive_ms,'行情缺口 '+gap.first+'–'+gap.last+' · 最后可信 L '+gap.L)
  }
  if (!prior || prior.valid!==view.valid || breakLine && view.valid)
    log(time, view.sample_ms!=null ? '外部快照 · '+view.snapshot_id : view.valid ? '盘口已同步 · L '+view.L : '盘口不可用 · '+(view.reason||'等待快照'))
  if (prior?.recording!==view.recording && view.recording)
    log(time,view.recording==='disabled'?'压测时关闭录制':view.recording==='recording'?'录制正常':'录制中断 · '+view.recording_error)
  if (view.valid && (prior?.version!==view.version || view.sample_ms!=null && view.record!==prior?.record))
    symbolHistory.samples.push(view)
  symbolHistory.last=view
  if (symbolHistory.samples.length>240) symbolHistory.samples.splice(0,symbolHistory.samples.length-240)
  symbolHistory.log.length=Math.min(symbolHistory.log.length,40)
  return symbolHistory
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

function renderBook(view,symbolHistory) {
  const price=n=>number(scaled(n,view.tick),9)
  const size=n=>number(scaled(n,view.step),9)
  const sides=['bids','asks'].map(key=>{
    let total=0
    return (view.valid?view[key]||[]:[]).map(([p,q],i)=>{
      total+=q
      return {price:scaled(p,view.tick),qty:size(q),sum:scaled(total,view.step),index:i+1}
    })
  })
  const max=Math.max(1,...sides.flat().map(point=>point.sum))
  sides.forEach((rows,i)=>{
    const htmlRows = rows.map(row=>'<div class="row '+(i?'sell':'buy')+'" style="--fill:'+row.sum/max*100+'%">'+
      '<span>'+(i?'卖':'买')+row.index+'</span><span>'+number(row.price,9)+'</span><span>'+row.qty+
      '</span><span>'+number(row.sum,9)+'</span></div>')
    $(i?'asks':'bids').innerHTML=(i?htmlRows.reverse():htmlRows).join('')||'<div class="empty">暂无可信档位</div>'
  })
  $('mid').innerHTML='<b>'+(view.valid?price(view.mid_price):'—')+'</b><span>中间价 · 价差 '+(view.valid?price(view.spread):'—')+'</span>'
  $('latest').textContent='最近有效 '+clock(view.last_valid_ms || (view.valid?view.receive_ms:null))+' UTC'
  $('position').textContent='记录 #'+(view.record??'—')+' · 更新 ID '+(view.L??'—')+' · 轮次 '+(view.sync_round??'—')
  drawDepth(view,sides)
  const points=symbolHistory.samples
  $('features').innerHTML=[
    ['mid_price','中间价','var(--focus)'],['spread','买卖价差','var(--buy)'],
    ['imbalance5','前五档不平衡度','#bd9bff'],['avg_spread_60s','60 秒平均价差','#f7b666']
  ].map(([key,title,color])=>{
    const value=view.valid?view[key]:null
    const average=scaled(value,view.tick)
    const label=value==null?'—':key==='imbalance5'?number(value*100,2)+'%':
      key==='avg_spread_60s'?number(average,average>=0.001?4:9):price(value)
    const caption=value==null?(key==='avg_spread_60s'&&view.warming?'预热中':'暂无有效值'):key==='imbalance5'?'买卖量占比':'USDT'
    const sampleTime=row=>clock(row?.feature_event_ms || row?.sample_ms)
    return '<div class="feature"><div>'+title+'<span>'+caption+'</span></div><b>'+label+'</b>'+
      spark(points,key,color)+'<small>'+sampleTime(points[0])+'<span>'+sampleTime(points.at(-1))+'</span></small></div>'
  }).join('')
  $('timeline').innerHTML=symbolHistory.log.map(([at,note])=>'<li><time>'+clock(at)+' UTC</time>'+html(note)+'</li>').join('')
  const errors=[]
  if (!view.valid) errors.push('盘口已失效，暂停报价 · '+(view.reason||'等待同步'))
  if (!view.valid && view.unknown) errors.push('录制缺口 #'+view.unknown.join('–')+' · 下一位置 #'+(view.next_valid_record??'未知'))
  if (view.recording==='interrupted') errors.push('录制中断 · '+view.recording_error+' · 未确认 '+view.recording_missing+' 条')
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
    '</td><td>'+status(v.recording==='recording','正常',v.recording==='disabled'?'关闭':'中断')+'</td><td>'+status(v.feature_ready,'就绪',v.warming?'预热':'缺失')+
    '</td><td>'+number(v.rate,1)+'</td><td>'+number(v.processing_p50_us)+' / '+number(v.processing_p99_us)+
    '</td><td>'+number(v.queue_us)+'</td><td>'+number(v.market_queue)+' / '+number(v.disk_queue)+
    '</td><td>'+number(v.last_sync_ms)+'</td><td>'+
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
  $('experiment').hidden=true
  $('progress').hidden=$('controls').hidden=true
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
  instant=-1
  $('experiment').hidden=true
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
  const testing=mode==='fault'
  $('fault-plan').hidden=$('fault-plan').disabled=$('repeat').hidden=!testing
  document.querySelector('.board').hidden=$('operations').hidden=$('play-controls').hidden=testing
  $('create').textContent=testing?'启动实验':'创建回放'
  $('create').disabled=true
  taskId=localStorage.getItem('tick.'+mode)
  resetBook()
  warn()
  connect()
}
for (const button of document.querySelectorAll('[data-mode]'))
  button.onclick=()=>chooseMode(button.dataset.mode)

const segmentLabel={metadata_pending:'等待精度',writing:'录制中',waiting:'待确认',complete:'完整',partial:'部分可用',damaged:'校验异常'}
function segmentNotes(dataset) {
  return (dataset.segments||[]).map(s => {
    const available=s.available_to==null?'尚未开放':s.available_to===s.last?'':'可读至 #'+s.available_to
    return (segmentLabel[s.status]||'状态未知')+' #'+s.first+'–'+(s.last??'未知')+(available?' · '+available:'')
  })
}
function dataset() {return registry.datasets.find(d=>d.id===$('dataset').value)}
function selectDataset() {
  const current=dataset()
  $('repeat').disabled=false
  $('create').disabled=!current
  $('from').disabled=$('to').disabled=!current
  if (!current) {
    $('ranges').textContent=mode==='fault'?'暂无可用于实验的封存增量。实时流和外部快照无法注入故障。':'暂无可回放的登记数据。请在本机登记已封存的深度录制或 L2 快照 CSV。'
    return
  }
  for (const key of ['from','to']) {
    $(key).min=current.from
    $(key).max=current.to
    $(key).value=current[key]
  }
  const notes=['可回放 '+current.from+'–'+current.to+' ms']
  if (mode==='fault') {
    $('trigger').min=current.first_delta
    $('trigger').max=current.last_delta
    $('trigger').value=current.suggested_record
    notes.push('首末增量 #'+current.first_delta+'–#'+current.last_delta+' · 触发位置需为所选区间内的增量')
  }
  if (current.samples) {
    notes[0]='仅可见 '+current.count+' 个采样点 · '+current.samples.slice(0,16).join('、')+(current.count>16?'…':'')+' ms'
  }
  if (current.unknown) notes.push('未核实 #'+current.unknown[0]+'–'+(current.unknown[1]??'未知'))
  for (const [i,[first,last]] of (current.recording_gaps||[]).entries())
    notes.push('录制缺口 #'+first+'–'+last+' · '+current.recording_gap_reasons[i])
  for (const note of segmentNotes(current).reverse()) notes.push(note)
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
  $('progress').textContent=frame.symbol+'　'+(frame.throttled?'采集积压，暂缓执行':stateLabel[frame.state])+'　记录 #'+(frame.record??'—')+
    '　虚拟时间 '+(frame.record?frame.virtual_ms:'—')+' ms　区间 '+frame.from+'–'+frame.to+
    (frame.reason?'　'+(frame.reason==='user'?'手动停止':frame.reason):'')
  for (const field of $('controls').querySelectorAll('button[data-action],input,#speed'))
    field.disabled=!['paused','running','starting'].includes(frame.state) || (frame.throttled && field.dataset.action!=='stop')
  if (mode==='fault') return showExperiment(frame)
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
  warn(registry.rejected.map(d=>d.id+(d.type==='csv'?' 未通过 L2 快照校验，成交或 K 线无法重建深度。':
    ' 无可用的封存深度。'+segmentNotes(d).join('　'))).join('　'))
  const jobs=registry.jobs.filter(job=>job.mode===mode)
  const job=jobs.find(item=>item.task_id===taskId) || jobs.at(-1)
  const choices=registry.datasets.filter(d=>mode!=='fault' || d.first_delta!=null)
  $('dataset').replaceChildren(...choices.map(d=>new Option(d.symbol+' · '+d.id+(d.type==='csv'?' · 快照':''),d.id)))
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
  $('from').value=job.from
  $('to').value=job.to
  if (job.mode==='fault') loadPlan(job.plan)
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
  const current=dataset()
  const body={mode,dataset:current.id,symbol:current.symbol,from:$('from').valueAsNumber,to:$('to').valueAsNumber}
  if (mode==='fault') body.plan=readPlan()
  await createJob(body)
}
async function createJob(body) {
  const generation=epoch
  $('create').disabled=$('repeat').disabled=true
  try {
    const job=await post('jobs',body)
    if (generation===epoch) openTask(job.task_id)
  } catch {
    if (generation===epoch) warn(mode==='fault'?
      '无法确认实验。请核对封存增量和时间范围。乱序需下一条为同轮增量，旧快照需已有快照。刷新可查看已创建任务。':
      '未能确认创建结果。请刷新查看已有任务，检查登记数据、时间范围和会话。')
  } finally {if (generation===epoch) $('create').disabled=$('repeat').disabled=false}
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
for (const button of $('controls').querySelectorAll('button[data-action]'))
  button.onclick=()=>control(button.dataset.action,button.dataset.action==='seek'?$('target').valueAsNumber:undefined)

const durations={delay:['delay_ms','延迟 · ms'],'rate-limit':['retry_ms','重试等待 · ms'],timeout:['timeout_ms','超时 · ms']}
function updateAction() {
  const action=$('action').value
  $('duration-label').hidden=$('duration').disabled=!durations[action]
  $('duration-label').firstElementChild.textContent=durations[action]?.[1]||''
  $('duration').required=action==='rate-limit'||action==='timeout'
  $('duration').value=$('duration').required?1000:''
  $('recovery').disabled=action==='timeout'
  if (action==='timeout') $('recovery').value='recorded'
}
$('action').onchange=updateAction
function loadPlan(plan) {
  $('trigger').value=plan.record
  $('action').value=plan.action
  $('recovery').value=plan.recovery
  $('seed').value=plan.seed
  updateAction()
  const key=durations[plan.action]?.[0]
  if (key && plan[key]!=null) $('duration').value=plan[key]
}
function readPlan() {
  const plan={action:$('action').value,record:$('trigger').valueAsNumber,
    recovery:$('recovery').value,seed:$('seed').valueAsNumber}
  const key=durations[plan.action]?.[0]
  if (key && $('duration').value) plan[key]=$('duration').valueAsNumber
  return plan
}
$('repeat').onclick=()=>{
  const {mode,dataset,symbol,from,to,plan}=latest
  createJob({mode,dataset,symbol,from,to,plan})
}

let instant=-1
const phases={first_difference:'首次分歧',invalidated:'失效',resync:'重新同步',snapshot:'收到快照',
  recovered:'追平',duplicate:'重复投递',drop:'注入缺失',queued:'等待投递',delay:'延迟投递',reorder:'乱序投递',
  disconnect:'断线','late-snapshot':'断线','rate-limit':'限流',timeout:'断线',late_snapshot:'旧快照晚到',
  simulated_snapshot:'模拟快照'}
const recoveryLabel={no_snapshot:'缺少恢复快照',no_bridge:'尚未衔接增量',recovered:'已追平',
  rate_limited:'仍在限流',timeout:'恢复超时',not_needed:'未触发恢复'}
const observations={unknown:'未知',gap:'检测到缺口',disconnect:'断线',invalid:'无效消息'}
function showExperiment(frame) {
  const summary=frame.summary
  const selected=frame.moments[instant]||frame.view
  if (!selected || frame.state==='failed' || frame.state==='stopped') {
    $('experiment').hidden=true
    return
  }
  if (selected.mode!=='fault'||selected.symbol!==symbol||selected.task_id!==taskId) return
  $('experiment').hidden=false
  $('outcome').textContent=summary?recoveryLabel[summary.recovery]:'实验进行中'
  const action=document.querySelector('#action option[value="'+frame.plan.action+'"]').textContent
  const facts=[summary?.injected_loss!=null?'实际注入缺失 #'+summary.injected_loss:action+' #'+frame.plan.record,'固定种子 '+frame.plan.seed]
  if (summary) {
    if (summary.delay_ms) facts.push('延迟 '+summary.delay_ms+' ms')
    if (summary.undelivered) facts.push('区间内未投递')
    facts.push('接收端判断 '+observations[summary.receiver_observation]+
      (summary.receiver_gap_record?' · 源 #'+summary.receiver_gap_record:''))
    facts.push('首个分歧 '+(summary.first_difference?'#'+summary.first_difference.record:'无'))
    if (summary.duration_ms!=null)
      facts.push((summary.recovered?'追平':'恢复等待')+'用时 '+summary.duration_ms+' ms')
    facts.push('原录制行情缺口 '+summary.normal_gap_count+' 次')
  }
  const snapshot=frame.moments.find(item=>item.snapshot_origin==='normal')
  if (snapshot) facts.push('模拟快照来源 · 正常路径 #'+snapshot.source_record)
  $('report').innerHTML=facts.map(note=>'<span>'+html(note)+'</span>').join('')
  const ticks=frame.moments.map((item,index)=>{
    const label=item.milestones.map(key=>phases[key]).join(' · ')
    return '<button data-index="'+index+'" aria-pressed="'+(instant===index)+'">'+html(label)+
      '<small>源 #'+item.source_record+' · '+item.virtual_ms+' ms</small></button>'
  })
  ticks.push('<button data-index="-1" aria-pressed="'+(instant===-1)+'">'+(summary?'结束位置':'跟随当前')+
             '<small>源 #'+frame.view.source_record+' · '+frame.view.virtual_ms+' ms</small></button>')
  const content=ticks.join('')
  if ($('moments').innerHTML!==content) $('moments').innerHTML=content
  $('instant').textContent='对照时刻 '+selected.virtual_ms+' ms　源记录 #'+selected.source_record+
    '　'+(selected.delivery==null?'未投递':'实际投递 #'+selected.delivery)+
    (selected.snapshot_origin==='normal'?'　模拟快照取自当时的正常路径':selected.snapshot_origin==='recorded'?'　原录制快照':'')
  renderSide('normal','正常路径',selected.normal)
  renderSide('fault','故障路径',selected.fault)
}
$('moments').onclick=event=>{
  const button=event.target.closest('button')
  if (!button || !latest) return
  instant=Number(button.dataset.index)
  showExperiment(latest)
}
function renderSide(id,title,v) {
  const label=id==='normal'?'源记录':'投递记录'
  const info=[label+' #'+(v.record??'—'),'最后更新 ID '+(v.L??'—')]
  if (v.valid) {
    info.push('中间价 '+number(scaled(v.mid_price,v.tick),9),'价差 '+number(scaled(v.spread,v.tick),9))
  } else if (v.reason!=='gap') info.push(v.reason||'等待同步')
  if (v.gaps?.length) {
    const gap=v.gaps.at(-1)
    info.push('最近行情缺口 '+gap.first+'–'+gap.last)
  }
  let content='<h2>'+title+'<small>'+status(v.valid,'有效','不可用')+'</small></h2>'+
    '<div class="book-info">'+html(info.join('　'))+'</div>'
  if (!v.valid) content+='<div class="empty">盘口未同步，暂停报价</div>'
  else {
    content+='<div class="scroll"><table><thead><tr><th>档位</th><th>买价</th><th>买量</th><th>卖价</th><th>卖量</th></tr></thead><tbody>'
    for (let i=0;i<Math.max(v.bids.length,v.asks.length);i++) {
      content+='<tr><td>'+(i+1)+'</td>'
      for (const [level,style] of [[v.bids[i],'buy'],[v.asks[i],'sell']])
        content+='<td class="'+style+'">'+number(scaled(level?.[0],v.tick),9)+'</td><td>'+number(scaled(level?.[1],v.step),9)+'</td>'
      content+='</tr>'
    }
    content+='</tbody></table></div>'
  }
  $(id).innerHTML=content
}

const savedMode=localStorage.getItem('tick.mode')
chooseMode(['replay','fault'].includes(savedMode)?savedMode:'live')
