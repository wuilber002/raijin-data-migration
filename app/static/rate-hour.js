/* One global, closed-minute history. Repaint cached data on each Queue render. */
(() => {
  const target = () => document.querySelector('#activity [data-activity-metric="rate-hour"]');
  const visible = () => !document.hidden && !!document.querySelector('#view-queue.active');
  const net = '#40d7ff', files = '#ffae50';
  let samples, pending = false, failed = false, next = 0;
  const label = key => window.t('queueRate.' + key);
  function draw(card) {
    if (!card) return;
    const locale = window.raijinLocale();
    const clock = new Intl.DateTimeFormat(locale, {hour:'2-digit',minute:'2-digit',hourCycle:'h23'});
    const tick = new Intl.NumberFormat(locale, {notation:'compact',maximumFractionDigits:1});
    const focused = card.contains(document.activeElement);
    card.innerHTML = '<div class="hour-heading"><span class="hour-net"><b></b> Mbps</span><span class="hour-files"><b></b> /min</span></div>';
    const network = card.querySelector('.hour-net b'), count = card.querySelector('.hour-files b');
    const number = new Intl.NumberFormat(locale,{maximumFractionDigits:2});
    const fit = (value, length) => number.format(value).length > length ? tick.format(value) : number.format(value);
    const plot = document.createElement('div');
    plot.className = 'hour-plot';
    card.append(plot);
    if (!samples) {
      plot.textContent = window.t(failed ? 'activityMeasure.unavailable' : 'activityMeasure.loading');
      return;
    }
    if (failed) {
      const warning = document.createElement('small');
      warning.className = 'hour-warning';
      warning.textContent = label('stale');
      card.append(warning);
    }
    plot.tabIndex = 0;
    plot.setAttribute('role','group');
    plot.setAttribute('aria-label',label('chart'));
    const svg = document.createElementNS('http://www.w3.org/2000/svg','svg');
    svg.setAttribute('viewBox','0 0 264 112');
    svg.setAttribute('aria-hidden','true');
    plot.append(svg);
    function add(tag, attrs, text) {
      const el = document.createElementNS(svg.namespaceURI, tag);
      for (const [name,value] of Object.entries(attrs)) el.setAttribute(name, value);
      if (text != null) el.textContent = text;
      svg.append(el);
      return el;
    }
    const x = i => 38 + 188*i/59;
    for (const y of [8,48,88]) add('line',{x1:38,x2:226,y1:y,y2:y,stroke:'#36465f'});
    for (const i of [0,59]) add('text',{x:x(i),y:106,'text-anchor':'middle',fill:'#cbd5e1','font-size':11},clock.format(samples[i].time));
    add('rect',{x:104,y:93,width:56,height:18,rx:3,fill:'#0d1523',stroke:'#8392a9'});
    const time = add('text',{x:132,y:106,'text-anchor':'middle',fill:'white','font-size':12,'font-weight':700});
    for (const [key,color,left] of [['mbps',net,true],['files',files,false]]) {
      const max = Math.max(0,...samples.map(p=>p[key] ?? 0));
      const step = 10**Math.floor(Math.log10(max || 1));
      const top = Math.max(key==='files'?2:0,Math.ceil(max/step/2)*step*2 || 1);
      for (const fraction of [0,.5,1]) add('text',{x:left?34:230,y:92-80*fraction,
        'text-anchor':left?'end':'start',fill:color,'font-size':10},tick.format(top*fraction));
      let path = '', start = true;
      samples.forEach((p,i) => {
        if (p[key] == null) { start=true; return; }
        const y = 88-80*p[key]/top;
        if (start && samples[i+1]?.[key] == null) add('circle',{cx:x(i),cy:y,r:2,fill:color});
        path += (start?'M':'L')+x(i)+' '+y;
        start = false;
      });
      add('path',{d:path,stroke:color,fill:'none','stroke-width':1.7,'stroke-linejoin':'round'});
    }
    const cursor = add('line',{y1:7,y2:89,stroke:'#cbd5e1',visibility:'hidden'});
    const reading = document.createElement('div');
    reading.className = 'hour-reading';
    reading.setAttribute('role','status');
    plot.append(reading);
    let index = 59;
    function show(at, inspect=true) {
      index = Math.min(59, Math.max(0,at));
      const p = samples[index];
      cursor.setAttribute('x1',x(index));
      cursor.setAttribute('x2',x(index));
      cursor.setAttribute('visibility',inspect?'visible':'hidden');
      network.textContent = p.mbps == null ? '—' : fit(p.mbps,8);
      count.textContent = fit(p.files,6);
      time.textContent = clock.format(p.time);
      reading.textContent = clock.format(p.time)+' · '+label('rate')+': '+
        (p.mbps == null ? window.t('activityMeasure.missing') : fmt(p.mbps)+' Mbps')+
        ' · '+label('files')+': '+fmt(p.files)+'/min';
    }
    function hide() {show(59,false);}
    hide();
    plot.onpointermove = plot.onpointerdown = e => {
      const matrix = svg.getScreenCTM();
      if(matrix) show(Math.round(((e.clientX-matrix.e)/matrix.a-38)*59/188));
    };
    plot.onfocus = () => show(index);
    plot.onblur = plot.onpointerleave = plot.onpointercancel = hide;
    plot.onkeydown = e => {
      if(e.key==='Escape') hide();
      if(['ArrowRight','ArrowLeft'].includes(e.key)) {
        e.preventDefault();
        show(index+(e.key==='ArrowLeft'?-1:1));
      }
    };
    if(focused) plot.focus({preventScroll:true});
  }

  async function update() {
    if (!visible() || pending || Date.now()<next || !target()) return;
    pending=true;
    const controller = new AbortController();
    const timer = setTimeout(()=>controller.abort(),15000);
    try {
      const data = await RaijinPanelReads.fetchLong('/api/transfer-rate-hour',
        {signal:controller.signal,visible,managedRead:true,globalRead:true});
      if (!Array.isArray(data?.points) || data.points.length!==60) throw Error('Invalid hour');
      const end = Date.parse(data.window_end);
      samples = data.points.map(({at,files,mbps},i)=>{
        const time = Date.parse(at);
        if (!Number.isFinite(time) || time!==end-(60-i)*60000 ||
            !Number.isSafeInteger(files) || files<0 ||
            (mbps!==null && (!Number.isFinite(mbps) || mbps<0))) throw Error('Invalid minute');
        return {time,files,mbps};
      });
      failed=false;
    } catch {
      failed=true;
    } finally {
      clearTimeout(timer);
      next = Date.now()+60000;
      pending=false;
      draw(target());
    }
  }
  window.raijinRateHour = () => {
    draw(target());
    if (!samples || document.querySelector('#activity-auto-refresh')?.checked) update();
  };
  document.addEventListener('visibilitychange',()=>{if(visible()) update();});
  setInterval(()=>{if(document.querySelector('#activity-auto-refresh')?.checked) update();},10000);
  document.querySelector('.activity-actions button')?.addEventListener('click',()=>{next=0;update();});
})();
