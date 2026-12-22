(() => {
  'use strict';
  const t = (pt,en) => window.raijinLocale?.() === 'en-US' ? en : pt;
  function node(parent,tag,text) {
    const el = document.createElement(tag);
    if (text !== undefined) el.textContent = text;
    parent.append(el);
    return el;
  }
  function attach(data) {
    const content = document.querySelector('#wave-report-content');
    if (!content || !data || content.querySelector('.wave-tiers')) return;
    const root = document.createElement('section');
    root.className = 'wave-tiers';
    content.prepend(root);
    const header = node(root,'div');
    node(header,'h3',t('Distribuição por tier S3','S3 tier distribution'));
    const tiers = data.storage_tiers;
    if (!Array.isArray(tiers) || !tiers.length ||
        tiers.reduce((sum,row) => sum + row.objects,0) !== data.objects) {
      node(root,'p',data.objects === 0 ? t('Wave sem arquivos.','No files in this wave.') :
        t('Esta versão do relatório não contém totais por tier.','No tier totals in this report version.'));
      return;
    }
    const select = node(header,'select');
    select.setAttribute('aria-label',t('Medida por tier','Tier metric'));
    for (const [key,label] of [['percent',t('Porcentagem','Percentage')],['bytes',t('Tamanho','Size')],
        ['objects',t('Quantidade de arquivos','File count')]]) select.add(new Option(label,key));
    const chart = node(root,'div');
    const table = node(root,'table'), head = table.createTHead().insertRow();
    node(head,'th','S3 tier');
    const progress = node(head,'th'), body = table.createTBody();
    const percent = n => n.toLocaleString(raijinLocale(),{style:'percent',maximumFractionDigits:2});
    function draw() {
      const size = select.value === 'bytes', share = select.value === 'percent';
      const field = size ? 'bytes' : 'objects', format = size ? bytes : fmt;
      window.RaijinS3TierChart.render(chart,tiers,{metric:select.value,sliceTooltips:true});
      progress.textContent = share ? t('Arquivos transferidos no tier','Files transferred within tier') :
        t('Transferido / total','Transferred / total');
      body.replaceChildren();
      tiers.forEach(tier => {
        const n = tier[field], done = tier['transferred_'+field], ratio = n ? done/n : 0;
        const label = tier.storage_class === 'UNKNOWN' ? t('Não informado','Unknown') : tier.storage_class;
        const icon = tier.storage_class !== 'UNKNOWN' && window.raijinStorageTierIcon?.(tier.storage_class, tier);
        const row = body.insertRow();
        const heading = node(row,'th',label);
        heading.scope = 'row';
        if (icon) heading.innerHTML = icon;
        const cell = row.insertCell(), track = node(cell,'div'), fill = node(track,'div');
        fill.style.width = ratio*100+'%'; fill.style.background = window.raijinStorageTierColor(tier.storage_class);
        node(cell,'span',share ? percent(ratio) : format(done)+' / '+format(n));
      });
    }
    select.onchange = draw;
    draw();
  }
  // Merge only the presentation, never the signed evidence or report JSON.
  window.raijinFailureSummary = items => {
    const groups = new Map();
    for (const item of items) {
      const e = item.evidence || {}, aws = e.aws || {};
      const code = aws.error_code || e.error_code || e.code;
      const key = JSON.stringify([aws.operation || e.operation, aws.http_status || e.http_status,
        code, code ? null : aws.provider_message || e.message || e]);
      if (!groups.has(key)) groups.set(key,{...item,objects:0,sample_queue_item_ids:[],files:[]});
      const group = groups.get(key);
      group.objects += item.objects;
      group.sample_queue_item_ids.push(...(item.sample_queue_item_ids || []).slice(0,5-group.sample_queue_item_ids.length));
      if (item.evidence_file) group.files.push(item.evidence_file);
    }
    return [...groups.values()];
  };
  const original = window.report;
  window.report = async function(...args) {
    const data = await original(...args);
    if (data && Number(selectedWave) === data.wave_id) attach(data);
    return data;
  };
})();
