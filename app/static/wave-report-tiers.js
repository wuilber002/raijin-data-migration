(() => {
  'use strict';
  const presentations = new WeakMap();
  const translate = (key,fallback) => {
    const translated = window.t?.(key);
    return translated && translated !== key ? translated : fallback;
  };
  const copy = (key,fallback) => translate('s3TierChart.'+key,fallback);
  function node(parent,tag,text) {
    const el = document.createElement(tag);
    window.raijinExplicitLocale?.(el);
    if (text !== undefined) el.textContent = text;
    parent.append(el);
    return el;
  }
  function validTiers(data) {
    const tiers = data.storage_tiers;
    return Array.isArray(tiers) && tiers.length && tiers.every(row =>
      Number.isSafeInteger(row?.objects) && row.objects > 0 &&
      Number.isSafeInteger(row.transferred_objects) && row.transferred_objects >= 0 &&
      row.transferred_objects <= row.objects) &&
      tiers.reduce((sum,row) => sum + row.objects,0) === data.objects;
  }
  function attach(data) {
    const content = document.querySelector('#wave-report-content');
    if (!content || !data || content.querySelector('.wave-tiers')) return;
    const root = document.createElement('section');
    root.className = 'wave-tiers';
    content.prepend(root);
    const header = node(root,'div');
    const title = node(header,'h3');
    const localizeTitle = () => {title.textContent = copy('distribution','S3 tier distribution');};
    localizeTitle();
    const tiers = data.storage_tiers;
    if (!validTiers(data)) {
      const note = node(root,'p');
      const localize = () => {
        localizeTitle();
        note.textContent = data.objects === 0 ? copy('empty','No files in this wave.') :
          copy('missingTotals','No tier totals in this report version.');
      };
      presentations.set(root,localize);
      localize();
      return;
    }
    const select = RaijinS3TierChart.metricSelector();
    header.append(select);
    const chart = node(root,'div');
    const drawTable = progressTable(root,tiers);
    function draw() {
      window.RaijinS3TierChart.render(chart,tiers,{metric:select.value});
      drawTable(select.value);
    }
    select.onchange = draw;
    presentations.set(root,() => {localizeTitle();drawTable(select.value);});
    draw();
  }
  window.raijinRestoreTierProgress = (content,data) => {
    const root = document.createElement('section');
    root.className = 'wave-tiers';
    content.prepend(root);
    if (validTiers(data)) {
      const draw = progressTable(root,data.storage_tiers,{showTotals:true});
      presentations.set(root,() => draw('percent'));
    } else {
      const note = node(root,'p');
      presentations.set(root,() => {
        note.textContent = data.objects === 0 ?
          translate('queuedRestore.emptyTiers','No files in this wave.') :
          translate('queuedRestore.missingTiers','Transfer progress by tier is unavailable.');
      });
    }
    presentations.get(root)();
  };
  function progressTable(root,tiers,{showTotals=false}={}) {
    const table = node(root,'table'), head = table.createTHead().insertRow();
    const tierTitle = node(head,'th');
    let fileTitle,sizeTitle;
    if (showTotals) {
      table.className = 'restore-tier-totals';
      fileTitle = node(head,'th');
      sizeTitle = node(head,'th');
    }
    const progress = node(head,'th'), body = table.createTBody();
    const percent = n => n.toLocaleString(raijinLocale(),{style:'percent',maximumFractionDigits:2});
    const rows = tiers.map(tier => {
      const row = body.insertRow(),heading = node(row,'th');
      heading.scope = 'row';
      const icon = tier.storage_class !== 'UNKNOWN' && window.raijinStorageTierIcon?.(tier.storage_class,tier);
      if (icon) {
        heading.innerHTML = icon;
        heading.querySelector('.s3-tier-icon').dataset.livePopup = '';
      }
      const files = showTotals ? node(row,'td') : null;
      const sizeCell = showTotals ? node(row,'td') : null;
      const cell = row.insertCell(),track = node(cell,'div'),fill = node(track,'div'),value = node(cell,'span');
      fill.style.background = window.raijinStorageTierColor(tier.storage_class);
      return {tier,heading,files,sizeCell,fill,value,icon:heading.querySelector('.s3-tier-icon')};
    });
    return metric => {
      const size = metric === 'bytes', share = metric === 'percent';
      const field = size ? 'bytes' : 'objects', format = size ? bytes : fmt;
      tierTitle.textContent = translate('queuedRestore.tier','S3 tier');
      if (showTotals) {
        fileTitle.textContent = copy('files','Files');
        sizeTitle.textContent = copy('size','Size');
      }
      progress.textContent = share ? translate('queuedRestore.tierProgress','Files transferred within tier') :
        copy('transferredTotal','Transferred / total');
      rows.forEach(({tier,heading,files,sizeCell,fill,value,icon}) => {
        const n = tier[field], done = tier['transferred_'+field], ratio = n ? done/n : 0;
        const label = tier.storage_class === 'UNKNOWN' ? copy('unknown','Unknown') : tier.storage_class;
        if (icon) {
          heading.setAttribute('aria-label',label);
          // Keep the existing keyboard/popup owner while refreshing its help.
          const template = document.createElement('template');
          template.innerHTML = window.raijinStorageTierIcon(tier.storage_class,tier);
          for (const attr of ['aria-label','aria-description','data-rich-help'])
            icon.setAttribute(attr,template.content.firstElementChild.getAttribute(attr));
        } else heading.textContent = label;
        if (showTotals) {
          files.textContent = fmt(tier.objects);
          sizeCell.textContent = Number.isSafeInteger(tier.bytes) && tier.bytes >= 0 ? bytes(tier.bytes) : '—';
        }
        fill.style.width = ratio*100+'%';
        value.textContent = share ? percent(ratio) : format(done)+' / '+format(n);
      });
    };
  }
  function localize() {
    for (const root of document.querySelectorAll('.wave-tiers')) presentations.get(root)?.();
  }
  document.addEventListener('raijin:language-changed',localize);
  window.raijinI18nReady?.then(localize,() => {});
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
