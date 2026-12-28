(() => {
  'use strict';
  const svg = tag => document.createElementNS('http://www.w3.org/2000/svg', tag);
  const point = angle => [100 + 100*Math.sin(angle), 100 - 100*Math.cos(angle)].join(' ');
  const presentations = new WeakMap();
  const copy = (key,fallback) => {
    const full = 's3TierChart.' + key, translated = window.t?.(full);
    return translated && translated !== full ? translated : fallback;
  };

  function localizeSelector(select) {
    select.setAttribute('aria-label',copy('metric','Tier metric'));
    const labels = {percent:copy('percentage','Percentage'),objects:copy('files','Files'),bytes:copy('size','Size')};
    for (const option of select.options) option.textContent = labels[option.value];
  }

  // Percentages represent shares of files. Bytes and counts use their own totals.
  function render(host, tiers, {metric='percent',selector} = {}) {
    if (!['percent','objects','bytes'].includes(metric)) throw new RangeError('Invalid tier metric');
    const field = metric === 'bytes' ? 'bytes' : 'objects';
    const total = tiers.reduce((sum, tier) => sum + tier[field], 0);
    const format = metric === 'percent'
      ? n => (total ? n/total : 0).toLocaleString(raijinLocale(), {style:'percent',maximumFractionDigits:2})
      : metric === 'bytes' ? bytes : fmt;
    const root = document.createElement('div'), pie = svg('svg'), legend = document.createElement('ul');
    root.className = 's3-tier-chart';
    pie.setAttribute('viewBox','0 0 200 200');
    pie.setAttribute('class','s3-tier-pie');
    pie.setAttribute('aria-hidden','true');
    if (total) root.append(pie);
    if (selector) {
      const measures = document.createElement('div');
      measures.className = 'tier-measures';
      measures.append(legend,selector);
      root.append(measures);
    } else root.append(legend);
    let offset = 0;
    for (const tier of tiers) {
      const name = tier.storage_class, n = tier[field];
      const item = document.createElement('li');
      item.innerHTML = window.raijinStorageTierIcon(name);
      const value = document.createElement('span');
      window.raijinExplicitLocale?.(value);
      value.textContent = format(n);
      item.append(value);
      legend.append(item);
      const icon = item.firstElementChild;
      if (!n) continue;
      const start = offset * 2*Math.PI/total;
      offset += n;
      const end = offset * 2*Math.PI/total;
      const slice = svg(n === total ? 'circle' : 'path');
      if (n === total) {
        slice.setAttribute('cx','100'); slice.setAttribute('cy','100'); slice.setAttribute('r','100');
      } else {
        slice.setAttribute('d',`M100 100 L${point(start)} A100 100 0 ${n > total/2 ? 1 : 0} 1 ${point(end)} Z`);
      }
      slice.setAttribute('fill',window.raijinStorageTierColor(name));
      slice.setAttribute('class','s3-tier-slice');
      pie.append(slice);
      for (const target of [icon, slice]) {
        const highlight = () => {
          const active = [icon,slice].some(el => el.matches(':hover,:focus'));
          slice.classList.toggle('highlight',active);
          icon.classList.toggle('highlight',active);
        };
        for (const event of ['mouseenter','mouseleave','focus','blur']) target.addEventListener(event,highlight);
      }
    }
    host.replaceChildren(root);
    // Reformat retained values without replacing focused legend or selector nodes.
    presentations.set(root,() => {
      root.querySelectorAll('li > span').forEach((value,index) => {
        value.textContent = format(tiers[index][field]);
      });
    });
  }
  function metricSelector() {
    const select = document.createElement('select');
    select.dataset.s3TierMetric = '';
    for (const value of ['percent','objects','bytes']) {
      const option = new Option('',value);
      window.raijinExplicitLocale?.(option);
      select.add(option);
    }
    localizeSelector(select);
    return select;
  }
  function localize() {
    for (const select of document.querySelectorAll('[data-s3-tier-metric]')) localizeSelector(select);
    for (const root of document.querySelectorAll('.s3-tier-chart')) presentations.get(root)?.();
  }
  document.addEventListener('raijin:language-changed',localize);
  window.raijinI18nReady?.then(localize,() => {});
  window.RaijinS3TierChart = {render,metricSelector};
})();
