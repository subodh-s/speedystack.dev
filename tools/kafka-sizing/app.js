// Page wiring for the Kafka sizing calculator. All maths lives in sizing.js.
// Nothing here makes a network request: inputs are kept in the address
// fragment (#...), which browsers never send to the server.
import {
  DEFAULTS, COMPRESSION_PRESETS, PARTITIONS_PER_BROKER_WARNING,
  calculate, toHash, fromHash, fmt, fmtDisk, fmtRate, topicsCommand, summaryText,
} from './sizing.js';

const form = document.getElementById('inputs');
const $ = (id) => document.getElementById(id);
const fields = [...form.querySelectorAll('[data-key]')];
const compPreset = $('compPreset');

function readInputs() {
  const out = {};
  for (const el of fields) {
    const key = el.dataset.key;
    if (el.type === 'radio') {
      if (el.checked) out[key] = el.value;
    } else {
      out[key] = el.value.trim();
    }
  }
  return out;
}

function writeInputs(raw) {
  const values = { ...raw, mode: raw.mode === 'msg' ? 'msg' : 'mb', retUnit: raw.retUnit === 'h' ? 'h' : 'd' };
  for (const el of fields) {
    const key = el.dataset.key;
    const value = values[key] ?? DEFAULTS[key];
    if (el.type === 'radio') el.checked = el.value === value;
    else el.value = Number.isNaN(value) ? '' : String(value);
  }
  syncPreset();
}

function syncPreset() {
  const ratio = Number($('comp').value);
  const match = Object.entries(COMPRESSION_PRESETS).find(([, r]) => r === ratio);
  // snappy and lz4 share a ratio; keep whichever one is picked.
  if (match && COMPRESSION_PRESETS[compPreset.value] === ratio) return;
  compPreset.value = match ? match[0] : 'custom';
}

function setText(id, text) { $(id).textContent = text; }

function showErrors(errors) {
  for (const el of form.querySelectorAll('[data-error]')) {
    const key = el.dataset.error;
    el.textContent = errors?.[key] ?? '';
    const input = $(key);
    if (input) input.setAttribute('aria-invalid', errors?.[key] ? 'true' : 'false');
  }
}

function escapeHtml(s) {
  return String(s).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
}

function renderWorking(r) {
  const v = r.values;
  const h = fmt(r.headroom, 2);
  const retUnit = v.retUnit === 'h' ? 'hours' : 'days';
  const lines = [
    ['Write rate', v.mode === 'msg'
      ? `peak = messages/s x message size = ${fmtRate(v.peakMBps)}; average = ${fmtRate(v.avgMBps)}`
      : `peak = ${fmtRate(v.peakMBps)}; average = ${fmtRate(v.avgMBps)}`],
    ['Partitions', `max(${fmt(v.peakMBps, 2)} / ${fmt(v.pp, 2)}, ${fmt(v.peakMBps, 2)} / ${fmt(v.cp, 2)}) x ${h} headroom = max(${fmt(r.partitionsForProducers, 2)}, ${fmt(r.partitionsForConsumers, 2)}) x ${h}, rounded up = <strong>${r.partitions}</strong>`],
    ['Disk', `${fmt(v.avgMBps, 2)} MB/s x ${fmt(r.retentionSeconds, 0)} s (${fmt(v.ret, 2)} ${retUnit}) x ${v.rf} replicas / ${fmt(v.comp, 2)} compression x ${h} headroom = <strong>${fmtDisk(r.diskGB)}</strong>`],
    ['Network in', `${fmt(v.peakMBps, 2)} MB/s x ${v.rf} (producer traffic plus replication) = <strong>${fmtRate(r.networkInMBps)}</strong>`],
    ['Network out', `${fmt(v.peakMBps, 2)} MB/s x (${v.groups} consumer group${v.groups === 1 ? '' : 's'} + ${v.rf} - 1) = <strong>${fmtRate(r.networkOutMBps)}</strong>`],
    ['Brokers for disk', `${fmtDisk(r.diskGB)} / ${fmtDisk(v.disk)} per broker, rounded up = ${r.brokersForDisk}`],
    ['Brokers for network', `busier direction ${fmtRate(Math.max(r.networkInMBps, r.networkOutMBps))} x ${h} headroom / ${fmtRate(v.net)} per broker, rounded up = ${r.brokersForNetwork}`],
    ['Brokers', `the larger of ${r.brokersForDisk} and ${r.brokersForNetwork}, and never fewer than the replication factor ${v.rf} = <strong>${r.brokers}</strong>`],
    ['Consumers', `each partition goes to one consumer in a group, so up to <strong>${r.consumersPerGroup}</strong> consumers per group do useful work`],
  ];
  // Every value above is a number computed by sizing.js, never raw input text.
  $('working').innerHTML = '<dl>' + lines.map(([k, val]) =>
    `<div><dt>${escapeHtml(k)}</dt><dd>${val}</dd></div>`).join('') + '</dl>' +
    '<p class="note">1 KB = 1,000 bytes, 1 MB = 1,000 KB, 1 GB = 1,000 MB. Network figures assume uncompressed bytes, so they are on the safe side when producers compress.</p>';
}

let latest = null;

function update({ writeHash = true } = {}) {
  const raw = readInputs();
  form.classList.toggle('is-msg', raw.mode === 'msg');
  const r = calculate(raw);
  showErrors(r.errors);

  if (writeHash) {
    const hash = toHash(raw);
    history.replaceState(null, '', location.pathname + location.search + hash);
  }

  if (r.errors) {
    latest = null;
    $('results-error').hidden = false;
    $('results-body').classList.add('is-stale');
    return;
  }
  latest = r;
  $('results-error').hidden = true;
  $('results-body').classList.remove('is-stale');

  setText('out-partitions', String(r.partitions));
  setText('out-brokers', String(r.brokers));
  setText('out-disk', fmtDisk(r.diskGB));
  setText('out-disk-broker', fmtDisk(r.diskPerBrokerGB));
  setText('out-net-in', fmtRate(r.networkInMBps));
  setText('out-net-out', fmtRate(r.networkOutMBps));
  setText('out-consumers', String(r.consumersPerGroup));

  const v = r.values;
  let reason;
  if (r.brokers === v.rf && r.brokersForDisk < v.rf && r.brokersForNetwork < v.rf) {
    reason = `Broker count is set by the replication factor of ${v.rf}.`;
  } else if (r.brokersForDisk >= r.brokersForNetwork) {
    reason = 'Broker count is set by disk.';
  } else {
    reason = 'Broker count is set by network.';
  }
  setText('out-broker-reason', reason + ' Network figures are for the whole cluster.');

  const warn = $('out-warning');
  warn.hidden = !r.highPartitionWarning;
  if (r.highPartitionWarning) {
    warn.textContent = `That is about ${fmt(r.replicasPerBroker, 0)} partition replicas per broker. Guidance is often to stay under about ${PARTITIONS_PER_BROKER_WARNING.toLocaleString('en-US')}, so consider more brokers or higher per-partition throughput.`;
  }

  setText('out-command', topicsCommand(r));
  renderWorking(r);
}

async function copy(text) {
  try {
    await navigator.clipboard.writeText(text);
    return true;
  } catch {
    const ta = document.createElement('textarea');
    ta.value = text;
    ta.setAttribute('readonly', '');
    ta.style.position = 'fixed';
    ta.style.opacity = '0';
    document.body.appendChild(ta);
    ta.select();
    const ok = document.execCommand('copy');
    ta.remove();
    return ok;
  }
}

let statusTimer;
$('copy-actions').addEventListener('click', async (e) => {
  const btn = e.target.closest('[data-copy]');
  if (!btn) return;
  const status = $('copy-status');
  if (!latest && btn.dataset.copy !== 'link') {
    status.textContent = 'Fix the highlighted inputs first.';
    return;
  }
  const kind = btn.dataset.copy;
  const text = kind === 'link' ? location.href
    : kind === 'summary' ? summaryText(latest)
    : topicsCommand(latest);
  const ok = await copy(text);
  const label = { link: 'Share link', summary: 'Summary', command: 'Command' }[kind];
  status.textContent = ok ? `${label} copied.` : 'Copy failed. Select the text and copy it yourself.';
  clearTimeout(statusTimer);
  statusTimer = setTimeout(() => { status.textContent = ''; }, 2500);
});

form.addEventListener('input', (e) => {
  if (e.target === compPreset) return;
  if (e.target.id === 'comp') syncPreset();
  update();
});
form.addEventListener('change', (e) => {
  if (e.target === compPreset) {
    const ratio = COMPRESSION_PRESETS[compPreset.value];
    if (ratio !== undefined) $('comp').value = String(ratio);
    update();
  }
});

$('reset').addEventListener('click', () => {
  writeInputs(DEFAULTS);
  update();
});

window.addEventListener('hashchange', () => {
  writeInputs(fromHash(location.hash));
  update({ writeHash: false });
});

writeInputs(fromHash(location.hash));
update({ writeHash: false });
