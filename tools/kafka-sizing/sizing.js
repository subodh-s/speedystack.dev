// Kafka sizing maths. Pure functions, no DOM, so the same file runs in the
// browser and in the unit tests (node --test).
//
// Units: 1 KB = 1,000 bytes, 1 MB = 1,000 KB, 1 GB = 1,000 MB, 1 TB = 1,000 GB.

export const DEFAULTS = Object.freeze({
  mode: 'mb',      // 'mb' = enter MB/s, 'msg' = enter messages/s and message size
  peak: 50,        // peak write, MB/s
  avg: '',         // average write, MB/s ('' = same as peak)
  msgs: 50000,     // peak write, messages/s
  avgMsgs: '',     // average write, messages/s ('' = same as peak)
  size: 1,         // average message size, KB
  ret: 7,          // retention
  retUnit: 'd',    // 'h' or 'd'
  rf: 3,           // replication factor
  groups: 1,       // consumer groups reading the topic
  pp: 10,          // producer throughput per partition, MB/s
  cp: 20,          // consumer throughput per partition, MB/s
  comp: 1,         // compression ratio (1 = none)
  head: 30,        // headroom, %
  disk: 4000,      // usable disk per broker, GB
  net: 125,        // usable network per broker, MB/s (1 Gbit/s is about 125 MB/s)
});

// Rough compression ratios. Real ratios depend on the data.
export const COMPRESSION_PRESETS = Object.freeze({
  none: 1,
  snappy: 2,
  lz4: 2,
  zstd: 3,
});

// Commonly quoted guidance is up to about 4,000 partition replicas per broker.
export const PARTITIONS_PER_BROKER_WARNING = 4000;

const KEYS = Object.keys(DEFAULTS);
const TEXT_KEYS = new Set(['mode', 'retUnit']);
const OPTIONAL_KEYS = new Set(['avg', 'avgMsgs']);

// Round up, ignoring floating-point noise such as 3.0000000000000004.
export function ceilSafe(x) {
  return Math.ceil(x - 1e-9);
}

function num(v) {
  if (v === '' || v === null || v === undefined) return NaN;
  return typeof v === 'number' ? v : Number(String(v).trim());
}

// Turns raw inputs (strings or numbers) into checked numbers.
// Returns { values, errors } where errors maps a field name to a message.
export function parseInputs(raw) {
  const input = { ...DEFAULTS, ...raw };
  const errors = {};
  const v = {};

  v.mode = input.mode === 'msg' ? 'msg' : 'mb';
  v.retUnit = input.retUnit === 'h' ? 'h' : 'd';

  const positive = (key, label) => {
    const n = num(input[key]);
    if (!(n > 0) || !Number.isFinite(n)) errors[key] = `${label} must be more than 0.`;
    return n;
  };
  const wholeAtLeast = (key, min, label) => {
    const n = num(input[key]);
    if (!Number.isInteger(n) || n < min) errors[key] = `${label} must be a whole number, ${min} or more.`;
    return n;
  };

  if (v.mode === 'mb') {
    v.peakMBps = positive('peak', 'Peak write rate');
    const avg = input.avg;
    v.avgMBps = avg === '' || avg === undefined || avg === null ? v.peakMBps : positive('avg', 'Average write rate');
  } else {
    const msgs = positive('msgs', 'Peak messages per second');
    const size = positive('size', 'Message size');
    const avgRaw = input.avgMsgs;
    const avgMsgs = avgRaw === '' || avgRaw === undefined || avgRaw === null ? msgs : positive('avgMsgs', 'Average messages per second');
    v.peakMBps = (msgs * size) / 1000;
    v.avgMBps = (avgMsgs * size) / 1000;
  }

  v.ret = positive('ret', 'Retention');
  v.rf = wholeAtLeast('rf', 1, 'Replication factor');
  v.groups = wholeAtLeast('groups', 0, 'Consumer groups');
  v.pp = positive('pp', 'Producer rate per partition');
  v.cp = positive('cp', 'Consumer rate per partition');
  v.comp = positive('comp', 'Compression ratio');
  v.disk = positive('disk', 'Disk per broker');
  v.net = positive('net', 'Network per broker');

  const head = num(input.head);
  if (!(head >= 0) || !Number.isFinite(head)) errors.head = 'Headroom must be 0 or more.';
  v.head = head;

  return { values: v, errors };
}

// The sizing itself. Takes raw inputs, returns { errors } or the full result.
export function calculate(raw) {
  const { values: v, errors } = parseInputs(raw);
  if (Object.keys(errors).length) return { errors };

  const headroom = 1 + v.head / 100;
  const retentionSeconds = v.ret * (v.retUnit === 'h' ? 3600 : 86400);

  // Partitions: enough for the slower of producing and consuming, plus headroom.
  const partitionsForProducers = v.peakMBps / v.pp;
  const partitionsForConsumers = v.peakMBps / v.cp;
  const partitions = Math.max(1, ceilSafe(Math.max(partitionsForProducers, partitionsForConsumers) * headroom));

  // Disk: average write x retention x replicas / compression, plus headroom.
  const diskGB = (v.avgMBps * retentionSeconds * v.rf / v.comp) * headroom / 1000;

  // Network, cluster-wide, MB/s. Producer traffic plus replication in;
  // consumer groups plus replication out.
  const networkInMBps = v.peakMBps * v.rf;
  const networkOutMBps = v.peakMBps * (v.groups + v.rf - 1);

  // Brokers: the larger of what disk and network need, never fewer than RF.
  // Network links are full duplex, so the busier direction decides,
  // and it gets the same headroom as disk.
  const brokersForDisk = ceilSafe(diskGB / v.disk);
  const brokersForNetwork = ceilSafe(Math.max(networkInMBps, networkOutMBps) * headroom / v.net);
  const brokers = Math.max(brokersForDisk, brokersForNetwork, v.rf, 1);

  const diskPerBrokerGB = diskGB / brokers;
  const replicasPerBroker = (partitions * v.rf) / brokers;

  return {
    errors: null,
    values: v,
    headroom,
    retentionSeconds,
    partitionsForProducers,
    partitionsForConsumers,
    partitions,
    diskGB,
    diskPerBrokerGB,
    networkInMBps,
    networkOutMBps,
    brokersForDisk,
    brokersForNetwork,
    brokers,
    replicasPerBroker,
    highPartitionWarning: replicasPerBroker > PARTITIONS_PER_BROKER_WARNING,
    consumersPerGroup: partitions,
  };
}

// ---- Share link: inputs live in the address fragment (#...), which the
// browser never sends to the server. Only values that differ from the
// defaults are written, so links stay short.

export function toHash(raw) {
  const params = new URLSearchParams();
  for (const key of KEYS) {
    if (!(key in raw)) continue;
    const value = String(raw[key] ?? '').trim();
    if (value === String(DEFAULTS[key])) continue;
    params.set(key, value);
  }
  const s = params.toString();
  return s ? '#' + s : '';
}

export function fromHash(hash) {
  const params = new URLSearchParams(String(hash || '').replace(/^#/, ''));
  const out = { ...DEFAULTS };
  for (const key of KEYS) {
    if (!params.has(key)) continue;
    const value = params.get(key);
    if (TEXT_KEYS.has(key)) out[key] = value;
    else if (OPTIONAL_KEYS.has(key) && value === '') out[key] = '';
    else out[key] = value === '' ? DEFAULTS[key] : Number(value);
  }
  return out;
}

// ---- Formatting

export function fmt(n, digits = 1) {
  if (!Number.isFinite(n)) return '–';
  const rounded = Number(n.toFixed(digits));
  return rounded.toLocaleString('en-US', { maximumFractionDigits: digits });
}

export function fmtDisk(gb) {
  return gb >= 1000 ? `${fmt(gb / 1000, 2)} TB` : `${fmt(gb, 1)} GB`;
}

export function fmtRate(mbps) {
  return mbps >= 1000 ? `${fmt(mbps / 1000, 2)} GB/s` : `${fmt(mbps, 1)} MB/s`;
}

export function retentionMs(r) {
  return Math.round(r.retentionSeconds * 1000);
}

export function topicsCommand(r, topic = 'my-topic') {
  return [
    'kafka-topics.sh --bootstrap-server localhost:9092 --create',
    `  --topic ${topic}`,
    `  --partitions ${r.partitions}`,
    `  --replication-factor ${r.values.rf}`,
    `  --config retention.ms=${retentionMs(r)}`,
  ].join(' \\\n');
}

export function summaryText(r) {
  const v = r.values;
  const ret = `${fmt(v.ret, 2)} ${v.retUnit === 'h' ? 'hours' : 'days'}`;
  const lines = [
    'Kafka sizing (speedystack.dev/tools/kafka-sizing/)',
    `Inputs: peak ${fmtRate(v.peakMBps)}, average ${fmtRate(v.avgMBps)}, retention ${ret}, RF ${v.rf}, ${v.groups} consumer group(s), compression ${fmt(v.comp, 2)}x, headroom ${fmt(v.head, 1)}%`,
    `Per partition: producer ${fmt(v.pp, 1)} MB/s, consumer ${fmt(v.cp, 1)} MB/s. Per broker: ${fmtDisk(v.disk)} disk, ${fmtRate(v.net)} network`,
    `Partitions: ${r.partitions}`,
    `Disk: ${fmtDisk(r.diskGB)} total, ${fmtDisk(r.diskPerBrokerGB)} per broker`,
    `Network: ${fmtRate(r.networkInMBps)} in, ${fmtRate(r.networkOutMBps)} out (cluster)`,
    `Brokers: ${r.brokers}`,
    `Useful consumers per group: up to ${r.consumersPerGroup}`,
  ];
  if (r.highPartitionWarning) {
    lines.push(`Warning: about ${fmt(r.replicasPerBroker, 0)} partition replicas per broker is high.`);
  }
  return lines.join('\n');
}
