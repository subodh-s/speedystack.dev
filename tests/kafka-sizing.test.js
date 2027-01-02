// Run with: node --test tests/
import { test } from 'node:test';
import assert from 'node:assert/strict';
import {
  DEFAULTS, calculate, toHash, fromHash, ceilSafe, topicsCommand, summaryText, fmtDisk, fmtRate,
} from '../tools/kafka-sizing/sizing.js';

const close = (actual, expected, msg) =>
  assert.ok(Math.abs(actual - expected) < 1e-6, `${msg}: expected ${expected}, got ${actual}`);

// Example A, worked by hand:
//   partitions = ceil(max(10/10, 10/20) x 1.3) = ceil(1.3) = 2
//   disk = 10 MB/s x 604,800 s x 3 / 1 x 1.3 = 23,587,200 MB = 23,587.2 GB
//   network in = 10 x 3 = 30 MB/s, out = 10 x (1 + 3 - 1) = 30 MB/s
//   brokers = max(ceil(23,587.2 / 1,000) = 24, ceil(30 x 1.3 / 125) = 1, RF 3) = 24
//   disk per broker = 23,587.2 / 24 = 982.8 GB
test('example A: 10 MB/s, 7 days, disk-bound', () => {
  const r = calculate({
    mode: 'mb', peak: 10, avg: '', ret: 7, retUnit: 'd', rf: 3, groups: 1,
    pp: 10, cp: 20, comp: 1, head: 30, disk: 1000, net: 125,
  });
  assert.equal(r.errors, null);
  assert.equal(r.partitions, 2);
  close(r.diskGB, 23587.2, 'disk');
  close(r.networkInMBps, 30, 'network in');
  close(r.networkOutMBps, 30, 'network out');
  assert.equal(r.brokersForDisk, 24);
  assert.equal(r.brokersForNetwork, 1);
  assert.equal(r.brokers, 24);
  close(r.diskPerBrokerGB, 982.8, 'disk per broker');
  assert.equal(r.consumersPerGroup, 2);
  assert.equal(r.highPartitionWarning, false);
});

// Example B, worked by hand (messages mode):
//   peak = 20,000 msg/s x 2 KB = 40 MB/s, average = 10,000 x 2 KB = 20 MB/s
//   partitions = ceil(max(40/10, 40/20) x 1.2) = ceil(4.8) = 5
//   disk = 20 x 86,400 s x 3 / 2 x 1.2 = 3,110,400 MB = 3,110.4 GB
//   network in = 40 x 3 = 120 MB/s, out = 40 x (3 + 3 - 1) = 200 MB/s
//   brokers = max(ceil(3,110.4 / 2,000) = 2, ceil(200 x 1.2 / 125) = 2, RF 3) = 3
//   disk per broker = 1,036.8 GB
test('example B: messages per second, 24 hours, RF-bound', () => {
  const r = calculate({
    mode: 'msg', msgs: 20000, avgMsgs: 10000, size: 2, ret: 24, retUnit: 'h', rf: 3, groups: 3,
    pp: 10, cp: 20, comp: 2, head: 20, disk: 2000, net: 125,
  });
  assert.equal(r.errors, null);
  close(r.values.peakMBps, 40, 'peak');
  close(r.values.avgMBps, 20, 'average');
  assert.equal(r.partitions, 5);
  close(r.diskGB, 3110.4, 'disk');
  close(r.networkInMBps, 120, 'network in');
  close(r.networkOutMBps, 200, 'network out');
  assert.equal(r.brokersForDisk, 2);
  assert.equal(r.brokersForNetwork, 2);
  assert.equal(r.brokers, 3);
  close(r.diskPerBrokerGB, 1036.8, 'disk per broker');
  assert.equal(r.consumersPerGroup, 5);
});

// Example C, worked by hand:
//   partitions = ceil(max(500/25, 500/50) x 1.5) = 30
//   disk = 300 x 259,200 s x 3 / 3 x 1.5 = 116,640,000 MB = 116,640 GB
//   network in = 500 x 3 = 1,500 MB/s, out = 500 x (2 + 3 - 1) = 2,000 MB/s
//   brokers = max(ceil(116,640 / 4,000) = 30, ceil(2,000 x 1.5 / 1,250) = 3, RF 3) = 30
//   disk per broker = 3,888 GB
test('example C: 500 MB/s peak, zstd, big cluster', () => {
  const r = calculate({
    mode: 'mb', peak: 500, avg: 300, ret: 3, retUnit: 'd', rf: 3, groups: 2,
    pp: 25, cp: 50, comp: 3, head: 50, disk: 4000, net: 1250,
  });
  assert.equal(r.errors, null);
  assert.equal(r.partitions, 30);
  close(r.diskGB, 116640, 'disk');
  close(r.networkInMBps, 1500, 'network in');
  close(r.networkOutMBps, 2000, 'network out');
  assert.equal(r.brokersForDisk, 30);
  assert.equal(r.brokersForNetwork, 3);
  assert.equal(r.brokers, 30);
  close(r.diskPerBrokerGB, 3888, 'disk per broker');
  close(r.replicasPerBroker, 3, 'replicas per broker');
});

test('network can decide the broker count', () => {
  // 100 MB/s, 1 hour, RF 3, 5 groups: out = 100 x 7 = 700, x 1.3 = 910 / 125 -> 8 brokers.
  const r = calculate({ ...DEFAULTS, peak: 100, ret: 1, retUnit: 'h', groups: 5 });
  assert.equal(r.brokersForNetwork, 8);
  assert.equal(r.brokers, 8);
});

test('never fewer than one partition, and floating-point noise does not round up', () => {
  assert.equal(calculate({ ...DEFAULTS, peak: 0.01 }).partitions, 1);
  assert.equal(ceilSafe(0.1 * 3 * 10), 3);
  assert.equal(ceilSafe(3.2), 4);
});

test('warns when partition replicas per broker look high', () => {
  const r = calculate({ ...DEFAULTS, peak: 50000, pp: 1, cp: 1, head: 0, disk: 1e9, net: 1e9 });
  assert.equal(r.partitions, 50000);
  assert.equal(r.brokers, 3);
  assert.equal(r.highPartitionWarning, true);
});

test('bad inputs come back as errors per field', () => {
  const r = calculate({ ...DEFAULTS, peak: 0, rf: 2.5, groups: -1, head: 'x', comp: '' });
  assert.ok(r.errors.peak);
  assert.ok(r.errors.rf);
  assert.ok(r.errors.groups);
  assert.ok(r.errors.head);
  assert.ok(r.errors.comp);
  assert.equal(r.partitions, undefined);
});

test('zero consumer groups and zero headroom are allowed', () => {
  const r = calculate({ ...DEFAULTS, groups: 0, head: 0 });
  assert.equal(r.errors, null);
  close(r.networkOutMBps, 50 * 2, 'network out with no consumers');
});

test('share link restores every input', () => {
  const inputs = {
    mode: 'msg', peak: 12.5, avg: 8, msgs: 30000, avgMsgs: 15000, size: 0.5, ret: 36, retUnit: 'h',
    rf: 2, groups: 4, pp: 12, cp: 30, comp: 2, head: 25, disk: 1500, net: 1250,
  };
  assert.deepEqual(fromHash(toHash(inputs)), inputs);
});

test('share link leaves defaults out and restores them', () => {
  assert.equal(toHash({ ...DEFAULTS }), '');
  assert.deepEqual(fromHash(''), { ...DEFAULTS });
  assert.equal(toHash({ ...DEFAULTS, rf: 2 }), '#rf=2');
  assert.deepEqual(fromHash('#rf=2'), { ...DEFAULTS, rf: 2 });
});

test('topics command and summary use the results', () => {
  const r = calculate({ ...DEFAULTS, ret: 2, retUnit: 'd' });
  const cmd = topicsCommand(r, 'orders');
  assert.match(cmd, /--topic orders/);
  assert.match(cmd, new RegExp(`--partitions ${r.partitions}\\b`));
  assert.match(cmd, /--replication-factor 3/);
  assert.match(cmd, /retention\.ms=172800000/);
  const text = summaryText(r);
  assert.match(text, new RegExp(`Partitions: ${r.partitions}`));
  assert.match(text, new RegExp(`Brokers: ${r.brokers}`));
});

test('formatting switches units', () => {
  assert.equal(fmtDisk(982.8), '982.8 GB');
  assert.equal(fmtDisk(23587.2), '23.59 TB');
  assert.equal(fmtRate(200), '200 MB/s');
  assert.equal(fmtRate(2000), '2 GB/s');
});
