import { test } from 'node:test';
import assert from 'node:assert/strict';
import { FederationSimulator, BLOCK_REASON } from '../src/federation.js';

function bidirectional({ maxHops = 3 } = {}) {
  const sim = new FederationSimulator({ maxHops });
  sim.addLink({ name: 'a-to-b', source: 'A', target: 'B', sourceTopic: 'orders', targetTopic: 'orders' });
  sim.addLink({ name: 'b-to-a', source: 'B', target: 'A', sourceTopic: 'orders', targetTopic: 'orders' });
  return sim;
}

test('bidirectional: loop detection stops the cycle', () => {
  const sim = bidirectional();
  sim.publish({ id: 'm1', cluster: 'A', topic: 'orders', offset: 0, at: 0 });
  const report = sim.run();

  const clusters = report.deliveries.map((d) => d.cluster);
  assert.deepEqual(clusters, ['A', 'B']);

  assert.equal(report.loops.length, 1);
  assert.deepEqual(report.loops[0].cycle, ['A', 'B', 'A']);
  assert.equal(report.loops[0].link, 'b-to-a');

  assert.equal(report.duplicates.length, 0);
  assert.equal(report.blocked.length, 1);
  assert.equal(report.blocked[0].reason, BLOCK_REASON.LOOP);
});

test('bidirectional: both sides publish, each forwards exactly one hop', () => {
  const sim = bidirectional();
  sim.publish({ id: 'm1', cluster: 'A', topic: 'orders', offset: 0, at: 0 });
  sim.publish({ id: 'm2', cluster: 'B', topic: 'orders', offset: 0, at: 1 });
  const report = sim.run();

  assert.equal(report.deliveries.length, 4);
  assert.equal(report.loops.length, 2);
  assert.deepEqual(
    report.loops.map((l) => l.cycle),
    [
      ['A', 'B', 'A'],
      ['B', 'A', 'B'],
    ],
  );
});

test('legal forwarding range excludes unmapped topics and loops', () => {
  const sim = new FederationSimulator({ maxHops: 2 });
  sim.addLink({ name: 'a-to-b', source: 'A', target: 'B', sourceTopic: 'orders', targetTopic: 'orders-copy' });
  sim.addLink({ name: 'a-other', source: 'A', target: 'C', sourceTopic: 'payments', targetTopic: 'payments' });
  sim.publish({ id: 'm1', cluster: 'A', topic: 'orders', offset: 7, at: 0 });
  const report = sim.run();

  const m1 = report.messages.find((m) => m.id === 'm1');
  assert.deepEqual(m1.legalForwardingRange, ['a-to-b']);
  assert.deepEqual(m1.deliveries, ['A/orders', 'B/orders-copy']);
});

test('stale offset: diamond topology high-water marks drop duplicates', () => {
  const sim = new FederationSimulator();
  sim.addLink({ name: 'a-to-b', source: 'A', target: 'B', sourceTopic: 't', targetTopic: 't' });
  sim.addLink({ name: 'a-to-c', source: 'A', target: 'C', sourceTopic: 't', targetTopic: 't' });
  sim.addLink({ name: 'b-to-d', source: 'B', target: 'D', sourceTopic: 't', targetTopic: 't' });
  sim.addLink({ name: 'c-to-d', source: 'C', target: 'D', sourceTopic: 't', targetTopic: 't' });
  sim.publish({ id: 'm1', cluster: 'A', topic: 't', offset: 5, at: 0 });
  const report = sim.run();

  const atD = report.deliveries.filter((d) => d.cluster === 'D');
  assert.equal(atD.length, 1);

  assert.equal(report.duplicates.length, 1);
  assert.equal(report.duplicates[0].messageId, 'm1');
  assert.equal(report.duplicates[0].cluster, 'D');
  assert.equal(report.duplicates[0].offset, 5);
  assert.equal(report.duplicates[0].highWater, 5);

  assert.ok(report.blocked.some((b) => b.reason === BLOCK_REASON.STALE_OFFSET));
});

test('reconnect: messages blocked while link is down are flushed in order on recovery', () => {
  const sim = bidirectional();
  sim.addEvent({ at: 1, type: 'link-down', link: 'a-to-b' });
  sim.addEvent({ at: 10, type: 'link-up', link: 'a-to-b' });
  sim.publish({ id: 'm1', cluster: 'A', topic: 'orders', offset: 0, at: 0 });
  sim.publish({ id: 'm2', cluster: 'A', topic: 'orders', offset: 1, at: 5 });
  const report = sim.run();

  const m2AtB = report.deliveries.find((d) => d.messageId === 'm2' && d.cluster === 'B');
  assert.ok(m2AtB, 'm2 should be redelivered to B after recovery');
  assert.equal(m2AtB.at, 10);

  const reasons = report.blocked.map((b) => [b.messageId, b.reason]);
  assert.deepEqual(reasons, [
    ['m1', BLOCK_REASON.LOOP],
    ['m2', BLOCK_REASON.LINK_DOWN],
    ['m2', BLOCK_REASON.LOOP],
  ]);
  assert.deepEqual(
    report.blocked.map((b) => b.order),
    [1, 2, 3],
  );
});

test('reconnect: queued stale offsets become duplicates after recovery', () => {
  const sim = new FederationSimulator();
  sim.addLink({ name: 'a-to-b', source: 'A', target: 'B', sourceTopic: 't', targetTopic: 't' });
  sim.addLink({ name: 'a-to-c', source: 'A', target: 'C', sourceTopic: 't', targetTopic: 't' });
  sim.addLink({ name: 'c-to-b', source: 'C', target: 'B', sourceTopic: 't', targetTopic: 't' });
  sim.addEvent({ at: 1, type: 'link-down', link: 'a-to-b' });
  sim.addEvent({ at: 10, type: 'link-up', link: 'a-to-b' });
  sim.publish({ id: 'm1', cluster: 'A', topic: 't', offset: 1, at: 2 });
  const report = sim.run();

  const direct = report.deliveries.filter((d) => d.messageId === 'm1' && d.cluster === 'B');
  assert.equal(direct.length, 1, 'm1 reaches B exactly once via A->C->B');

  assert.equal(report.duplicates.length, 1);
  assert.equal(report.duplicates[0].messageId, 'm1');
  assert.equal(report.duplicates[0].at, 10);
  assert.equal(report.duplicates[0].highWater, 1);

  const staleBlock = report.blocked.find((b) => b.reason === BLOCK_REASON.STALE_OFFSET);
  assert.equal(staleBlock.link, 'a-to-b');
  assert.equal(staleBlock.at, 10);
});

test('maxHops: forwarding beyond the hop limit is blocked', () => {
  const sim = new FederationSimulator({ maxHops: 1 });
  sim.addLink({ name: 'a-to-b', source: 'A', target: 'B', sourceTopic: 't', targetTopic: 't' });
  sim.addLink({ name: 'b-to-c', source: 'B', target: 'C', sourceTopic: 't', targetTopic: 't' });
  sim.publish({ id: 'm1', cluster: 'A', topic: 't', offset: 0, at: 0 });
  const report = sim.run();

  assert.deepEqual(
    report.deliveries.map((d) => d.cluster),
    ['A', 'B'],
  );
  assert.equal(report.blocked.length, 1);
  assert.equal(report.blocked[0].reason, BLOCK_REASON.MAX_HOPS);
  assert.equal(report.blocked[0].link, 'b-to-c');
});
