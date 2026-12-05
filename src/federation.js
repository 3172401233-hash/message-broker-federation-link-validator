export const HEADER_ORIGIN_CLUSTER = 'x-origin-cluster';
export const HEADER_ORIGIN_TOPIC = 'x-origin-topic';
export const HEADER_PATH = 'x-federation-path';
export const HEADER_HOPS = 'x-replication-hops';

export const BLOCK_REASON = Object.freeze({
  LINK_DOWN: 'link-down',
  LOOP: 'loop-detected',
  MAX_HOPS: 'max-hops-exceeded',
  STALE_OFFSET: 'stale-offset',
});

function parsePath(headers) {
  const raw = headers[HEADER_PATH];
  if (!raw) return [];
  return String(raw).split(',').filter(Boolean);
}

function hopsOf(headers) {
  const raw = headers[HEADER_HOPS];
  const hops = Number(raw ?? 0);
  return Number.isFinite(hops) && hops >= 0 ? hops : 0;
}

/**
 * 模拟多个 broker 集群之间通过 federation link 的双向复制。
 * 对每条消息计算合法转发范围，处理 loop detection、旧 offset（高水位）
 * 以及连接断开/恢复，输出复制环、重复消息和阻断顺序。
 */
export class FederationSimulator {
  constructor({ maxHops = 3 } = {}) {
    this.defaultMaxHops = maxHops;
    this.links = new Map();
    this.events = [];
    this.publications = [];
  }

  addLink({ name, source, target, sourceTopic, targetTopic, maxHops }) {
    if (this.links.has(name)) throw new Error(`duplicate link: ${name}`);
    this.links.set(name, {
      name,
      source,
      target,
      sourceTopic,
      targetTopic,
      maxHops: maxHops ?? this.defaultMaxHops,
    });
    return this;
  }

  addEvent({ at = 0, type, link }) {
    if (type !== 'link-down' && type !== 'link-up') {
      throw new Error(`unknown event type: ${type}`);
    }
    if (!this.links.has(link)) throw new Error(`unknown link: ${link}`);
    this.events.push({ at, type, link });
    return this;
  }

  publish({ id, cluster, topic, offset, headers = {}, at = 0 }) {
    this.publications.push({
      id: id ?? `msg-${this.publications.length + 1}`,
      cluster,
      topic,
      offset,
      headers: { ...headers },
      at,
    });
    return this;
  }

  /** 计算消息当前状态下的合法转发范围（未超限、不成环、有 topic 映射的 link）。 */
  legalForwards(message) {
    const path = parsePath(message.headers);
    const hops = hopsOf(message.headers);
    const range = [];
    for (const link of this.links.values()) {
      if (link.source !== message.cluster) continue;
      if (link.sourceTopic !== message.topic) continue;
      if (hops + 1 > link.maxHops) continue;
      if (path.includes(link.target)) continue;
      range.push(link);
    }
    return range;
  }

  run() {
    const linkUp = new Map([...this.links.keys()].map((name) => [name, true]));
    const pending = new Map([...this.links.keys()].map((name) => [name, []]));
    const highWater = new Map();
    const deliveries = [];
    const loops = [];
    const duplicates = [];
    const blocked = [];
    const messageReports = new Map();

    const originKeyOf = (msg) =>
      `${msg.headers[HEADER_ORIGIN_CLUSTER]}:${msg.headers[HEADER_ORIGIN_TOPIC]}`;

    const seenOffset = (cluster, msg) =>
      highWater.get(cluster)?.get(originKeyOf(msg)) ?? -1;

    const reportFor = (msg) => {
      let report = messageReports.get(msg.id);
      if (!report) {
        report = { id: msg.id, deliveries: [], loops: 0, duplicates: 0, blocked: 0 };
        messageReports.set(msg.id, report);
      }
      return report;
    };

    const recordBlocked = (msg, link, reason, at) => {
      recordBlockedTo(blocked, msg, link, reason, at);
      reportFor(msg).blocked += 1;
    };

    const recordBlockedTo = (list, msg, link, reason, at) => {
      list.push({
        order: list.length + 1,
        messageId: msg.id,
        link: link.name,
        from: link.source,
        to: link.target,
        reason,
        offset: msg.offset,
        hops: hopsOf(msg.headers),
        at,
      });
    };

    const events = [...this.events].sort((a, b) => a.at - b.at);
    let eventCursor = 0;
    const queue = [];

    const enqueueForwards = (msg, at) => {
      for (const link of this.links.values()) {
        if (link.source === msg.cluster && link.sourceTopic === msg.topic) {
          queue.push({ msg, link, at });
        }
      }
    };

    const accept = (msg, at) => {
      let clusterWater = highWater.get(msg.cluster);
      if (!clusterWater) {
        clusterWater = new Map();
        highWater.set(msg.cluster, clusterWater);
      }
      const key = originKeyOf(msg);
      if (msg.offset > (clusterWater.get(key) ?? -1)) {
        clusterWater.set(key, msg.offset);
      }
      deliveries.push({
        messageId: msg.id,
        cluster: msg.cluster,
        topic: msg.topic,
        offset: msg.offset,
        hops: hopsOf(msg.headers),
        path: parsePath(msg.headers),
        at,
      });
      reportFor(msg).deliveries.push(`${msg.cluster}/${msg.topic}`);
      enqueueForwards(msg, at);
    };

    const attempt = (msg, link, at) => {
      const hops = hopsOf(msg.headers);
      const path = parsePath(msg.headers);

      if (hops + 1 > link.maxHops) {
        recordBlocked(msg, link, BLOCK_REASON.MAX_HOPS, at);
        return;
      }
      if (path.includes(link.target)) {
        loops.push({
          messageId: msg.id,
          link: link.name,
          cycle: [...path, link.target],
          at,
        });
        recordBlocked(msg, link, BLOCK_REASON.LOOP, at);
        reportFor(msg).loops += 1;
        return;
      }
      if (!linkUp.get(link.name)) {
        recordBlocked(msg, link, BLOCK_REASON.LINK_DOWN, at);
        pending.get(link.name).push({ msg, link });
        return;
      }

      const forwarded = {
        ...msg,
        cluster: link.target,
        topic: link.targetTopic,
        headers: {
          ...msg.headers,
          [HEADER_PATH]: [...path, link.target].join(','),
          [HEADER_HOPS]: String(hops + 1),
        },
      };

      const water = seenOffset(link.target, forwarded);
      if (forwarded.offset <= water) {
        duplicates.push({
          messageId: msg.id,
          cluster: link.target,
          topic: link.targetTopic,
          offset: forwarded.offset,
          highWater: water,
          at,
        });
        recordBlocked(msg, link, BLOCK_REASON.STALE_OFFSET, at);
        reportFor(msg).duplicates += 1;
        return;
      }
      accept(forwarded, at);
    };

    const drainQueue = () => {
      while (queue.length > 0) {
        const { msg, link, at } = queue.shift();
        attempt(msg, link, at);
      }
    };

    const flushPending = (linkName, at) => {
      const queued = pending.get(linkName);
      pending.set(linkName, []);
      for (const { msg, link } of queued) {
        attempt(msg, link, at);
      }
    };

    const advanceTo = (at) => {
      while (eventCursor < events.length && events[eventCursor].at <= at) {
        const event = events[eventCursor++];
        if (event.type === 'link-down') {
          linkUp.set(event.link, false);
        } else {
          linkUp.set(event.link, true);
          drainQueue();
          flushPending(event.link, event.at);
        }
      }
    };

    const publications = [...this.publications].sort((a, b) => a.at - b.at);
    for (const pub of publications) {
      advanceTo(pub.at);
      const msg = {
        ...pub,
        headers: {
          ...pub.headers,
          [HEADER_ORIGIN_CLUSTER]: pub.headers[HEADER_ORIGIN_CLUSTER] ?? pub.cluster,
          [HEADER_ORIGIN_TOPIC]: pub.headers[HEADER_ORIGIN_TOPIC] ?? pub.topic,
          [HEADER_PATH]: pub.headers[HEADER_PATH] ?? pub.cluster,
          [HEADER_HOPS]: pub.headers[HEADER_HOPS] ?? '0',
        },
      };
      reportFor(msg);
      accept(msg, pub.at);
      drainQueue();
    }
    advanceTo(Number.POSITIVE_INFINITY);
    drainQueue();

    const messages = [...messageReports.values()].map((report) => {
      const pub = publications.find((p) => p.id === report.id);
      const seed = {
        id: report.id,
        cluster: pub.cluster,
        topic: pub.topic,
        offset: pub.offset,
        headers: {
          [HEADER_ORIGIN_CLUSTER]: pub.cluster,
          [HEADER_ORIGIN_TOPIC]: pub.topic,
          [HEADER_PATH]: pub.cluster,
          [HEADER_HOPS]: '0',
        },
      };
      return {
        ...report,
        legalForwardingRange: this.legalForwards(seed).map((link) => link.name),
      };
    });

    return { deliveries, loops, duplicates, blocked, messages };
  }
}
