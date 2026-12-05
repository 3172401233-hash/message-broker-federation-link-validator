# message-broker-federation-link-validator
验证 broker federation、offset 和故障切换

## 用法

```js
import { FederationSimulator } from './src/federation.js';

const sim = new FederationSimulator({ maxHops: 3 });
sim.addLink({ name: 'a-to-b', source: 'A', target: 'B', sourceTopic: 'orders', targetTopic: 'orders' });
sim.addLink({ name: 'b-to-a', source: 'B', target: 'A', sourceTopic: 'orders', targetTopic: 'orders' });
sim.addEvent({ at: 1, type: 'link-down', link: 'a-to-b' });
sim.addEvent({ at: 10, type: 'link-up', link: 'a-to-b' });
sim.publish({ id: 'm1', cluster: 'A', topic: 'orders', offset: 0, at: 0 });

const { deliveries, loops, duplicates, blocked, messages } = sim.run();
```

- `loops`：检测到的复制环（含 cycle 路径）
- `duplicates`：被高水位（旧 offset）拦截的重复消息
- `blocked`：按顺序记录的阻断事件（link-down / loop / max-hops / stale-offset）
- `messages[].legalForwardingRange`：每条消息的合法转发 link 范围

## 测试

```sh
node --test
```
