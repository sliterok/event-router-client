# event-router-client

TypeScript client for the [Event Router](https://www.npmjs.com/package/event-router-server).  
Supports **publish**, **subscribe** (callback + async iterator), **auto-reconnect**, and **clean close** using `AbortController`.

## Install

```bash
npm i event-router-client
# if local file:
# import { EventRouterClient } from './event-router-client'
```

Node ≥ 18 recommended.

## Quick start

```ts
import { EventRouterClient } from 'event-router-client';

const bus = new EventRouterClient({ host: '127.0.0.1', port: 4040 });

// Subscribe (callback style)
const orders = bus.subscribe({ source: ['app.orders'], detail: { status: [{ prefix: 'created' }] } });
const off = orders.on(e => console.log('got:', e));

// Subscribe (async iterator style)
(async () => {
  let seen = 0;
  for await (const e of bus.subscribe({ 'detail-type': ['order'] })) {
    console.log('iter:', e);
    if (++seen === 2) break;
  }
})();

// Publish
await bus.publish({
  source: 'app.orders',
  'detail-type': 'order',
  detail: { status: 'created.v1', id: 'o-1' },
});

// Unsubscribe / close
off();           // remove this callback
orders.close();  // cancel the subscription
await bus.close(); // close socket, reject pending publishes
```

## API

### `new EventRouterClient(opts?: { host?: string; port?: number; backoffMaxMs?: number; })`

* `host` (default `127.0.0.1`)
* `port` (default `4040`)
* `backoffMaxMs` — reconnection cap (default `5000`)

Auto-connects on first `publish()` or `subscribe()` and reconnects on drop.

### `publish<T extends object>(event: T): Promise<number>`

Sends an event to the bus; resolves with `delivered` (number of matching subscriptions across all connected clients).  
Rejects on ack timeout or if the client is closed.

### `subscribe<T = any>(pattern: object): Subscription<T>`

Creates a server-side subscription (unique `subId`) and returns a `Subscription`.

`Subscription<T>`:

* `subId: string`
* `pattern: object`
* `on((event: T) => void): () => void` — add a callback; returns an unsubscriber.
* `close(): void` — cancels server subscription and wakes any pending iterator calls.
* `closed: boolean`
* `[Symbol.asyncIterator](): AsyncIterator<T>` — iterate events:

```ts
for await (const e of sub) {
  // ...
}
```

The iterator stops when:

* `sub.close()` is called (internally uses an `AbortController` to wake the waiter), or
* the client is closed.

### `close(): Promise<void>`

Closes the TCP connection, **rejects** all in-flight `publish()` promises with `Error('client closed')`, and **force-closes** all subscriptions.

## Behavior details

* **Reconnect:** exponential backoff (`×1.8`, capped at `backoffMaxMs`). On reconnect, the client **re-subscribes** all open subscriptions.
* **Backpressure:** the client writes length-prefixed frames; if the kernel send buffer fills, it waits for `'drain'`.
* **Unsubscribe:** best-effort if disconnected. Server clears subs on socket close.
* **Delivery semantics:** at-most-once to each live subscription. No persistence/replay.
* **IDs:** the server assigns `event.id` if missing; you can set your own for dedupe downstream if you need it.

## Pattern cheatsheet

Same as the server’s supported subset:

```ts
// matches 'created.*'
{ detail: { status: [{ prefix: 'created' }] } }

// numeric ranges
{ detail: { total: [{ numeric: { '>=': 10, '<': 100 } }] } }

// anything-but (array)
{ region: [{ 'anything-but': ['dev', 'test'] }] }

// cidr on string field
{ clientIp: [{ cidr: '10.0.0.0/8' }] }

// wildcard (picomatch)
{ source: [{ wildcard: 'app.*' }] }

// equals-ignore-case
{ env: [{ 'equals-ignore-case': 'PROD' }] }
```

## Troubleshooting

* **No events?** Ensure your pattern keys match event shape; unknown keys never match.
* **Iterator hangs on shutdown?** Call `sub.close()` or `client.close()` — both wake the iterator via `AbortController`.
* **Ack timeout in `publish()`?** Server not reachable or overloaded; increase server CPU, split topics, or batch.
