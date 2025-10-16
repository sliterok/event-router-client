import { EventRouterClient } from '../src';

const client = new EventRouterClient({ baseURL: 'http://localhost:3000' });

test()
async function test() {
    // Callback style
    const sub = client.subscribe(
        { 'detail-type': ['order'], detail: { status: [{ prefix: 'created' }] } },
        { longPollMs: 25_000 }
    );
    const off = sub.on(e => console.log('event:', e));
    const iter = client.subscribe({ source: ['app.orders'] });
    // Async iterator style
    (async () => {
        for await (const ev of iter) {
            console.log('iter:', ev);
        }
    })();

    // Publish
    await client.publish({
        source: 'app.orders',
        'detail-type': 'order',
        detail: { status: 'created.v1', id: 'o-1' },
    });

    // Stop a subscription
    off();      // remove the callback
    sub.close(); // end the long-poll loop
    iter.close() // end iterator long-poll loop

}
