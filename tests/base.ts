import { EventRouterClient } from '../src';

const client = new EventRouterClient();

test()

async function test() {
    // Connect
    await client.connect()

    // Callback style
    const sub = client.subscribe(
        { 'detail-type': ['order'], detail: { status: [{ prefix: 'created' }] } }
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

    // Stop the subscription
    off(); // remove the callback
    sub.close(); // end the long-poll loop
    iter.close() // end iterator long-poll loop

    // Disconnect
    await client.close()

}
