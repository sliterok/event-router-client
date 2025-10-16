import { EventRouterClient } from '../src';

const client = new EventRouterClient();

test()
async function test() {
    await client.connect()
    const sub = client.subscribe(
        { source: ['app.orders'], detail: { status: [{ prefix: 'created' }] } }
    );

    sub.on(e => console.log('cb:', e));

    (async () => {
        let i = 0;
        for await (const ev of sub) {
            console.log('iter:', ev);
            if (++i === 2) { sub.close(); break; }
        }
    })();

    await client.publish({ source: 'app.orders', detail: { status: 'created.v1', id: 'o-1' } });
    await client.publish({ source: 'app.orders', detail: { status: 'created.v2', id: 'o-2' } });

    setTimeout(() => client.close(), 2000);
}
