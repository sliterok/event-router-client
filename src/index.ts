import net from 'node:net';
import crypto from 'node:crypto';

type Json = Record<string, any>;
type EventLike = Record<string, any>;

type C2S =
    | { op: 'subscribe'; subId: string; pattern: Json }
    | { op: 'unsubscribe'; subId: string }
    | { op: 'publish'; reqId: number; event: EventLike }
    | { op: 'ping' };

type S2C =
    | { op: 'subscribed'; subId: string }
    | { op: 'unsubscribed'; subId: string }
    | { op: 'event'; subId: string; event: EventLike }
    | { op: 'ack'; reqId: number; delivered: number }
    | { op: 'error'; message: string; ref?: string }
    | { op: 'pong' };

const encode = (obj: C2S) => {
    const body = Buffer.from(JSON.stringify(obj), 'utf8');
    const buf = Buffer.allocUnsafe(4 + body.length);
    buf.writeUInt32BE(body.length, 0);
    body.copy(buf, 4);
    return buf;
};
class Decoder {
    private buf = Buffer.alloc(0);
    push(chunk: Buffer): S2C[] {
        this.buf = Buffer.concat([this.buf, chunk]);
        const out: S2C[] = [];
        while (this.buf.length >= 4) {
            const len = this.buf.readUInt32BE(0);
            if (this.buf.length < 4 + len) break;
            const json = this.buf.subarray(4, 4 + len).toString('utf8');
            out.push(JSON.parse(json));
            this.buf = this.buf.subarray(4 + len);
        }
        return out;
    }
}

export interface ClientOptions {
    host?: string;
    port?: number;
    backoffMaxMs?: number;
}

export interface Subscription<T = any> {
    subId: string;
    pattern: Json;
    on(handler: (e: T) => void): () => void;
    close(): void;
    readonly closed: boolean;
    [Symbol.asyncIterator](): AsyncIterator<T>;
}

export class EventRouterClient {
    private host: string;
    private port: number;
    private sock?: net.Socket;
    private decoder = new Decoder();
    private backoff = 0;
    private backoffMax: number;
    private connecting = false;
    private _closed = false;
    private reqId = 1;

    private pending = new Map<number, { resolve: (v: any) => void; reject: (e: any) => void }>();
    private subs = new Map<string, SubCtx<any>>();

    constructor(opts: ClientOptions = {}) {
        this.host = opts.host ?? '127.0.0.1';
        this.port = opts.port ?? 4040;
        this.backoffMax = opts.backoffMaxMs ?? 5000;
    }

    get closed() { return this._closed; }

    async connect() {
        if (this.connecting || this.sock?.writable || this._closed) return;
        this.connecting = true;

        while (!this._closed) {
            try {
                await new Promise<void>((resolve, reject) => {
                    const s = net.createConnection({ host: this.host, port: this.port });
                    s.setNoDelay(true);
                    s.once('error', reject);
                    s.once('connect', () => {
                        this.sock = s;
                        this.decoder = new Decoder();
                        this.wireSocket(s);
                        this.backoff = 0;
                        this.connecting = false;
                        this.resubscribeAll();
                        resolve();
                    });
                });
                return;
            } catch {
                const d = this.nextBackoff();
                await sleep(jitter(d * 0.5, d * 1.5));
            }
        }
    }

    private wireSocket(s: net.Socket) {
        s.on('data', (chunk) => {
            for (const msg of this.decoder.push(chunk)) this.onMsg(msg);
        });
        s.on('close', () => {
            if (this._closed) return;
            this.connect(); // auto-reconnect
        });
        s.on('error', () => { });
    }

    // NEVER throws — returns rejected Promise if not connected
    private send(m: C2S): Promise<void> {
        return new Promise<void>((resolve, reject) => {
            const s = this.sock;
            if (!s || !s.writable) return reject(new Error('not connected'));
            const ok = s.write(encode(m));
            if (ok) resolve();
            else s.once('drain', () => resolve());
        });
    }

    private onMsg(m: S2C) {
        switch (m.op) {
            case 'ack': {
                const p = this.pending.get(m.reqId);
                if (p) { this.pending.delete(m.reqId); p.resolve(m.delivered); }
                break;
            }
            case 'error': {
                // fail all pending publish promises
                for (const [id, p] of this.pending) { p.reject(new Error(m.message)); }
                this.pending.clear();
                break;
            }
            case 'event': {
                const sub = this.subs.get(m.subId);
                if (sub) sub.push(m.event);
                break;
            }
            case 'subscribed':
            case 'unsubscribed':
            case 'pong':
                break;
        }
    }

    async publish<T extends Json = any>(event: T): Promise<number> {
        await this.connect();
        const reqId = this.reqId++;
        try {
            await this.send({ op: 'publish', reqId, event });
        } catch (err) {
            console.error("Failed to publish due to connection error", err)
            return 0
        }

        return new Promise<number>((resolve, reject) => {
            this.pending.set(reqId, { resolve, reject });
            setTimeout(() => {
                if (this.pending.delete(reqId)) reject(new Error('publish ack timeout'));
            }, 15000).unref();
        });
    }

    subscribe<T = any>(pattern: Json): Subscription<T> {
        if (!pattern || typeof pattern !== 'object' || Array.isArray(pattern)) {
            throw new Error('pattern must be an object');
        }
        const subId = crypto.randomUUID();
        const sub = new SubCtx<T>(subId, pattern, this);
        this.subs.set(subId, sub as SubCtx<any>);
        void this.connect().then(() =>
            this.send({ op: 'subscribe', subId, pattern }).catch(() => { })
        );
        return sub;
    }

    private resubscribeAll() {
        for (const s of this.subs.values()) {
            if (s.closed) continue;
            void this.send({ op: 'subscribe', subId: s.subId, pattern: s.pattern }).catch(() => { });
        }
    }

    async close() {
        if (this._closed) return;
        this._closed = true;

        // reject all in-flight publish acks immediately
        for (const [, p] of this.pending) p.reject(new Error('client closed'));
        this.pending.clear();

        // close all subs locally (no need to send unsubscribe; server clears on socket close)
        for (const s of this.subs.values()) s._forceClose();
        this.subs.clear();

        if (this.sock) {
            try { this.sock.destroy(); } catch { }
        }
    }

    _unsubscribe(subId: string) {
        const s = this.subs.get(subId);
        if (!s) return;
        this.subs.delete(subId);
        // best-effort notify; safe if disconnected
        void this.send({ op: 'unsubscribe', subId }).catch(() => { });
    }

    private nextBackoff() {
        this.backoff = this.backoff ? Math.min(this.backoffMax, Math.ceil(this.backoff * 1.8)) : 200;
        return this.backoff;
    }
}

class SubCtx<T> implements Subscription<T> {
    public closed = false;
    private listeners = new Set<(e: T) => void>();
    private queue: T[] = [];
    private pullResolve: ((v: IteratorResult<T>) => void) | null = null;
    private abort = new AbortController();

    constructor(public subId: string, public pattern: Json, private client: EventRouterClient) { }

    on(handler: (e: T) => void) {
        this.listeners.add(handler);
        return () => this.listeners.delete(handler);
    }

    push(ev: T) {
        for (const fn of this.listeners) { try { fn(ev); } catch { } }
        if (this.pullResolve) {
            const r = this.pullResolve; this.pullResolve = null; r({ value: ev, done: false });
        } else {
            this.queue.push(ev);
        }
    }

    close() {
        if (this.closed) return;
        this.closed = true;
        this.abort.abort(); // wake iterator immediately
        this.client._unsubscribe(this.subId);
        if (this.pullResolve) {
            const r = this.pullResolve; this.pullResolve = null; r({ value: undefined as any, done: true });
        }
    }

    _forceClose() {
        if (this.closed) return;
        this.closed = true;
        this.abort.abort();
        if (this.pullResolve) { const r = this.pullResolve; this.pullResolve = null; r({ value: undefined as any, done: true }); }
    }

    [Symbol.asyncIterator](): AsyncIterator<T> {
        const self = this;
        return {
            async next(): Promise<IteratorResult<T>> {
                if (self.closed) return { value: undefined as any, done: true };
                if (self.queue.length > 0) return { value: self.queue.shift() as T, done: false };
                return new Promise<IteratorResult<T>>(res => {
                    if (self.closed) return res({ value: undefined as any, done: true });
                    self.pullResolve = res;
                    self.abort.signal.addEventListener('abort', () => {
                        res({ value: undefined as any, done: true });
                    }, { once: true });
                });
            },
            async return(): Promise<IteratorResult<T>> {
                self.close();
                return { value: undefined as any, done: true };
            },
            async throw(e?: any): Promise<IteratorResult<T>> {
                self.close();
                return Promise.reject(e);
            }
        };
    }
}

function jitter(minMs: number, maxMs: number) {
    return Math.floor(minMs + Math.random() * (maxMs - minMs));
}
function sleep(ms: number) {
    return new Promise<void>(r => setTimeout(r, ms));
}
