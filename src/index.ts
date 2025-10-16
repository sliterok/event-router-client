type Json = Record<string, any>;

export type EventPattern = Record<string, unknown>;

export interface ClientOptions {
    baseURL: string;
    defaultLongPollMs?: number;
    requestTimeoutPadMs?: number;
    maxBackoffMs?: number;
    headers?: HeadersInit;
    fetchImpl?: typeof fetch;
    dedupe?: boolean;
}

export interface PublishResponse {
    delivered: number;
    waiting: number;
}

export interface SubscribeOptions {
    longPollMs?: number;
    signal?: AbortSignal;
}

export interface Subscription<T = any> {
    pattern: EventPattern;
    on(handler: (event: T) => void): () => void;
    close(): void;
    readonly closed: boolean;
    [Symbol.asyncIterator](): AsyncIterator<T>;
}

export class EventRouterClient {
    private readonly baseURL: string;
    private readonly defaultLongPollMs: number;
    private readonly requestTimeoutPadMs: number;
    private readonly maxBackoffMs: number;
    private readonly headers?: HeadersInit;
    private readonly fetchImpl: typeof fetch;
    private readonly dedupe: boolean;

    constructor(opts: ClientOptions) {
        if (!opts?.baseURL) throw new Error('baseURL is required');
        this.baseURL = opts.baseURL.replace(/\/+$/, '');
        this.defaultLongPollMs = opts.defaultLongPollMs ?? 25_000;
        this.requestTimeoutPadMs = opts.requestTimeoutPadMs ?? 5_000;
        this.maxBackoffMs = opts.maxBackoffMs ?? 5_000;
        this.headers = opts.headers;
        this.fetchImpl = opts.fetchImpl ?? fetch;
        this.dedupe = opts.dedupe ?? true;
    }

    async publish<T extends Json = any>(event: T): Promise<PublishResponse> {
        const res = await this.fetchJson('/publish', {
            method: 'POST',
            body: JSON.stringify(event),
            headers: { 'content-type': 'application/json' },
        });
        return res as PublishResponse;
    }

    subscribe<T = any>(pattern: EventPattern, opts: SubscribeOptions = {}): Subscription<T> {
        if (!pattern || typeof pattern !== 'object' || Array.isArray(pattern)) {
            throw new Error('pattern must be a non-array object');
        }

        const longPollMs = Math.max(1000, Math.min(120_000, Math.floor(opts.longPollMs ?? this.defaultLongPollMs)));
        const listeners = new Set<(e: T) => void>();
        const seenIds = new Set<string>();
        const loopAbort = new AbortController();

        let closed = false;
        let backoff = 0;

        if (opts.signal) {
            if (opts.signal.aborted) {
                closed = true;
                loopAbort.abort();
            } else {
                opts.signal.addEventListener('abort', () => {
                    closed = true;
                    loopAbort.abort();
                }, { once: true });
            }
        }

        let pullResolve: ((v: IteratorResult<T>) => void) | null = null;
        const queue: T[] = [];

        const push = (ev: T) => {
            for (const fn of listeners) {
                try { fn(ev); } catch { /* ignore */ }
            }
            if (pullResolve) {
                const r = pullResolve;
                pullResolve = null;
                r({ value: ev, done: false });
            } else {
                queue.push(ev);
            }
        };

        const next = (): Promise<IteratorResult<T>> => {
            if (queue.length > 0) return Promise.resolve({ value: queue.shift() as T, done: false });
            if (closed) return Promise.resolve({ value: undefined as any, done: true });
            return new Promise<IteratorResult<T>>(res => (pullResolve = res));
        };

        const doLongPoll = async () => {
            const fetcher = this.fetchImpl;

            while (!closed) {
                const timeoutCtrl = new AbortController();
                const timeoutId = setTimeout(() => timeoutCtrl.abort(), longPollMs + this.requestTimeoutPadMs);

                try {
                    const res = await fetcher(`${this.baseURL}/subscribe`, {
                        method: 'POST',
                        headers: { 'content-type': 'application/json', ...this.headers },
                        body: JSON.stringify({ pattern, timeoutMs: longPollMs }),
                        signal: anySignal([loopAbort.signal, timeoutCtrl.signal, opts.signal]),
                    });

                    clearTimeout(timeoutId);

                    if (res.status === 204) {
                        backoff = 0;
                        await sleep(jitter(40, 120));
                        continue;
                    }

                    if (!res.ok) {
                        if (res.status >= 400 && res.status < 500) {
                            const text = await safeText(res);
                            throw new Error(`subscribe failed ${res.status}: ${text}`);
                        }
                        backoff = nextBackoff(backoff, this.maxBackoffMs);
                        await sleep(jitter(backoff * 0.5, backoff * 1.5));
                        continue;
                    }

                    const json = await res.json().catch(() => ({}));
                    const arr: T[] = Array.isArray(json?.events) ? json.events : [];

                    for (const ev of arr) {
                        if (this.dedupe) {
                            const id = (ev as any)?.id;
                            if (typeof id === 'string') {
                                if (seenIds.has(id)) continue;
                                seenIds.add(id);
                                if (seenIds.size > 50_000) {
                                    // simple leak guard (drop an arbitrary item)
                                    for (const x of seenIds) { seenIds.delete(x); break; }
                                }
                            }
                        }
                        push(ev);
                    }

                    backoff = 0;
                } catch (e: any) {
                    clearTimeout(timeoutId);
                    if (closed || loopAbort.signal.aborted || opts.signal?.aborted) break;
                    if (e?.name === 'AbortError') {
                        await sleep(jitter(30, 90));
                        continue;
                    }
                    backoff = nextBackoff(backoff, this.maxBackoffMs);
                    await sleep(jitter(backoff * 0.5, backoff * 1.5));
                }
            }
        };

        void doLongPoll();

        return {
            pattern,
            on(handler: (e: T) => void) {
                listeners.add(handler);
                return () => listeners.delete(handler);
            },
            close() {
                if (closed) return;
                closed = true;
                loopAbort.abort(); // immediately abort in-flight long-poll
                if (pullResolve) {
                    const r = pullResolve;
                    pullResolve = null;
                    r({ value: undefined as any, done: true });
                }
            },
            get closed() { return closed; },
            async *[Symbol.asyncIterator]() {
                try {
                    while (!closed) {
                        const { value, done } = await next();
                        if (done) return;
                        yield value;
                    }
                } finally {
                    if (!closed) this.close();
                }
            },
        };
    }

    private async fetchJson(path: string, init: RequestInit = {}) {
        const res = await (this.fetchImpl)(
            `${this.baseURL}${path}`,
            { ...init, headers: { ...(init.headers || {}), ...(this.headers || {}) } },
        );
        if (!res.ok) {
            const text = await safeText(res);
            throw new Error(`${init.method || 'GET'} ${path} failed ${res.status}: ${text}`);
        }
        return res.status === 204 ? null : res.json();
    }
}

// utilities

function nextBackoff(prev: number, capMs: number) {
    const base = prev ? prev * 1.8 : 200;
    return Math.min(capMs, Math.ceil(base));
}

function jitter(minMs: number, maxMs: number) {
    return Math.floor(minMs + Math.random() * (maxMs - minMs));
}

function sleep(ms: number) {
    return new Promise<void>(r => setTimeout(r, ms));
}

function anySignal(signals: (AbortSignal | undefined)[]): AbortSignal {
    const live = signals.filter((s): s is AbortSignal => !!s);
    if (live.length === 0) return new AbortController().signal;
    for (const s of live) if (s.aborted) return s;
    const ctrl = new AbortController();
    const onAbort = () => ctrl.abort();
    for (const s of live) s.addEventListener('abort', onAbort, { once: true });
    return ctrl.signal;
}

async function safeText(res: Response) {
    try { return await res.text(); } catch { return ''; }
}
