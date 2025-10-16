type Json = Record<string, any>;

export type EventPattern = Record<string, unknown>;

export interface ClientOptions {
    baseURL: string;                         // e.g., 'http://localhost:3000'
    defaultLongPollMs?: number;              // server-side hold time for /subscribe
    requestTimeoutPadMs?: number;            // client abort padding above longPollMs
    maxBackoffMs?: number;                   // cap for network error backoff
    headers?: HeadersInit;
    fetchImpl?: typeof fetch;                // custom fetch (node <18)
    dedupe?: boolean;                        // drop repeated event.id in a subscription
}

export interface PublishResponse {
    delivered: number;
    waiting: number;
}

export interface SubscribeOptions {
    longPollMs?: number;     // per-call override
    signal?: AbortSignal;    // external cancellation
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

        // server returns 202 with {"delivered":n,"waiting":m}
        return res as PublishResponse;
    }

    subscribe<T = any>(pattern: EventPattern, opts: SubscribeOptions = {}): Subscription<T> {
        if (!pattern || typeof pattern !== 'object' || Array.isArray(pattern)) {
            throw new Error('pattern must be a non-array object');
        }

        const longPollMs = Math.max(1000, Math.min(120_000, Math.floor(opts.longPollMs ?? this.defaultLongPollMs)));
        const listeners = new Set<(e: T) => void>();
        const seenIds = new Set<string>();
        let closed = false;
        let backoff = 0;

        // queue for async iterator
        let pullResolve: ((v: IteratorResult<T>) => void) | null = null;
        const queue: T[] = [];

        const push = (ev: T) => {
            for (const fn of listeners) {
                try { fn(ev); } catch { /* ignore user handler error */ }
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
            if (queue.length > 0) {
                return Promise.resolve({ value: queue.shift() as T, done: false });
            }
            if (closed) return Promise.resolve({ value: undefined as any, done: true });
            return new Promise<IteratorResult<T>>(res => (pullResolve = res));
        };

        const doLongPoll = async () => {
            const fetcher = this.fetchImpl;
            while (!closed) {
                // external cancellation joins our internal one
                const ctrl = new AbortController();
                const timer = setTimeout(() => ctrl.abort(), longPollMs + this.requestTimeoutPadMs);
                const body = JSON.stringify({ pattern, timeoutMs: longPollMs });

                try {
                    const res = await fetcher(`${this.baseURL}/subscribe`, {
                        method: 'POST',
                        headers: { 'content-type': 'application/json', ...this.headers },
                        body,
                        signal: opts.signal ? anySignal([opts.signal, ctrl.signal]) : ctrl.signal,
                    });

                    clearTimeout(timer);

                    // 204 = timeout: immediately reissue (small jitter)
                    if (res.status === 204) {
                        backoff = 0;
                        await sleep(jitter(40, 120));
                        continue;
                    }

                    if (!res.ok) {
                        // 4xx likely caller bug: stop
                        if (res.status >= 400 && res.status < 500) {
                            const text = await safeText(res);
                            throw new Error(`subscribe failed ${res.status}: ${text}`);
                        }
                        // 5xx: retry with backoff
                        backoff = nextBackoff(backoff, this.maxBackoffMs);
                        await sleep(jitter(backoff * 0.5, backoff * 1.5));
                        continue;
                    }

                    const json = await res.json().catch(() => ({}));
                    const arr: T[] = Array.isArray(json?.events) ? json.events : [];

                    for (const ev of arr) {
                        if (this.dedupe) {
                            const id = (ev as any)?.id;
                            if (id && typeof id === 'string') {
                                if (seenIds.has(id)) continue;
                                seenIds.add(id);
                                if (seenIds.size > 50_000) {
                                    // simple leak guard
                                    for (const x of seenIds) { seenIds.delete(x); break; }
                                }
                            }
                        }
                        push(ev);
                    }

                    backoff = 0;
                    continue;
                } catch (e: any) {
                    clearTimeout(timer);
                    if (closed) break;
                    // Abort from external signal or close() should stop the loop
                    if (e?.name === 'AbortError') {
                        if (opts.signal?.aborted || closed) break;
                        // request-level timeout → immediate retry with tiny jitter
                        await sleep(jitter(30, 90));
                        continue;
                    }
                    // network error → exponential backoff
                    backoff = nextBackoff(backoff, this.maxBackoffMs);
                    await sleep(jitter(backoff * 0.5, backoff * 1.5));
                }
            }
        };

        // kick off the loop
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
                    // ensure we stop loop if consumer breaks early
                    if (!closed) this.close();
                }
            },
        };
    }

    // ---- internals ----
    private async fetchJson(path: string, init: RequestInit = {}) {
        const res = await (this.fetchImpl)(
            `${this.baseURL}${path}`,
            {
                ...init,
                headers: { ...(init.headers || {}), ...(this.headers || {}) },
            },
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

function anySignal(signals: AbortSignal[]): AbortSignal {
    const ctrl = new AbortController();
    const onAbort = () => ctrl.abort();
    for (const s of signals) {
        if (s.aborted) return s;
        s.addEventListener('abort', onAbort, { once: true });
    }
    return ctrl.signal;
}

async function safeText(res: Response) {
    try { return await res.text(); } catch { return ''; }
}
