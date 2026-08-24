import assert from 'node:assert/strict';
import { Readable } from 'node:stream';
import test from 'node:test';
import {
  CommandPriority,
  type NzbSegmentRef,
  type SegmentData,
} from '../types.js';
import { ArticleNotFoundError } from '../nntp/errors.js';
import type { MultiProviderPool } from './multi-provider-pool.js';
import { SegmentsStream } from './segments-stream.js';

interface SharedHandle {
  data: SegmentData;
  owned: boolean;
  release(): void;
}

interface Waiter {
  deliver(handle: SharedHandle): void;
  fail(error: unknown): void;
}

/** Minimal deterministic implementation of fetchSegmentShared's contract. */
class TestSharedPool {
  readonly bodyFetches = new Map<string, number>();
  sharedCalls = 0;
  releases = 0;
  activeFetches = 0;
  maxActiveFetches = 0;
  private inflight = new Map<
    string,
    { waiters: Set<Waiter>; controller: AbortController }
  >();

  constructor(
    private readonly fetchBody: (
      segment: NzbSegmentRef,
      signal: AbortSignal
    ) => Promise<SegmentData>,
    private readonly opts: { poisonAfterLastRelease?: boolean } = {}
  ) {}

  fetchSegmentShared(
    segment: NzbSegmentRef,
    _nzbHash: string,
    signal: AbortSignal | undefined,
    _priority: CommandPriority
  ): Promise<SharedHandle> {
    this.sharedCalls++;
    const id = segment.messageId;
    let flight = this.inflight.get(id);
    if (!flight) {
      flight = { waiters: new Set(), controller: new AbortController() };
      this.inflight.set(id, flight);
      this.bodyFetches.set(id, (this.bodyFetches.get(id) ?? 0) + 1);
      const started = flight;
      this.activeFetches++;
      this.maxActiveFetches = Math.max(
        this.maxActiveFetches,
        this.activeFetches
      );
      void Promise.resolve()
        .then(() => this.fetchBody(segment, started.controller.signal))
        .then(
          (data) => {
            this.activeFetches--;
            this.inflight.delete(id);
            let releasesRemaining = started.waiters.size;
            for (const waiter of started.waiters) {
              let released = false;
              waiter.deliver({
                data,
                owned: true,
                release: () => {
                  if (released) return;
                  released = true;
                  this.releases++;
                  releasesRemaining--;
                  if (
                    this.opts.poisonAfterLastRelease &&
                    releasesRemaining === 0
                  ) {
                    data.body.fill(0xdb);
                  }
                },
              });
            }
          },
          (error) => {
            this.activeFetches--;
            this.inflight.delete(id);
            for (const waiter of started.waiters) waiter.fail(error);
          }
        );
    }
    const joined = flight;
    return new Promise<SharedHandle>((resolve, reject) => {
      let onAbort: (() => void) | undefined;
      const waiter: Waiter = {
        deliver: (handle) => {
          if (onAbort) signal!.removeEventListener('abort', onAbort);
          resolve(handle);
        },
        fail: reject,
      };
      joined.waiters.add(waiter);
      if (signal) {
        onAbort = () => {
          joined.waiters.delete(waiter);
          if (joined.waiters.size === 0) joined.controller.abort();
          reject(new Error('aborted'));
        };
        signal.addEventListener('abort', onAbort, { once: true });
      }
    });
  }
}

function deferred(): { promise: Promise<void>; resolve: () => void } {
  let resolve!: () => void;
  const promise = new Promise<void>((done) => {
    resolve = done;
  });
  return { promise, resolve };
}

async function waitUntil(predicate: () => boolean): Promise<void> {
  for (let i = 0; i < 100; i++) {
    if (predicate()) return;
    await new Promise<void>((resolve) => setImmediate(resolve));
  }
  throw new Error('condition was not reached');
}

async function collect(stream: Readable): Promise<Buffer> {
  const chunks: Buffer[] = [];
  for await (const chunk of stream) chunks.push(Buffer.from(chunk));
  return Buffer.concat(chunks);
}

async function collectAfterReadable(stream: Readable): Promise<Buffer> {
  await new Promise<void>((resolve) => stream.once('readable', resolve));
  const chunks: Buffer[] = [];
  let chunk: Buffer | null;
  while ((chunk = stream.read()) !== null) chunks.push(Buffer.from(chunk));
  return Buffer.concat(chunks);
}

function streamFor(
  pool: TestSharedPool,
  segments: NzbSegmentRef[],
  opts?: {
    signal?: AbortSignal;
    skipBytes?: number;
    limitBytes?: number;
    maxWorkers?: number;
    sizeForSegment?: (idx: number) => number | undefined;
    onHole?: (
      idx: number,
      bytes: number,
      kind: 'missing' | 'undecodable'
    ) => 'pad' | 'fail';
    knownHoles?: ReadonlySet<number>;
  }
): SegmentsStream {
  return new SegmentsStream({
    pool: pool as unknown as MultiProviderPool,
    segments,
    nzbHash: 'test-nzb',
    maxWorkers: opts?.maxWorkers ?? 4,
    bufferSizeBytes: 4 * 1024 * 1024,
    priority: CommandPriority.High,
    ...opts,
  });
}

test('concurrent streams singleflight an identical message-id', async () => {
  const gate = deferred();
  const source = Buffer.from('one shared article');
  const pool = new TestSharedPool(async () => {
    await gate.promise;
    return { body: source, size: source.length };
  });

  const segment = { messageId: 'same-id', bytes: source.length };
  const first = collect(streamFor(pool, [segment]));
  const second = collect(streamFor(pool, [segment]));
  await waitUntil(() => pool.bodyFetches.get('same-id') === 1);
  gate.resolve();

  const [a, b] = await Promise.all([first, second]);
  assert.equal(pool.bodyFetches.get('same-id'), 1);
  assert.equal(pool.sharedCalls, 2);
  assert.equal(pool.releases, 2);
  assert.deepEqual(a, source);
  assert.deepEqual(b, source);
});

test('destroying one shared waiter does not poison another', async () => {
  const gate = deferred();
  const source = Buffer.from('surviving waiter bytes');
  let sharedSignal: AbortSignal | undefined;
  const pool = new TestSharedPool(async (_segment, signal) => {
    sharedSignal = signal;
    await gate.promise;
    assert.equal(signal?.aborted, false);
    return { body: source, size: source.length };
  });

  const segment = { messageId: 'abort-shared-id', bytes: source.length };
  const abandoned = streamFor(pool, [segment]);
  const survivor = streamFor(pool, [segment]);
  const abandonedRead = collect(abandoned);
  const survivorRead = collect(survivor);
  await waitUntil(() => pool.bodyFetches.get('abort-shared-id') === 1);
  await new Promise<void>((resolve) => setImmediate(resolve));

  abandoned.destroy();
  gate.resolve();

  assert.deepEqual(await survivorRead, source);
  await assert.rejects(abandonedRead, /Premature close/);
  assert.equal(pool.bodyFetches.get('abort-shared-id'), 1);
  assert.equal(sharedSignal?.aborted, false);
  assert.equal(pool.releases, 1);
});

test('shared segment copies preserve ordered skip and exact limit bytes', async () => {
  const bodies = new Map<string, Buffer>([
    ['part-0', Buffer.from('012345')],
    ['part-1', Buffer.from('abcdef')],
    ['part-2', Buffer.from('UVWXYZ')],
  ]);
  const pool = new TestSharedPool(async (segment) => {
    const source = bodies.get(segment.messageId)!;
    // Complete out of order to prove the stream still emits file order.
    await new Promise((resolve) =>
      setTimeout(resolve, segment.messageId === 'part-0' ? 10 : 0)
    );
    return { body: source, size: source.length };
  });

  const segments = [...bodies].map(([messageId, body]) => ({
    messageId,
    bytes: body.length,
  }));
  const all = Buffer.concat([...bodies.values()]);
  const actual = await collect(
    streamFor(pool, segments, { skipBytes: 4, limitBytes: 9 })
  );

  assert.deepEqual(actual, all.subarray(4, 13));
});

test('shared bodies remain intact after the last arena release', async () => {
  const gate = deferred();
  const source = Buffer.from('arena bytes must be copied');
  const expected = Buffer.from(source);
  const pool = new TestSharedPool(
    async () => {
      await gate.promise;
      return { body: source, size: source.length };
    },
    { poisonAfterLastRelease: true }
  );
  const segment = { messageId: 'poison-id', bytes: source.length };
  const first = collectAfterReadable(streamFor(pool, [segment]));
  const second = collectAfterReadable(streamFor(pool, [segment]));

  await waitUntil(() => pool.bodyFetches.get('poison-id') === 1);
  gate.resolve();
  await waitUntil(() => pool.releases === 2);

  assert.deepEqual(await first, expected);
  assert.deepEqual(await second, expected);
});

test('under-declared oversized bodies use an owned copy', async () => {
  const source = Buffer.alloc((1 << 20) + 1, 0x5a);
  const pool = new TestSharedPool(async () => ({
    body: source,
    size: source.length,
  }));

  const actual = await collect(
    streamFor(pool, [{ messageId: 'oversized-id', bytes: 1 }])
  );

  assert.deepEqual(actual, source);
  assert.equal(actual.length, (1 << 20) + 1);
});

test('definitive missing segments pad only with an exact owner-approved size', async () => {
  const tail = Buffer.from('tail');
  const pool = new TestSharedPool(async (segment) => {
    if (segment.messageId === 'missing-id') {
      throw new ArticleNotFoundError('missing', { allProviders: true });
    }
    return { body: tail, size: tail.length };
  });
  const decisions: Array<{ idx: number; bytes: number; kind: string }> = [];

  const actual = await collect(
    streamFor(
      pool,
      [
        { messageId: 'missing-id', bytes: 3 },
        { messageId: 'tail-id', bytes: tail.length },
      ],
      {
        sizeForSegment: (idx) => (idx === 0 ? 3 : tail.length),
        onHole: (idx, bytes, kind) => {
          decisions.push({ idx, bytes, kind });
          return 'pad';
        },
      }
    )
  );

  assert.deepEqual(actual, Buffer.concat([Buffer.alloc(3), tail]));
  assert.deepEqual(decisions, [{ idx: 0, bytes: 3, kind: 'missing' }]);
});

test('definitive missing segments still fail when padding is refused', async () => {
  const pool = new TestSharedPool(async () => {
    throw new ArticleNotFoundError('missing and refused', {
      allProviders: true,
    });
  });

  await assert.rejects(
    collect(
      streamFor(pool, [{ messageId: 'refused-id', bytes: 3 }], {
        sizeForSegment: () => 3,
        onHole: () => 'fail',
      })
    ),
    /missing and refused/
  );
});

test('destroying the last waiter aborts the shared queued fetch', async () => {
  let sharedSignal: AbortSignal | undefined;
  const pool = new TestSharedPool(
    async (_segment, signal) =>
      await new Promise<SegmentData>((_resolve, reject) => {
        sharedSignal = signal;
        signal.addEventListener(
          'abort',
          () => reject(new Error('queued fetch aborted')),
          { once: true }
        );
      })
  );
  const stream = streamFor(pool, [{ messageId: 'queued-id', bytes: 4 }]);
  const read = collect(stream);

  await waitUntil(
    () => pool.bodyFetches.get('queued-id') === 1 && sharedSignal !== undefined
  );
  stream.destroy();

  await assert.rejects(read, /Premature close/);
  await waitUntil(
    () => sharedSignal?.aborted === true && pool.activeFetches === 0
  );
  assert.equal(pool.releases, 0);
});

test('distinct message IDs stay within the stream worker bound', async () => {
  const gate = deferred();
  const bodies = new Map(
    Array.from({ length: 5 }, (_, idx) => [
      `id-${idx}`,
      Buffer.from(`body-${idx}`),
    ])
  );
  const pool = new TestSharedPool(async (segment) => {
    await gate.promise;
    const body = bodies.get(segment.messageId)!;
    return { body, size: body.length };
  });
  const segments = [...bodies].map(([messageId, body]) => ({
    messageId,
    bytes: body.length,
  }));
  const read = collect(streamFor(pool, segments, { maxWorkers: 2 }));

  await waitUntil(() => pool.maxActiveFetches === 2);
  assert.equal(pool.bodyFetches.size, 2);
  gate.resolve();

  assert.deepEqual(await read, Buffer.concat([...bodies.values()]));
  assert.ok(pool.maxActiveFetches <= 2);
});
