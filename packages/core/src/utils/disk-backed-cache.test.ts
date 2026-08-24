import assert from 'node:assert/strict';
import { promises as fs } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { createHash } from 'node:crypto';
import { DiskBackedCache } from './disk-backed-cache.js';

interface Deferred {
  promise: Promise<void>;
  resolve: () => void;
  reject: (error: unknown) => void;
}

interface PendingWrite {
  file: string;
  data: unknown;
  rest: unknown[];
  deferred: Deferred;
}

interface PendingRemoval {
  file: string;
  rest: unknown[];
  deferred: Deferred;
}

function deferred(): Deferred {
  let resolve!: () => void;
  let reject!: (error: unknown) => void;
  const promise = new Promise<void>((resolvePromise, rejectPromise) => {
    resolve = resolvePromise;
    reject = rejectPromise;
  });
  return { promise, resolve, reject };
}

// Every test temporarily intercepts process-global fs promises. Keep the
// cases serialized even when node:test schedules top-level tests concurrently.
let serialTail = Promise.resolve();
function serial<T>(run: () => Promise<T>): () => Promise<T> {
  const previous = serialTail;
  let release!: () => void;
  serialTail = new Promise<void>((resolve) => {
    release = resolve;
  });
  return async () => {
    await previous;
    try {
      return await run();
    } finally {
      release();
    }
  };
}

async function waitFor(
  predicate: () => boolean,
  message: string
): Promise<void> {
  for (let i = 0; i < 100; i++) {
    if (predicate()) return;
    await new Promise<void>((resolve) => setTimeout(resolve, 1));
  }
  assert.fail(message);
}

function fileFor(root: string, name: string, key: string): string {
  return path.join(root, name, createHash('sha1').update(key).digest('hex'));
}

function installFsGate(root: string, name: string) {
  const fsAny = fs as any;
  const originalWriteFile = fsAny.writeFile.bind(fsAny);
  const originalRm = fsAny.rm.bind(fsAny);
  const writes: PendingWrite[] = [];
  const removals: PendingRemoval[] = [];
  const releasedWrites = new Set<number>();
  const releasedRemovals = new Set<number>();
  const dataDir = path.join(root, name);
  const isDataFile = (file: unknown): file is string => {
    const value = String(file);
    return (
      path.dirname(value) === dataDir &&
      /^[0-9a-f]{40}$/.test(path.basename(value))
    );
  };

  fsAny.writeFile = (file: unknown, data: unknown, ...rest: unknown[]) => {
    if (!isDataFile(file)) return originalWriteFile(file, data, ...rest);
    const gate = deferred();
    writes.push({ file: String(file), data, rest, deferred: gate });
    return gate.promise;
  };
  fsAny.rm = (file: unknown, ...rest: unknown[]) => {
    if (!isDataFile(file)) return originalRm(file, ...rest);
    const gate = deferred();
    removals.push({ file: String(file), rest, deferred: gate });
    return gate.promise;
  };

  return {
    writes,
    removals,
    async releaseWrite(index: number): Promise<void> {
      if (releasedWrites.has(index)) return;
      const write = writes[index];
      assert.ok(write, `missing pending write ${index}`);
      releasedWrites.add(index);
      await originalWriteFile(write.file, write.data, ...write.rest);
      write.deferred.resolve();
    },
    failWrite(
      index: number,
      error: Error = new Error('injected write failure')
    ): void {
      if (releasedWrites.has(index)) return;
      const write = writes[index];
      assert.ok(write, `missing pending write ${index}`);
      releasedWrites.add(index);
      write.deferred.reject(error);
    },
    async releaseRemoval(index: number): Promise<void> {
      if (releasedRemovals.has(index)) return;
      const removal = removals[index];
      assert.ok(removal, `missing pending removal ${index}`);
      releasedRemovals.add(index);
      await originalRm(removal.file, ...removal.rest);
      removal.deferred.resolve();
    },
    async releaseAll(): Promise<void> {
      for (let pass = 0; pass < 10; pass++) {
        const writesBefore = writes.length;
        for (let i = 0; i < writesBefore; i++) await this.releaseWrite(i);
        const removalsBefore = removals.length;
        for (let i = 0; i < removalsBefore; i++) {
          await this.releaseRemoval(i);
        }
        if (
          writes.length === writesBefore &&
          removals.length === removalsBefore
        ) {
          return;
        }
        await new Promise<void>((resolve) => setTimeout(resolve, 1));
      }
    },
    restore(): void {
      fsAny.writeFile = originalWriteFile;
      fsAny.rm = originalRm;
    },
  };
}

function cacheOptions(root: string, name: string, maxDiskBytes = 100) {
  return {
    name,
    dir: root,
    maxMemBytes: 0,
    maxDiskBytes,
    serialize: (value: string) => Buffer.from(value),
    deserialize: (value: Buffer) => value.toString(),
    sizeOf: (value: string) => Buffer.byteLength(value),
  };
}

test(
  'same-key writes are ordered and getAsync sees the latest value',
  { concurrency: false },
  serial(async () => {
    const root = await fs.mkdtemp(path.join(os.tmpdir(), 'aio-disk-cache-'));
    const name = 'same-key';
    const gate = installFsGate(root, name);
    const cache = new DiskBackedCache(cacheOptions(root, name));
    try {
      await cache.whenReady();
      cache.set('key', 'old');
      cache.set('key', 'new');
      await waitFor(
        () => gate.writes.length === 1,
        'first write did not start'
      );
      assert.deepEqual(gate.writes[0]?.data, Buffer.from('old'));

      await gate.releaseWrite(0);
      await waitFor(
        () => gate.writes.length === 2,
        'second write did not start'
      );
      await gate.releaseWrite(1);
      await cache.flush();

      assert.equal(
        await fs.readFile(fileFor(root, name, 'key'), 'utf8'),
        'new'
      );
      assert.equal(await cache.getAsync('key'), 'new');
    } finally {
      await gate.releaseAll();
      await cache.close();
      gate.restore();
      await fs.rm(root, { recursive: true, force: true });
    }
  })
);

test(
  'eviction waits for a pending write before removing its file',
  { concurrency: false },
  serial(async () => {
    const root = await fs.mkdtemp(path.join(os.tmpdir(), 'aio-disk-cache-'));
    const name = 'eviction';
    const gate = installFsGate(root, name);
    const cache = new DiskBackedCache(cacheOptions(root, name, 3));
    try {
      await cache.whenReady();
      cache.set('evicted', 'old');
      cache.set('kept', 'new');
      await waitFor(() => gate.writes.length === 2, 'writes did not start');
      assert.equal(gate.removals.length, 0);

      await gate.releaseWrite(0);
      await waitFor(
        () => gate.removals.length === 1,
        'eviction removal did not wait for the write'
      );
      await gate.releaseRemoval(0);
      await gate.releaseWrite(1);
      await cache.flush();

      await assert.rejects(fs.readFile(fileFor(root, name, 'evicted')));
      assert.equal(
        await fs.readFile(fileFor(root, name, 'kept'), 'utf8'),
        'new'
      );
      assert.deepEqual(cache.stats(), {
        memBytes: 0,
        memCount: 0,
        diskBytes: 3,
        diskCount: 1,
        hits: 0,
        misses: 0,
        diskHits: 0,
        hitRate: 0,
      });
    } finally {
      await gate.releaseAll();
      await cache.close();
      gate.restore();
      await fs.rm(root, { recursive: true, force: true });
    }
  })
);

test(
  'delete followed by reinsert preserves the reinserted value',
  { concurrency: false },
  serial(async () => {
    const root = await fs.mkdtemp(path.join(os.tmpdir(), 'aio-disk-cache-'));
    const name = 'delete-reinsert';
    const gate = installFsGate(root, name);
    const cache = new DiskBackedCache(cacheOptions(root, name));
    try {
      await cache.whenReady();
      cache.set('key', 'old');
      await waitFor(() => gate.writes.length === 1, 'write did not start');
      const deletion = cache.delete('key');
      cache.set('key', 'new');
      await new Promise<void>((resolve) => setTimeout(resolve, 1));
      assert.equal(gate.removals.length, 0);

      await gate.releaseWrite(0);
      await waitFor(() => gate.removals.length === 1, 'delete did not start');
      await gate.releaseRemoval(0);
      await waitFor(() => gate.writes.length === 2, 'reinsert did not start');
      await gate.releaseWrite(1);
      await deletion;
      await cache.flush();

      assert.equal(
        await fs.readFile(fileFor(root, name, 'key'), 'utf8'),
        'new'
      );
      assert.equal(await cache.getAsync('key'), 'new');
    } finally {
      await gate.releaseAll();
      await cache.close();
      gate.restore();
      await fs.rm(root, { recursive: true, force: true });
    }
  })
);

test(
  'a later delete is ordered after a reinsert behind an older removal',
  { concurrency: false },
  serial(async () => {
    const root = await fs.mkdtemp(path.join(os.tmpdir(), 'aio-disk-cache-'));
    const name = 'removal-generation';
    const gate = installFsGate(root, name);
    const cache = new DiskBackedCache(cacheOptions(root, name, 3));
    try {
      await cache.whenReady();
      cache.set('evicted', 'old');
      cache.set('kept', 'new');
      await waitFor(
        () => gate.writes.length === 2,
        'initial writes did not start'
      );
      await gate.releaseWrite(0);
      await waitFor(
        () => gate.removals.length === 1,
        'initial removal did not start'
      );

      cache.set('evicted', 'new');
      const deletion = cache.delete('evicted');
      await new Promise<void>((resolve) => setTimeout(resolve, 1));
      assert.equal(gate.removals.length, 1);

      await gate.releaseRemoval(0);
      await gate.releaseWrite(1);
      await waitFor(
        () => gate.removals.length === 2,
        'evicted keeper removal did not start'
      );
      await gate.releaseRemoval(1);
      await waitFor(
        () => gate.writes.length === 3,
        'reinsert write did not start'
      );
      await gate.releaseWrite(2);
      await waitFor(
        () => gate.removals.length === 3,
        'later removal did not start'
      );
      await gate.releaseRemoval(2);
      await deletion;
      await cache.flush();

      await assert.rejects(fs.readFile(fileFor(root, name, 'evicted')));
      assert.equal(cache.stats().diskCount, 0);
      assert.equal(cache.stats().diskBytes, 0);
      await assert.rejects(fs.readFile(fileFor(root, name, 'kept')));
    } finally {
      await gate.releaseAll();
      await cache.close();
      gate.restore();
      await fs.rm(root, { recursive: true, force: true });
    }
  })
);

test(
  'clear cannot be repopulated by an older pending write',
  { concurrency: false },
  serial(async () => {
    const root = await fs.mkdtemp(path.join(os.tmpdir(), 'aio-disk-cache-'));
    const name = 'clear';
    const gate = installFsGate(root, name);
    const cache = new DiskBackedCache(cacheOptions(root, name));
    try {
      await cache.whenReady();
      cache.set('key', 'old');
      await waitFor(() => gate.writes.length === 1, 'write did not start');
      const clearing = cache.clear();
      let clearDone = false;
      void clearing.then(() => {
        clearDone = true;
      });
      await new Promise<void>((resolve) => setTimeout(resolve, 1));
      assert.equal(clearDone, false);
      await gate.releaseWrite(0);
      await clearing;
      await cache.flush();

      await assert.rejects(fs.readFile(fileFor(root, name, 'key')));
      assert.equal(await cache.getAsync('key'), undefined);
      assert.equal(cache.stats().diskCount, 0);
    } finally {
      await gate.releaseAll();
      await cache.close();
      gate.restore();
      await fs.rm(root, { recursive: true, force: true });
    }
  })
);

test(
  'a set issued after clear survives the clear barrier',
  { concurrency: false },
  serial(async () => {
    const root = await fs.mkdtemp(path.join(os.tmpdir(), 'aio-disk-cache-'));
    const name = 'clear-reinsert';
    const gate = installFsGate(root, name);
    const cache = new DiskBackedCache(cacheOptions(root, name));
    try {
      await cache.whenReady();
      cache.set('key', 'old');
      await waitFor(() => gate.writes.length === 1, 'old write did not start');
      const clearing = cache.clear();
      cache.set('key', 'new');
      let clearDone = false;
      void clearing.then(() => {
        clearDone = true;
      });
      await new Promise<void>((resolve) => setTimeout(resolve, 1));
      assert.equal(clearDone, false);

      await gate.releaseWrite(0);
      await clearing;
      await waitFor(() => gate.writes.length === 2, 'new write did not start');
      await gate.releaseWrite(1);
      await cache.flush();

      assert.equal(
        await fs.readFile(fileFor(root, name, 'key'), 'utf8'),
        'new'
      );
      assert.equal(await cache.getAsync('key'), 'new');
    } finally {
      await gate.releaseAll();
      await cache.close();
      gate.restore();
      await fs.rm(root, { recursive: true, force: true });
    }
  })
);

test(
  'pending write count is capped and skipped entries do not enter the index',
  { concurrency: false },
  serial(async () => {
    const root = await fs.mkdtemp(path.join(os.tmpdir(), 'aio-disk-cache-'));
    const name = 'count-cap';
    const gate = installFsGate(root, name);
    const cache = new DiskBackedCache(cacheOptions(root, name, 1024));
    try {
      await cache.whenReady();
      for (let i = 0; i < 70; i++) cache.set(`key-${i}`, 'x');
      await waitFor(
        () => gate.writes.length === 64,
        'count cap did not engage'
      );
      assert.equal(cache.stats().diskCount, 64);
      await gate.releaseAll();
      await cache.flush();
      assert.equal(cache.stats().diskCount, 64);
    } finally {
      await gate.releaseAll();
      await cache.close();
      gate.restore();
      await fs.rm(root, { recursive: true, force: true });
    }
  })
);

test(
  'pending write bytes are capped before the next serialized payload',
  { concurrency: false },
  serial(async () => {
    const root = await fs.mkdtemp(path.join(os.tmpdir(), 'aio-disk-cache-'));
    const name = 'bytes-cap';
    const gate = installFsGate(root, name);
    const cache = new DiskBackedCache({
      ...cacheOptions(root, name, 1024 * 1024 * 1024),
      // Keep serialized payloads tiny while exercising the pending-byte limit.
      sizeOf: () => 3 * 1024 * 1024,
    });
    try {
      await cache.whenReady();
      for (let i = 0; i < 43; i++) cache.set(`key-${i}`, 'x');
      await waitFor(() => gate.writes.length === 42, 'byte cap did not engage');
      assert.equal(cache.stats().diskCount, 42);
      await gate.releaseAll();
      await cache.flush();
      assert.equal(cache.stats().diskCount, 42);
    } finally {
      await gate.releaseAll();
      await cache.close();
      gate.restore();
      await fs.rm(root, { recursive: true, force: true });
    }
  })
);

test(
  'failed serialize-into writes release their pooled slot and clean the index',
  { concurrency: false },
  serial(async () => {
    const root = await fs.mkdtemp(path.join(os.tmpdir(), 'aio-disk-cache-'));
    const name = 'serialize-failure';
    const gate = installFsGate(root, name);
    const cache = new DiskBackedCache({
      ...cacheOptions(root, name),
      serializeInto: (value: string, dst: Buffer) => {
        dst.write(value);
        return Buffer.byteLength(value);
      },
      serializedSize: (value: string) => Buffer.byteLength(value),
    });
    try {
      await cache.whenReady();
      cache.set('bad', 'bad');
      await waitFor(
        () => gate.writes.length === 1,
        'failed write did not start'
      );
      gate.failWrite(0);
      await waitFor(
        () => gate.removals.length === 1,
        'failed write cleanup did not start'
      );
      await gate.releaseRemoval(0);
      await cache.flush();
      assert.equal(cache.stats().diskCount, 0);

      cache.set('good', 'good');
      await waitFor(
        () => gate.writes.length === 2,
        'recovery write did not start'
      );
      await gate.releaseWrite(1);
      await cache.flush();
      assert.equal(
        await fs.readFile(fileFor(root, name, 'good'), 'utf8'),
        'good'
      );
      assert.equal(cache.stats().diskCount, 1);
    } finally {
      await gate.releaseAll();
      await cache.close();
      gate.restore();
      await fs.rm(root, { recursive: true, force: true });
    }
  })
);
