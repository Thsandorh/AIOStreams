import { createHash } from 'crypto';
import { promises as fs } from 'fs';
import path from 'path';
import { createLogger } from '../logging/logger.js';

const logger = createLogger('disk-cache');

/**
 * Codecs + budgets for a {@link DiskBackedCache}. Value-generic: the caller
 * supplies (de)serialisers and a weigher so the same module can back hot binary
 * segment payloads today and torrent/NZB download managers later.
 */
export interface DiskBackedCacheOptions<V> {
  /** Namespace → subdirectory + index file name. Must be filesystem-safe. */
  name: string;
  /** Base directory; the cache lives under `${dir}/${name}/`. */
  dir: string;
  /** L1 (in-memory) byte budget. `0` disables the memory tier. */
  maxMemBytes: number;
  /** L2 (on-disk) byte budget. `0` disables the disk tier. */
  maxDiskBytes: number;
  serialize: (value: V) => Buffer;
  deserialize: (buf: Buffer) => V;
  /** Decoded byte weight of a value (drives both budgets). */
  sizeOf: (value: V) => number;
  /**
   * Optional zero-alloc serializer: write the full serialized form of `value`
   * into `dst` (≥ {@link serializedSize} bytes) and return the bytes written.
   * When provided (with {@link serializedSize}), disk writes serialize
   * synchronously in {@link DiskBackedCache.set} through a pooled, recycled
   * write-buffer ring, so a transient/pooled `value` body is captured before it
   * can be reused, with no per-write `Buffer.concat`. Falls back to
   * {@link serialize} when absent.
   */
  serializeInto?: (value: V, dst: Buffer) => number;
  /** Exact serialized byte length of `value`. Required iff {@link serializeInto} is set. */
  serializedSize?: (value: V) => number;
}

interface MemEntry<V> {
  value: V;
  size: number;
}

interface DiskEntry {
  size: number;
}

export interface DiskBackedCacheStats {
  memBytes: number;
  memCount: number;
  diskBytes: number;
  diskCount: number;
  hits: number;
  misses: number;
  /** Subset of hits that were served from the disk tier. */
  diskHits: number;
  hitRate: number;
}

/**
 * Live registry of all {@link DiskBackedCache} instances so the dashboard can
 * surface them alongside the Redis/SQL/memory caches. Instances register on
 * construction and unregister on {@link DiskBackedCache.close}.
 */
const diskCacheRegistry = new Set<DiskBackedCache<unknown>>();

/** Snapshot every live disk-backed cache for the dashboard cache page. */
export function describeDiskCaches(): {
  name: string;
  maxMemBytes: number;
  maxDiskBytes: number;
  stats: DiskBackedCacheStats;
}[] {
  return [...diskCacheRegistry].map((c) => ({
    name: c.name,
    maxMemBytes: c.maxMemBytes,
    maxDiskBytes: c.maxDiskBytes,
    stats: c.stats(),
  }));
}

/** Clear one registered disk cache by name. Returns false if not found. */
export async function clearDiskCacheByName(name: string): Promise<boolean> {
  const cache = [...diskCacheRegistry].find((c) => c.name === name);
  if (!cache) return false;
  await cache.clear();
  return true;
}

/**
 * Drain in-flight writes and persist every registered disk cache's index.
 */
export async function flushAllDiskCaches(): Promise<void> {
  await Promise.allSettled([...diskCacheRegistry].map((c) => c.flush()));
}

/**
 * Two-tier, byte-bounded, restart-surviving cache: a hot in-memory LRU (L1) in
 * front of an on-disk LRU overflow (L2). One file per key under a namespaced
 * directory, plus a persisted index so the disk budget + LRU survive restarts.
 *
 * Modelled on StremThru's `internal/cache/disk_backed.go` but value-generic via
 * injected codecs. Deliberately independent of the Redis/SQL {@link Cache}: the
 * semantics differ (sync hot-path `get`, byte-bounded eviction, binary values).
 *
 * Writes are write-through but non-blocking: `set` updates L1 synchronously and
 * persists to disk in the background, so the hot path never awaits disk I/O.
 */
export class DiskBackedCache<V> {
  private mem = new Map<string, MemEntry<V>>();
  private memBytes = 0;
  /** L2 index, insertion-order = LRU order (re-inserted on access). */
  private disk = new Map<string, DiskEntry>();
  private diskBytes = 0;

  private hits = 0;
  private misses = 0;
  private diskHits = 0;

  private readonly dir: string;
  private readonly indexPath: string;
  private readonly opts: DiskBackedCacheOptions<V>;

  /**
   * In-flight disk operations keyed by file key, so reads can await
   * consistency. The promise is a tail: every later operation for a key is
   * appended to it, rather than replacing it.
   */
  private pendingWrites = new Map<string, Promise<void>>();
  /** Approximate bytes held by in-flight disk writes (serialized payloads). */
  private pendingWriteBytes = 0;
  /** Number of serialized writes currently retained by the operation tails. */
  private pendingWriteCount = 0;
  /** Logical generation for each file key; incremented by every mutation. */
  private keyGenerations = new Map<string, number>();
  /** Removal generation currently represented by each pending rm operation. */
  private pendingRemovals = new Map<string, number>();
  /** Global barrier installed by clear(); later writes wait behind it. */
  private clearTail: Promise<void> = Promise.resolve();
  /** Invalidates an in-progress initial load when clear() is called early. */
  private clearGeneration = 0;
  /** Serialises index persistence. */
  private indexFlush: Promise<void> = Promise.resolve();
  private indexDirty = false;
  /** Pending debounced index-persist timer (see {@link scheduleIndexFlush}). */
  private flushTimer?: NodeJS.Timeout;
  private ready: Promise<void>;
  private closed = false;

  constructor(opts: DiskBackedCacheOptions<V>) {
    this.opts = opts;
    this.dir = path.join(opts.dir, opts.name);
    this.indexPath = path.join(opts.dir, `${opts.name}.index.json`);
    this.ready = this.load();
    diskCacheRegistry.add(this as DiskBackedCache<unknown>);
  }

  /** Namespace of this cache (drives the on-disk subdirectory + index file). */
  get name(): string {
    return this.opts.name;
  }

  /** L1 (memory) byte budget. */
  get maxMemBytes(): number {
    return this.opts.maxMemBytes;
  }

  /** L2 (disk) byte budget. */
  get maxDiskBytes(): number {
    return this.opts.maxDiskBytes;
  }

  /** Resolves once the on-disk index has been loaded + reconciled. */
  whenReady(): Promise<void> {
    return this.ready;
  }

  private diskEnabled(): boolean {
    return this.opts.maxDiskBytes > 0;
  }

  private fileKey(key: string): string {
    return createHash('sha1').update(key).digest('hex');
  }

  private filePath(fileKey: string): string {
    return path.join(this.dir, fileKey);
  }

  /** Load the persisted index, then reconcile index ↔ files (drop orphans). */
  private async load(): Promise<void> {
    if (!this.diskEnabled()) return;
    const loadGeneration = this.clearGeneration;
    try {
      await fs.mkdir(this.dir, { recursive: true });
      let entries: Array<[string, DiskEntry]> = [];
      try {
        const raw = await fs.readFile(this.indexPath, 'utf8');
        const parsed = JSON.parse(raw) as Record<string, DiskEntry>;
        entries = Object.entries(parsed);
      } catch {
        // No index yet — first run or it was removed.
      }
      // Index → drop entries whose file is missing. If clear() was called
      // while the initial load was waiting on I/O, its newer logical state
      // must win and the stale index must not be reintroduced here.
      if (this.clearGeneration === loadGeneration) {
        const present = new Set(await fs.readdir(this.dir).catch(() => []));
        if (this.clearGeneration !== loadGeneration) return;
        for (const [fileKey, entry] of entries) {
          if (present.has(fileKey) && typeof entry?.size === 'number') {
            this.disk.set(fileKey, entry);
            this.diskBytes += entry.size;
          }
        }
        // Files → delete any not referenced by the index (StremThru cleanOrphaned).
        for (const fileKey of present) {
          if (this.clearGeneration !== loadGeneration) return;
          if (!this.disk.has(fileKey)) {
            await fs
              .rm(this.filePath(fileKey), { force: true })
              .catch(() => {});
            if (this.clearGeneration !== loadGeneration) return;
          }
        }
        // The index may have shrunk; trim to budget.
        // load() is the ready barrier for normal operations. Removal of an
        // over-budget entry must therefore not wait on ready itself.
        this.evictDisk(false);
      }
      logger.debug(
        {
          name: this.opts.name,
          diskCount: this.disk.size,
          diskBytes: this.diskBytes,
        },
        'disk cache loaded'
      );
    } catch (err) {
      logger.warn(
        { name: this.opts.name, err: (err as Error).message },
        'disk cache load failed; continuing memory-only'
      );
    }
  }

  /** Sync L1 lookup for the hot path. Does NOT count a miss (disk may hold it). */
  get(key: string): V | undefined {
    const entry = this.mem.get(key);
    if (!entry) return undefined;
    this.hits++;
    // Refresh LRU recency.
    this.mem.delete(key);
    this.mem.set(key, entry);
    return entry.value;
  }

  /** L1 peek without touching hit/miss counters. */
  private peek(key: string): V | undefined {
    const entry = this.mem.get(key);
    if (!entry) return undefined;
    this.mem.delete(key);
    this.mem.set(key, entry);
    return entry.value;
  }

  /** L1 → L2 lookup; promotes disk hits back into memory. */
  async getAsync(key: string): Promise<V | undefined> {
    if (!this.diskEnabled()) {
      const hot = this.peek(key);
      if (hot !== undefined) {
        this.hits++;
        return hot;
      }
      this.misses++;
      return undefined;
    }
    await this.ready.catch(() => {});
    const fileKey = this.fileKey(key);
    // A clear can be pending without a disk entry, and a write can be queued
    // behind an earlier same-key write. Wait until both the global barrier and
    // the latest keyed tail are stable before consulting either tier.
    await this.awaitLatest(fileKey);
    const hot = this.peek(key);
    if (hot !== undefined) {
      this.hits++;
      return hot;
    }
    if (!this.disk.has(fileKey)) {
      this.misses++;
      return undefined;
    }
    const generation = this.keyGenerations.get(fileKey);
    try {
      const buf = await fs.readFile(this.filePath(fileKey));
      const value = this.opts.deserialize(buf);
      // A delete/eviction/clear may have started while readFile was pending.
      // Do not let that older read promote an entry back into the index.
      if (
        this.keyGenerations.get(fileKey) !== generation ||
        !this.disk.has(fileKey)
      ) {
        return this.getAsync(key);
      }
      const indexedSize =
        this.disk.get(fileKey)?.size ?? this.opts.sizeOf(value);
      this.hits++;
      this.diskHits++;
      // Refresh disk recency + promote to L1.
      this.disk.delete(fileKey);
      this.disk.set(fileKey, { size: indexedSize });
      this.addToMem(key, value, this.opts.sizeOf(value));
      return value;
    } catch {
      // File vanished or is corrupt — drop the index entry.
      await this.dropDisk(fileKey);
      this.misses++;
      return undefined;
    }
  }

  /**
   * Insert into L1 and (unless `skipDisk`) write-through to the disk tier in
   * the background. `skipDisk` is for transient payloads (e.g. import-probe
   * article bodies) that benefit from the hot L1 but would only churn the disk.
   * `skipMem` is for values whose backing memory the caller recycles: the
   * disk serialize copies them out synchronously, but the mem tier must not
   * retain the view.
   */
  set(
    key: string,
    value: V,
    opts?: { skipDisk?: boolean; skipMem?: boolean }
  ): void {
    if (this.closed) return;
    const size = this.opts.sizeOf(value);
    if (size <= 0) return;
    const fitsMem = this.opts.maxMemBytes > 0 && size <= this.opts.maxMemBytes;
    const fitsDisk = this.diskEnabled() && size <= this.opts.maxDiskBytes;
    if (!fitsMem && !fitsDisk) return; // larger than every budget

    if (fitsMem && !opts?.skipMem) {
      this.addToMem(key, value, size);
    } else if (opts?.skipMem) {
      // A recycled value must not leave an older same-key object resident in
      // L1 while getAsync is waiting for the new disk write.
      this.removeFromMem(key);
    }
    if (fitsDisk && !opts?.skipDisk) this.persistToDisk(key, value, size);
  }

  private removeFromMem(key: string): void {
    const existing = this.mem.get(key);
    if (!existing) return;
    this.mem.delete(key);
    this.memBytes -= existing.size;
  }

  private addToMem(key: string, value: V, size: number): void {
    if (this.opts.maxMemBytes <= 0) return;
    const existing = this.mem.get(key);
    if (existing) {
      this.memBytes -= existing.size;
      this.mem.delete(key);
    }
    this.mem.set(key, { value, size });
    this.memBytes += size;
    while (this.memBytes > this.opts.maxMemBytes && this.mem.size > 0) {
      const oldest = this.mem.keys().next().value as string | undefined;
      if (oldest === undefined) break;
      const e = this.mem.get(oldest);
      this.mem.delete(oldest);
      if (e) this.memBytes -= e.size;
    }
  }

  /**
   * Backpressure caps for the background write queue. When a burst of inserts
   * outruns the disk, further persists are *dropped* (the disk tier is
   * best-effort) instead of queueing serialized payloads without bound — an
   * import-sized burst previously held hundreds of MB in `pendingWrites`.
   */
  private static readonly MAX_PENDING_WRITES = 64;
  private static readonly MAX_PENDING_WRITE_BYTES = 128 * 1024 * 1024;

  /**
   * Recycled write-buffer ring for the zero-alloc serialize path. Bounded by the
   * same {@link MAX_PENDING_WRITES} backpressure; a slot returns to the pool once
   * its `fs.writeFile` settles.
   */
  private writePool: Buffer[] = [];

  private acquireWriteBuf(size: number): Buffer {
    const slot = this.writePool.pop();
    if (slot && slot.length >= size) return slot;
    return Buffer.allocUnsafe(Math.max(size, 1 << 20));
  }

  private releaseWriteBuf(buf: Buffer): void {
    if (this.writePool.length < DiskBackedCache.MAX_PENDING_WRITES) {
      this.writePool.push(buf);
    }
  }

  /**
   * Wait for the current clear barrier and the latest operation for a key.
   * Re-checking identities closes the small window where an operation queues
   * another tail while the caller is resuming from an await.
   */
  private async awaitLatest(fileKey: string): Promise<void> {
    for (;;) {
      const clear = this.clearTail;
      await clear.catch(() => {});
      const pending = this.pendingWrites.get(fileKey);
      if (pending) await pending.catch(() => {});
      if (
        clear === this.clearTail &&
        pending === this.pendingWrites.get(fileKey)
      ) {
        return;
      }
    }
  }

  private nextGeneration(fileKey: string): number {
    const generation = (this.keyGenerations.get(fileKey) ?? 0) + 1;
    this.keyGenerations.set(fileKey, generation);
    return generation;
  }

  private isCurrentGeneration(fileKey: string, generation: number): boolean {
    return this.keyGenerations.get(fileKey) === generation;
  }

  /**
   * Append one disk operation to a file-key tail. Tails always settle, even
   * when the underlying filesystem operation fails, so flush/close cannot
   * strand a later operation or a pooled write buffer.
   */
  private enqueueDiskOperation(
    fileKey: string,
    operation: () => Promise<void>,
    opts?: { waitForReady?: boolean }
  ): Promise<void> {
    const waits: Promise<unknown>[] = [this.clearTail];
    const previous = this.pendingWrites.get(fileKey);
    if (previous) waits.push(previous);
    if (opts?.waitForReady) waits.push(this.ready.catch(() => {}));

    const current = Promise.allSettled(waits)
      .then(operation)
      .catch((err) => {
        logger.debug(
          { name: this.opts.name, err: (err as Error).message },
          'disk cache operation failed'
        );
      });
    this.pendingWrites.set(fileKey, current);
    void current.then(
      () => {
        if (this.pendingWrites.get(fileKey) === current) {
          this.pendingWrites.delete(fileKey);
        }
        if (
          !this.pendingWrites.has(fileKey) &&
          !this.pendingRemovals.has(fileKey)
        ) {
          this.keyGenerations.delete(fileKey);
        }
      },
      () => {
        // current is expected to settle, but keep cleanup defensive if the
        // implementation above is changed later.
        if (this.pendingWrites.get(fileKey) === current) {
          this.pendingWrites.delete(fileKey);
        }
        if (
          !this.pendingWrites.has(fileKey) &&
          !this.pendingRemovals.has(fileKey)
        ) {
          this.keyGenerations.delete(fileKey);
        }
      }
    );
    return current;
  }

  /** Update the disk index synchronously; write the file in the background. */
  private persistToDisk(key: string, value: V, size: number): void {
    if (
      this.pendingWriteCount >= DiskBackedCache.MAX_PENDING_WRITES ||
      this.pendingWriteBytes + size > DiskBackedCache.MAX_PENDING_WRITE_BYTES
    ) {
      return; // saturated — skip this persist rather than queue it
    }

    // Zero-alloc path: serialize SYNCHRONOUSLY into a pooled slot (capturing a
    // transient/pooled `value` body before it can be reused), then write the
    // slot's bytes and recycle it. Falls back to the allocating `serialize` when
    // the codec doesn't provide the into-form.
    const into = this.opts.serializeInto;
    const sizer = this.opts.serializedSize;
    let slot: Buffer | undefined;
    let payload: Buffer;
    try {
      if (into && sizer) {
        slot = this.acquireWriteBuf(sizer(value));
        payload = slot.subarray(0, into(value, slot));
      } else {
        payload = this.opts.serialize(value);
      }
    } catch (err) {
      if (slot) this.releaseWriteBuf(slot);
      throw err;
    }

    const fileKey = this.fileKey(key);
    const generation = this.nextGeneration(fileKey);
    const existing = this.disk.get(fileKey);
    if (existing) {
      this.diskBytes -= existing.size;
      this.disk.delete(fileKey);
    }
    this.disk.set(fileKey, { size });
    this.diskBytes += size;
    this.indexDirty = true;
    this.evictDisk();
    this.scheduleIndexFlush();

    this.pendingWriteBytes += size;
    this.pendingWriteCount++;
    const run = async (): Promise<void> => {
      try {
        // set() is intentionally non-blocking, but a write issued before the
        // initial index load must not race load's reconciliation or mkdir.
        await this.ready.catch(() => {});
        await fs.mkdir(this.dir, { recursive: true });
        await fs.writeFile(this.filePath(fileKey), payload);
      } catch (err) {
        // Only the current logical write may remove the index entry. A newer
        // set/delete/eviction has already established the desired state and
        // its operation tail will perform the corresponding filesystem step.
        if (this.isCurrentGeneration(fileKey, generation)) {
          const current = this.disk.get(fileKey);
          if (current) {
            this.disk.delete(fileKey);
            this.diskBytes -= current.size;
            this.indexDirty = true;
            this.scheduleIndexFlush();
          }
          // This rm is inside the failed write's operation. Later operations
          // for this key wait for it, so it cannot delete a later reinsert.
          await fs.rm(this.filePath(fileKey), { force: true }).catch(() => {});
        }
        logger.debug(
          { name: this.opts.name, err: (err as Error).message },
          'disk cache write failed'
        );
      } finally {
        if (slot) this.releaseWriteBuf(slot);
        this.pendingWriteBytes -= size;
        this.pendingWriteCount--;
      }
    };
    this.enqueueDiskOperation(fileKey, run, { waitForReady: true });
  }

  /** Evict least-recently-used disk entries until within budget. */
  private evictDisk(waitForReady = true): void {
    while (this.diskBytes > this.opts.maxDiskBytes && this.disk.size > 0) {
      const oldest = this.disk.keys().next().value as string | undefined;
      if (oldest === undefined) break;
      this.dropDisk(oldest, waitForReady);
    }
  }

  private dropDisk(fileKey: string, waitForReady = true): Promise<void> {
    const entry = this.disk.get(fileKey);
    if (entry) {
      this.disk.delete(fileKey);
      this.diskBytes -= entry.size;
      this.indexDirty = true;
      this.scheduleIndexFlush();
    }
    const generation = this.nextGeneration(fileKey);

    // Coalesce only repeated removals with no intervening logical operation.
    // A reinsert increments the generation, so a later delete/eviction must
    // enqueue a new rm behind that reinsert rather than reusing the old rm.
    const priorRemoval = this.pendingRemovals.get(fileKey);
    if (priorRemoval !== undefined && generation === priorRemoval + 1) {
      return this.pendingWrites.get(fileKey) ?? Promise.resolve();
    }
    const hasDiskWork =
      this.diskEnabled() ||
      entry !== undefined ||
      this.pendingWrites.has(fileKey);
    if (!hasDiskWork) {
      this.keyGenerations.delete(fileKey);
      return Promise.resolve();
    }

    this.pendingRemovals.set(fileKey, generation);
    const removal = this.enqueueDiskOperation(
      fileKey,
      async () => {
        await fs.rm(this.filePath(fileKey), { force: true }).catch(() => {});
      },
      { waitForReady }
    );
    void removal.then(() => {
      if (this.pendingRemovals.get(fileKey) === generation) {
        this.pendingRemovals.delete(fileKey);
      }
      if (!this.pendingWrites.has(fileKey)) {
        this.keyGenerations.delete(fileKey);
      }
    });
    return removal;
  }

  stats(): DiskBackedCacheStats {
    const total = this.hits + this.misses;
    return {
      memBytes: this.memBytes,
      memCount: this.mem.size,
      diskBytes: this.diskBytes,
      diskCount: this.disk.size,
      hits: this.hits,
      misses: this.misses,
      diskHits: this.diskHits,
      hitRate: total > 0 ? this.hits / total : 0,
    };
  }

  async delete(key: string): Promise<boolean> {
    let removed = false;
    const memEntry = this.mem.get(key);
    if (memEntry) {
      this.mem.delete(key);
      this.memBytes -= memEntry.size;
      removed = true;
    }
    const fileKey = this.fileKey(key);
    if (
      this.disk.has(fileKey) ||
      this.pendingWrites.has(fileKey) ||
      this.pendingRemovals.has(fileKey)
    ) {
      await this.dropDisk(fileKey);
      removed = true;
    }
    return removed;
  }

  clear(): Promise<void> {
    // Capture and clear synchronously so a set issued immediately after
    // clear() is unambiguously newer, even if the initial index load is still
    // waiting on filesystem I/O.
    const priorTails = [...this.pendingWrites.values()];
    const priorClear = this.clearTail;
    const priorIndexFlush = this.indexFlush;
    const keys = new Set([...this.disk.keys(), ...this.pendingWrites.keys()]);
    this.clearGeneration++;
    for (const fileKey of keys) this.nextGeneration(fileKey);
    this.mem.clear();
    this.memBytes = 0;
    this.disk.clear();
    this.diskBytes = 0;
    this.indexDirty = true;

    const diskWasEnabled = this.diskEnabled();
    const clearOperation = Promise.allSettled([
      this.ready.catch(() => {}),
      priorClear,
      priorIndexFlush,
      ...priorTails,
    ])
      .then(async () => {
        if (diskWasEnabled || priorTails.length > 0) {
          await fs
            .rm(this.dir, { recursive: true, force: true })
            .catch(() => {});
          if (diskWasEnabled) {
            await fs.mkdir(this.dir, { recursive: true }).catch(() => {});
          }
        }
        // The index can outlive a previous enabled configuration even when
        // this instance is currently memory-only; clear must not leave that
        // restart record available to a later resize back to disk.
        await fs.rm(this.indexPath, { force: true }).catch(() => {});
        // A set issued after clear() installed its own map entry while this
        // operation was draining. Keep that state dirty for the next index
        // flush; otherwise clear would erase its restart record.
        this.indexDirty = this.disk.size > 0;
        for (const fileKey of keys) {
          if (
            !this.pendingWrites.has(fileKey) &&
            !this.pendingRemovals.has(fileKey)
          ) {
            this.keyGenerations.delete(fileKey);
          }
        }
      })
      .catch((err) => {
        logger.debug(
          { name: this.opts.name, err: (err as Error).message },
          'disk cache clear failed'
        );
      });
    this.clearTail = clearOperation;
    // Index flushes issued while clear is pending must run after the physical
    // directory reset, never before it.
    this.indexFlush = clearOperation;
    return clearOperation;
  }

  /** Adjust budgets (e.g. after a settings change) and evict to fit. */
  resize(maxMemBytes: number, maxDiskBytes?: number): void {
    this.opts.maxMemBytes = maxMemBytes;
    if (maxDiskBytes !== undefined) this.opts.maxDiskBytes = maxDiskBytes;
    while (this.memBytes > this.opts.maxMemBytes && this.mem.size > 0) {
      const oldest = this.mem.keys().next().value as string | undefined;
      if (oldest === undefined) break;
      const e = this.mem.get(oldest);
      this.mem.delete(oldest);
      if (e) this.memBytes -= e.size;
    }
    this.evictDisk();
  }

  /**
   * Debounce window for the self-scheduled index persist.
   */
  private static readonly INDEX_FLUSH_DEBOUNCE_MS = 5_000;

  /**
   * Ensure a dirty index is persisted soon, coalescing a burst of writes into a
   * single flush. Unref'd so the timer never keeps the process alive.
   */
  private scheduleIndexFlush(): void {
    if (this.flushTimer || this.closed || !this.diskEnabled()) return;
    this.flushTimer = setTimeout(() => {
      this.flushTimer = undefined;
      void this.flushIndex();
    }, DiskBackedCache.INDEX_FLUSH_DEBOUNCE_MS);
    this.flushTimer.unref?.();
  }

  /** Persist the disk index. Coalesces concurrent callers. */
  async flushIndex(): Promise<void> {
    await this.ready.catch(() => {});
    if (!this.diskEnabled() || !this.indexDirty) return;
    this.indexFlush = this.indexFlush.then(async () => {
      if (!this.indexDirty) return;
      this.indexDirty = false;
      const snapshot: Record<string, DiskEntry> = {};
      for (const [k, v] of this.disk) snapshot[k] = v;
      try {
        await fs.writeFile(this.indexPath, JSON.stringify(snapshot));
      } catch (err) {
        this.indexDirty = true;
        logger.debug(
          { name: this.opts.name, err: (err as Error).message },
          'disk cache index flush failed'
        );
      }
    });
    return this.indexFlush;
  }

  /**
   * Drain in-flight writes and persist the index, without closing the cache.
   */
  async flush(): Promise<void> {
    await this.ready.catch(() => {});
    await this.awaitLatestForAll();
    await this.flushIndex();
  }

  private async awaitLatestForAll(): Promise<void> {
    for (;;) {
      await this.clearTail.catch(() => {});
      const pending = [...this.pendingWrites.values()];
      if (pending.length === 0) return;
      await Promise.allSettled(pending);
      if (this.pendingWrites.size === 0) return;
    }
  }

  /** Drain in-flight writes, persist the index, and stop accepting writes. */
  async close(): Promise<void> {
    this.closed = true;
    if (this.flushTimer) {
      clearTimeout(this.flushTimer);
      this.flushTimer = undefined;
    }
    diskCacheRegistry.delete(this as DiskBackedCache<unknown>);
    await this.flush();
  }
}
