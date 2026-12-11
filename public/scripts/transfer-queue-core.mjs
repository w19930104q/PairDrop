// Shared, dependency-free primitives for ordered clipboard transfers.
// This module is loaded by the browser and can also be imported by Node tests.

export const QUEUE_DIRECTION = Object.freeze({
    PASTE: 'paste',
    SEND: 'send',
    RECEIVE: 'receive',
    SAVE: 'save'
});

export const QUEUE_STATUS = Object.freeze({
    QUEUED: 'queued',
    PREPARING: 'preparing',
    HASHING: 'hashing',
    READY: 'ready',
    RUNNING: 'running',
    TRANSFERRING: 'transferring',
    SAVING: 'saving',
    COMPLETED: 'completed',
    FAILED: 'failed',
    DUPLICATE: 'duplicate',
    CANCELLED: 'cancelled'
});

let sequenceCounter = 0;

export function createId(prefix = 'tq') {
    sequenceCounter += 1;
    return `${prefix}-${Date.now().toString(36)}-${sequenceCounter.toString(36)}-${Math.random().toString(36).slice(2, 8)}`;
}

function normalizeForComparison(fileName, options = {}) {
    const value = String(fileName ?? '').normalize('NFC').trim();
    const basename = value.replace(/\\/g, '/').split('/').pop() || 'file';
    return options.caseInsensitive === false ? basename : basename.toLowerCase();
}

export function getFileNameParts(fileName) {
    const raw = String(fileName ?? '');
    const basename = raw.replace(/\\/g, '/').split('/').pop() || 'file';
    const trimmed = basename.trim() || 'file';
    const dotIndex = trimmed.lastIndexOf('.');

    // A leading dot is part of the stem (e.g. ".gitignore"), not an extension.
    if (dotIndex <= 0) {
        return { stem: trimmed, extension: '' };
    }

    return {
        stem: trimmed.slice(0, dotIndex),
        extension: trimmed.slice(dotIndex)
    };
}

export function formatConflictFileName(fileName, conflictIndex) {
    const { stem, extension } = getFileNameParts(fileName);
    if (conflictIndex <= 0) return `${stem}${extension}`;
    return `${stem} (${conflictIndex})${extension}`;
}

function addNamesToSet(names, target, options) {
    for (const name of names ?? []) {
        if (name) target.add(normalizeForComparison(name, options));
    }
}

/**
 * Return a file name that is not present in `usedNames`.
 *
 * The numbering follows the common browser convention:
 * photo.png -> photo (1).png -> photo (2).png
 */
export function getUniqueFileName(fileName, usedNames = [], options = {}) {
    const claimed = new Set();
    addNamesToSet(usedNames, claimed, options);

    for (let conflictIndex = 0; ; conflictIndex += 1) {
        const candidate = formatConflictFileName(fileName, conflictIndex);
        const comparisonName = normalizeForComparison(candidate, options);
        const isTaken = options.isTaken ? Boolean(options.isTaken(candidate)) : false;

        if (!claimed.has(comparisonName) && !isTaken) {
            claimed.add(comparisonName);
            return candidate;
        }
    }
}

/**
 * Async variant that can consult an external file-system existence check.
 * The allocator also claims every returned name so concurrent queue items
 * cannot receive the same candidate.
 */
export async function resolveUniqueFileName(fileName, options = {}) {
    const claimed = options.claimedNames instanceof Set
        ? new Set([...options.claimedNames].map(name => normalizeForComparison(name, options)))
        : new Set();

    addNamesToSet(options.usedNames ?? options.existingNames, claimed, options);

    for (let conflictIndex = 0; ; conflictIndex += 1) {
        const candidate = formatConflictFileName(fileName, conflictIndex);
        const comparisonName = normalizeForComparison(candidate, options);
        const externallyExists = options.exists ? await options.exists(candidate) : false;

        if (!claimed.has(comparisonName) && !externallyExists) {
            claimed.add(comparisonName);
            if (options.claimSet instanceof Set) {
                options.claimSet.add(comparisonName);
            }
            return candidate;
        }
    }
}

export class UniqueNameAllocator {
    constructor(options = {}) {
        this.options = options;
        this.claimedNames = new Set();
        addNamesToSet(options.existingNames ?? options.usedNames, this.claimedNames, options);
    }

    claim(fileName) {
        this.claimedNames.add(normalizeForComparison(fileName, this.options));
        return fileName;
    }

    async allocate(desiredName) {
        const fileName = await resolveUniqueFileName(desiredName, {
            ...this.options,
            claimedNames: this.claimedNames,
            claimSet: this.claimedNames
        });
        return fileName;
    }
}

function bufferToHex(buffer) {
    return Array.from(new Uint8Array(buffer), byte => byte.toString(16).padStart(2, '0')).join('');
}

function fnv1a32(bytes) {
    let hash = 0x811c9dc5;
    for (let i = 0; i < bytes.length; i += 1) {
        hash ^= bytes[i];
        hash = Math.imul(hash, 0x01000193);
    }
    return (hash >>> 0).toString(16).padStart(8, '0');
}

/**
 * Fingerprint a Blob/File by hashing bounded chunks. SubtleCrypto is used when
 * available (localhost and HTTPS). A deterministic fallback keeps duplicate
 * detection working on plain-HTTP LAN deployments.
 */
export async function fingerprintBlob(blob, options = {}) {
    if (!blob || typeof blob.size !== 'number') {
        throw new TypeError('A Blob or File with a size is required');
    }

    const chunkSize = options.chunkSize ?? 1024 * 1024;
    const subtle = globalThis.crypto?.subtle;
    const metadata = [
        `size:${blob.size}`,
        `chunk:${chunkSize}`
    ];
    const chunkFingerprints = [];

    for (let offset = 0; offset < blob.size; offset += chunkSize) {
        const end = Math.min(offset + chunkSize, blob.size);
        const chunk = blob.slice(offset, end);
        const bytes = new Uint8Array(await chunk.arrayBuffer());

        if (subtle) {
            const digest = await subtle.digest('SHA-256', bytes);
            chunkFingerprints.push(bufferToHex(digest));
        } else {
            chunkFingerprints.push(fnv1a32(bytes));
        }
    }

    const material = `${metadata.join('|')}|${chunkFingerprints.join('|')}`;

    if (subtle) {
        const finalDigest = await subtle.digest('SHA-256', new TextEncoder().encode(material));
        return `content-sha256:${bufferToHex(finalDigest)}`;
    }

    return `content-fnv1a:${fnv1a32(new TextEncoder().encode(material))}`;
}

export class ContentDeduplicator {
    constructor(options = {}) {
        this.options = options;
        this.seen = new Map();
    }

    async keyFor(file) {
        return fingerprintBlob(file, this.options.fingerprintOptions ?? {});
    }

    async add(file) {
        const key = await this.keyFor(file);
        if (this.seen.has(key)) {
            return { duplicate: true, key };
        }
        this.seen.set(key, { at: Date.now(), name: file.name || '' });
        return { duplicate: false, key };
    }

    has(key) {
        return this.seen.has(key);
    }

    delete(key) {
        return this.seen.delete(key);
    }

    clear() {
        this.seen.clear();
    }
}

export async function deduplicateFiles(files, options = {}) {
    const deduplicator = options.deduplicator ?? new ContentDeduplicator(options);
    const accepted = [];
    const duplicates = [];

    for (const file of files ?? []) {
        const result = await deduplicator.add(file);
        if (result.duplicate) {
            duplicates.push({ file, key: result.key });
        } else {
            accepted.push(file);
        }
    }

    return { accepted, duplicates, deduplicator };
}

/**
 * FIFO queue with concurrency one. A job starts only after the previous job's
 * returned promise settles, which makes enqueue order equal execution order.
 */
export class OrderedQueue {
    constructor(options = {}) {
        this.name = options.name || 'ordered-queue';
        this.process = options.process;
        this.onEvent = options.onEvent || null;
        this.queue = [];
        this.entries = new Map();
        this.activeEntry = null;
        this.running = false;
        this.sequence = 0;
    }

    enqueue(payload, meta = {}) {
        this.sequence += 1;
        const id = meta.id || createId(this.name);
        let resolvePromise;
        let rejectPromise;
        const promise = new Promise((resolve, reject) => {
            resolvePromise = resolve;
            rejectPromise = reject;
        });

        const entry = {
            id,
            sequence: meta.sequence ?? this.sequence,
            payload,
            status: QUEUE_STATUS.QUEUED,
            progress: 0,
            createdAt: Date.now(),
            updatedAt: Date.now(),
            ...meta,
            id,
            sequence: meta.sequence ?? this.sequence,
            promise
        };
        entry._resolve = resolvePromise;
        entry._reject = rejectPromise;

        this.entries.set(id, entry);
        this.queue.push(entry);
        this._emit('enqueued', entry);
        this._pump();
        return entry;
    }

    updateEntry(id, patch = {}) {
        const entry = this.entries.get(id);
        if (!entry) return null;
        Object.assign(entry, patch, { updatedAt: Date.now() });
        this._emit('updated', entry);
        return entry;
    }

    async drain() {
        while (this.running || this.queue.length > 0) {
            await new Promise(resolve => setTimeout(resolve, 0));
        }
    }

    _emit(type, entry) {
        if (typeof this.onEvent === 'function') {
            try {
                this.onEvent({ type, entry, queue: this });
            } catch (error) {
                console.error?.('Queue event listener failed', error);
            }
        }
    }

    async _pump() {
        if (this.running || this.queue.length === 0 || typeof this.process !== 'function') return;

        this.running = true;
        const entry = this.queue.shift();
        this.activeEntry = entry;
        this.updateEntry(entry.id, { status: QUEUE_STATUS.RUNNING, startedAt: Date.now() });

        try {
            const result = await this.process(entry.payload, entry);
            this.updateEntry(entry.id, {
                status: QUEUE_STATUS.COMPLETED,
                progress: 1,
                result,
                completedAt: Date.now()
            });
            entry._resolve(result);
            this._emit('completed', entry);
        } catch (error) {
            this.updateEntry(entry.id, {
                status: QUEUE_STATUS.FAILED,
                error: error?.message || String(error),
                completedAt: Date.now()
            });
            entry._reject(error);
            this._emit('failed', entry);
        } finally {
            this.activeEntry = null;
            this.running = false;
            this._pump();
        }
    }
}

export class TransferQueueStore extends EventTarget {
    constructor() {
        super();
        this.entries = new Map();
        this.order = [];
        this.sequence = 0;
    }

    add(detail = {}) {
        this.sequence += 1;
        const id = detail.id || createId('queue-entry');
        const entry = {
            id,
            sequence: detail.sequence ?? this.sequence,
            direction: detail.direction || QUEUE_DIRECTION.SEND,
            status: detail.status || QUEUE_STATUS.QUEUED,
            name: detail.name || '',
            progress: detail.progress ?? 0,
            createdAt: Date.now(),
            updatedAt: Date.now(),
            ...detail,
            id,
            sequence: detail.sequence ?? this.sequence
        };

        this.entries.set(id, entry);
        this.order.push(id);
        this.dispatchEvent(new CustomEvent('entry-added', { detail: entry }));
        return entry;
    }

    update(id, patch = {}) {
        const entry = this.entries.get(id);
        if (!entry) return null;
        Object.assign(entry, patch, { updatedAt: Date.now() });
        this.dispatchEvent(new CustomEvent('entry-updated', { detail: entry }));
        return entry;
    }

    get(id) {
        return this.entries.get(id) || null;
    }

    list() {
        return this.order.map(id => this.entries.get(id)).filter(Boolean);
    }

    remove(id) {
        const entry = this.entries.get(id);
        if (!entry) return false;
        this.entries.delete(id);
        this.order = this.order.filter(existingId => existingId !== id);
        this.dispatchEvent(new CustomEvent('entry-removed', { detail: entry }));
        return true;
    }
}

export const transferQueueStore = new TransferQueueStore();

const TransferQueueCore = {
    QUEUE_DIRECTION,
    QUEUE_STATUS,
    createId,
    getFileNameParts,
    formatConflictFileName,
    getUniqueFileName,
    resolveUniqueFileName,
    UniqueNameAllocator,
    fingerprintBlob,
    ContentDeduplicator,
    deduplicateFiles,
    OrderedQueue,
    TransferQueueStore,
    transferQueueStore
};

globalThis.TransferQueueCore = TransferQueueCore;

export default TransferQueueCore;
