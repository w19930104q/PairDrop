/*
 * PairDrop reliable file transfer layer.
 *
 * The protocol is intentionally small and keeps one block in flight per file:
 *   request/header        - batch and file metadata (extended with IDs)
 *   transfer-block-meta   - block offset, length and CRC32
 *   binary / transfer-data- block payload (RTC binary or base64 over WS relay)
 *   transfer-block-ack    - durable receiver offset
 *   transfer-file-end     - last block for a file
 *   file-transfer-complete- receiver has assembled and verified the File
 *   transfer-resume(-result) - reconnect reconciliation
 *
 * Received bytes are written to Origin Private File System when available and
 * otherwise kept in bounded block lists. Outgoing queue records, including the
 * selected File objects, are persisted in IndexedDB so a peer going offline
 * cannot make queued tasks disappear.
 */
(() => {
    'use strict';

    const PROTOCOL_VERSION = 2;
    const BLOCK_SIZE = 512 * 1024;
    const RTC_BLOCK_SIZE = 64 * 1024;
    const METADATA_PERSIST_INTERVAL = 1024 * 1024;
    const ACK_TIMEOUT_MS = 45000;
    const RESUME_TIMEOUT_MS = 12000;
    const PROGRESS_STEP = 0.002;

    class TransferInterruptedError extends Error {
        constructor(message = 'Transfer transport was interrupted') {
            super(message);
            this.name = 'TransferInterruptedError';
            this.interrupted = true;
        }
    }

    class TransferTimeoutError extends Error {
        constructor(message = 'Transfer acknowledgement timed out') {
            super(message);
            this.name = 'TransferTimeoutError';
            this.interrupted = true;
        }
    }

    function createUuid() {
        if (globalThis.crypto && typeof globalThis.crypto.randomUUID === 'function') {
            return globalThis.crypto.randomUUID();
        }
        return 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, c => {
            const r = Math.random() * 16 | 0;
            const v = c === 'x' ? r : (r & 0x3 | 0x8);
            return v.toString(16);
        });
    }

    function wait(ms) {
        return new Promise(resolve => setTimeout(resolve, ms));
    }

    class Crc32 {
        static table = null;

        constructor() {
            this.crc = 0xffffffff;
        }

        static getTable() {
            if (Crc32.table) return Crc32.table;
            const table = new Uint32Array(256);
            for (let n = 0; n < 256; n++) {
                let c = n;
                for (let k = 0; k < 8; k++) {
                    c = (c & 1) ? (0xedb88320 ^ (c >>> 1)) : (c >>> 1);
                }
                table[n] = c >>> 0;
            }
            Crc32.table = table;
            return table;
        }

        update(data) {
            const bytes = data instanceof Uint8Array ? data : new Uint8Array(data);
            const table = Crc32.getTable();
            let crc = this.crc;
            for (let i = 0; i < bytes.length; i++) {
                crc = table[(crc ^ bytes[i]) & 0xff] ^ (crc >>> 8);
            }
            this.crc = crc;
            return this;
        }

        digest() {
            return (this.crc ^ 0xffffffff) >>> 0;
        }
    }

    function crc32(data) {
        return new Crc32().update(data).digest();
    }

    function translateTransfer(key, fallback) {
        try {
            if (typeof Localization !== 'undefined' && Localization && typeof Localization.getTranslation === 'function') {
                const translated = Localization.getTranslation(key, null, {}, false);
                if (translated) return translated;
            }
        } catch (error) {
            // Localization is optional in unit/headless contexts.
        }
        return fallback;
    }

    class TransferRepository {
        constructor() {
            this.db = null;
            this.openPromise = this._open();
        }

        async _open() {
            if (typeof indexedDB === 'undefined') return null;
            return new Promise(resolve => {
                let request;
                try {
                    request = indexedDB.open('pairdrop_transfer_store', 1);
                } catch (error) {
                    console.warn('Reliable transfer IndexedDB is unavailable:', error);
                    resolve(null);
                    return;
                }

                request.onupgradeneeded = event => {
                    const db = event.target.result;
                    if (!db.objectStoreNames.contains('outbox')) {
                        const outbox = db.createObjectStore('outbox', { keyPath: 'id' });
                        outbox.createIndex('peerId', 'peerId', { unique: false });
                        outbox.createIndex('transferId', 'transferId', { unique: false });
                        outbox.createIndex('status', 'status', { unique: false });
                    }
                    if (!db.objectStoreNames.contains('incoming')) {
                        const incoming = db.createObjectStore('incoming', { keyPath: 'id' });
                        incoming.createIndex('transferId', 'transferId', { unique: false });
                        incoming.createIndex('peerId', 'peerId', { unique: false });
                    }
                };
                request.onsuccess = () => {
                    this.db = request.result;
                    this.db.onversionchange = () => this.db.close();
                    resolve(this.db);
                };
                request.onerror = () => {
                    console.warn('Could not open reliable transfer database:', request.error);
                    resolve(null);
                };
                request.onblocked = () => {
                    console.warn('Reliable transfer database open is blocked by another tab.');
                    resolve(null);
                };
            });
        }

        async _request(storeName, mode, operation) {
            const db = await this.openPromise;
            if (!db) return null;
            return new Promise((resolve, reject) => {
                const transaction = db.transaction(storeName, mode);
                const store = transaction.objectStore(storeName);
                let request;
                try {
                    request = operation(store);
                } catch (error) {
                    reject(error);
                    return;
                }
                if (!request) {
                    resolve(null);
                    return;
                }
                request.onsuccess = () => resolve(request.result);
                request.onerror = () => reject(request.error);
                transaction.onabort = () => reject(transaction.error || new Error('IndexedDB transaction aborted'));
            });
        }

        put(storeName, value) {
            return this._request(storeName, 'readwrite', store => store.put(value));
        }

        get(storeName, key) {
            return this._request(storeName, 'readonly', store => store.get(key));
        }

        delete(storeName, key) {
            return this._request(storeName, 'readwrite', store => store.delete(key));
        }

        getAll(storeName, indexName, value) {
            return this._request(storeName, 'readonly', store => {
                const source = indexName ? store.index(indexName) : store;
                return arguments.length > 2 ? source.getAll(value) : source.getAll();
            });
        }
    }

    const repository = new TransferRepository();

    class OpfsPartSink {
        constructor(handle, writable, offset) {
            this.handle = handle;
            this.writable = writable;
            this.offset = offset || 0;
            this.closed = false;
        }

        static async open(meta) {
            const storage = globalThis.navigator && globalThis.navigator.storage;
            if (!storage || typeof storage.getDirectory !== 'function') return null;
            try {
                const root = await storage.getDirectory();
                const partsRoot = await root.getDirectoryHandle('pairdrop-transfer-parts', { create: true });
                const batchDirectory = await partsRoot.getDirectoryHandle(meta.transferId, { create: true });
                const handle = await batchDirectory.getFileHandle(`${meta.fileId}.part`, { create: true });
                const existing = await handle.getFile();
                const writable = await handle.createWritable({ keepExistingData: true });
                return new OpfsPartSink(handle, writable, existing.size);
            } catch (error) {
                console.warn('OPFS part sink unavailable; using memory sink:', error);
                return null;
            }
        }

        async write(offset, data) {
            if (this.closed) throw new Error('Part sink is already closed');
            await this.writable.seek(offset);
            await this.writable.write(data);
            this.offset = Math.max(this.offset, offset + data.byteLength);
        }

        async finish(name, mime) {
            await this.writable.close();
            this.closed = true;
            const file = await this.handle.getFile();
            return new File([file], name, {
                type: mime || 'application/octet-stream',
                lastModified: Date.now()
            });
        }

        async discard() {
            try {
                if (!this.closed) await this.writable.abort();
            } catch (error) {
                console.warn('Could not abort OPFS writer:', error);
            }
            try {
                await this.handle.remove();
            } catch (error) {
                // The file may already have been removed or the browser may not support remove().
            }
        }
    }

    class MemoryPartSink {
        constructor() {
            this.chunks = [];
            this.offset = 0;
        }

        async write(offset, data) {
            if (offset !== this.offset) {
                throw new Error(`Memory sink only supports contiguous writes (expected ${this.offset}, got ${offset})`);
            }
            this.chunks.push(data);
            this.offset += data.byteLength;
        }

        async finish(name, mime) {
            const blob = new Blob(this.chunks, { type: mime || 'application/octet-stream' });
            this.chunks = [];
            return new File([blob], name, { type: mime || 'application/octet-stream', lastModified: Date.now() });
        }

        async discard() {
            this.chunks = [];
            this.offset = 0;
        }
    }

    async function createPartSink(meta) {
        return await OpfsPartSink.open(meta) || new MemoryPartSink();
    }

    async function createZipArchive(files, onProgress) {
        const zipLibrary = globalThis.zip;
        if (!zipLibrary || !zipLibrary.ZipWriter || !zipLibrary.BlobReader) {
            throw new Error('Zip library is not loaded');
        }

        const timestamp = new Date();
        const stamp = `${timestamp.getFullYear()}${String(timestamp.getMonth() + 1).padStart(2, '0')}${String(timestamp.getDate()).padStart(2, '0')}_${String(timestamp.getHours()).padStart(2, '0')}${String(timestamp.getMinutes()).padStart(2, '0')}`;
        const filename = `PairDrop_files_${stamp}.zip`;
        const totalSize = files.reduce((sum, file) => sum + file.size, 0);

        let archiveHandle = null;
        let archiveWritable = null;

        if (globalThis.navigator && navigator.storage && typeof navigator.storage.getDirectory === 'function' && zipLibrary.Writer) {
            try {
                const root = await navigator.storage.getDirectory();
                const zipRoot = await root.getDirectoryHandle('pairdrop-zip-archives', { create: true });
                archiveHandle = await zipRoot.getFileHandle(`${createUuid()}.zip`, { create: true });
                archiveWritable = await archiveHandle.createWritable();

                class OpfsZipWriter extends zipLibrary.Writer {
                    constructor(handle, writable) {
                        super();
                        this.archiveHandle = handle;
                        this.archiveWritable = writable;
                        this.size = 0;
                    }

                    async writeUint8Array(chunk) {
                        if (!chunk || !chunk.byteLength) return;
                        await this.archiveWritable.write(chunk);
                        this.size += chunk.byteLength;
                    }

                    async getData() {
                        await this.archiveWritable.close();
                        this.archiveWritable = null;
                        return await this.archiveHandle.getFile();
                    }
                }

                const zipWriter = new zipLibrary.ZipWriter(new OpfsZipWriter(archiveHandle, archiveWritable), {
                    level: 0,
                    bufferedWrite: false
                });
                let completedBytes = 0;
                for (const file of files) {
                    await zipWriter.add(file.name, new zipLibrary.BlobReader(file), {
                        onprogress: loaded => {
                            if (typeof onProgress === 'function') {
                                onProgress(Math.min(1, (completedBytes + (loaded || 0)) / totalSize));
                            }
                        }
                    });
                    completedBytes += file.size;
                    if (typeof onProgress === 'function') onProgress(Math.min(1, completedBytes / totalSize));
                }
                const zipFile = await zipWriter.close();
                if (archiveWritable) {
                    try { await archiveWritable.close(); } catch (_) { /* already closed by getData */ }
                }
                return { file: zipFile, url: URL.createObjectURL(zipFile), filename };
            } catch (error) {
                console.warn('Streaming OPFS zip failed; falling back to in-memory zip:', error);
                try { if (archiveWritable) await archiveWritable.abort(); } catch (_) { /* ignore */ }
                try { if (archiveHandle) await archiveHandle.remove(); } catch (_) { /* ignore */ }
            }
        }

        const zipWriter = new zipLibrary.ZipWriter(new zipLibrary.BlobWriter('application/zip'), {
            level: 0,
            bufferedWrite: true
        });
        let completedBytes = 0;
        for (const file of files) {
            await zipWriter.add(file.name, new zipLibrary.BlobReader(file), {
                onprogress: loaded => {
                    if (typeof onProgress === 'function') {
                        onProgress(Math.min(1, (completedBytes + (loaded || 0)) / totalSize));
                    }
                }
            });
            completedBytes += file.size;
            if (typeof onProgress === 'function') onProgress(Math.min(1, completedBytes / totalSize));
        }
        const zipBlob = await zipWriter.close();
        return { file: zipBlob, url: URL.createObjectURL(zipBlob), filename };
    }

    class PeerTransferController {
        constructor(peer) {
            this.peer = peer;
            this.repository = repository;

            this.outgoingQueue = [];
            this.activeOutgoing = null;
            this.outgoingPumping = false;

            this.incomingBatches = new Map();
            this.pendingBinaryBlock = null;

            this.blockAckWaiters = new Map();
            this.fileCompleteWaiters = new Map();
            this.resumeWaiters = new Map();
            this.readyWaiters = [];

            this.transportOpen = false;
            this.ready = false;
            this.blockSequence = 0;
            this.restorePromise = this._restoreOutbox();
        }

        get peerId() {
            return this.peer._peerId;
        }

        isRtcTransport() {
            return this.peer.rtcSupported === true;
        }

        isTransportOpen() {
            try {
                if (this.isRtcTransport()) {
                    return typeof this.peer._isConnected === 'function' && this.peer._isConnected();
                }
                return !!(this.peer._server && typeof this.peer._server._isConnected === 'function' && this.peer._server._isConnected());
            } catch (error) {
                return false;
            }
        }

        sendJSON(message) {
            this.peer.sendJSON(message);
        }

        refreshReady() {
            const open = this.transportOpen && this.isTransportOpen();
            if (open && !this.ready) {
                this.ready = true;
                const waiters = this.readyWaiters.splice(0);
                waiters.forEach(waiter => waiter.resolve());
            } else if (!open) {
                this.ready = false;
            }
            return this.ready;
        }

        waitForReady() {
            this.refreshReady();
            if (this.ready) return Promise.resolve();
            return new Promise((resolve, reject) => {
                this.readyWaiters.push({ resolve, reject });
            });
        }

        onTransportOpen() {
            this.transportOpen = true;
            this.refreshReady();
            try {
                this.sendJSON({ type: 'transfer-hello', protocol: PROTOCOL_VERSION });
            } catch (error) {
                console.warn('Could not send transfer hello on open transport:', error);
            }
            this._resumeActiveSessions();
        }

        handleHello() {
            this.transportOpen = true;
            this.refreshReady();
            this._resumeActiveSessions();
        }

        onTransportClosed() {
            this.transportOpen = false;
            this.refreshReady();
            const interrupted = new TransferInterruptedError();
            for (const waiter of this.blockAckWaiters.values()) {
                clearTimeout(waiter.timer);
                waiter.reject(interrupted);
            }
            this.blockAckWaiters.clear();
            for (const waiter of this.fileCompleteWaiters.values()) {
                clearTimeout(waiter.timer);
                waiter.reject(interrupted);
            }
            this.fileCompleteWaiters.clear();
            for (const waiter of this.resumeWaiters.values()) {
                clearTimeout(waiter.timer);
                waiter.reject(interrupted);
            }
            this.resumeWaiters.clear();
            this.pendingBinaryBlock = null;
            if (this.activeOutgoing) {
                this.activeOutgoing.status = 'paused';
                this._persistBatchStatus(this.activeOutgoing, 'paused').catch(() => {});
                this._notifyQueueRetained();
            }
        }

        _notifyQueueRetained() {
            if (typeof Events === 'undefined' || !Events.fire) return;
            Events.fire('notify-user', {
                message: translateTransfer(
                    'notifications.transfer-queue-retained',
                    'Connection interrupted. Queued files are retained and will resume automatically.'
                ),
                persistent: false
            });
        }

        _notifyResumed() {
            if (typeof Events === 'undefined' || !Events.fire) return;
            Events.fire('notify-user', translateTransfer(
                'notifications.transfer-resumed',
                'Transfer resumed from the received offset.'
            ));
        }

        async _restoreOutbox() {
            try {
                const items = await this.repository.getAll('outbox', 'peerId', this.peerId);
                const pending = (items || []).filter(item =>
                    item.status !== 'completed' &&
                    item.status !== 'declined' &&
                    item.status !== 'canceled'
                );
                if (!pending.length) return;

                const groups = new Map();
                for (const item of pending) {
                    const key = item.batchId || item.transferId || item.id;
                    if (!groups.has(key)) groups.set(key, []);
                    groups.get(key).push(item);
                }

                for (const group of groups.values()) {
                    group.sort((a, b) => (a.order || 0) - (b.order || 0));
                    const first = group[0];
                    const header = group.map(item => ({
                        fileId: item.fileId,
                        name: item.name,
                        mime: item.mime,
                        size: item.size
                    }));
                    const files = group.map(item => ({
                        fileId: item.fileId,
                        meta: { fileId: item.fileId, name: item.name, mime: item.mime, size: item.size },
                        file: item.file,
                        offset: item.offset || 0,
                        status: item.status === 'completed' ? 'complete' : 'queued'
                    }));
                    const batch = {
                        id: first.batchId || first.transferId,
                        transferId: first.transferId || first.batchId,
                        peerId: this.peerId,
                        roomType: first.roomType,
                        roomId: first.roomId,
                        request: {
                            type: 'request',
                            transferId: first.transferId,
                            protocol: PROTOCOL_VERSION,
                            resumable: true,
                            header,
                            totalSize: group.reduce((sum, item) => sum + item.size, 0),
                            imagesOnly: header.every(file => (file.mime || '').split('/')[0] === 'image')
                        },
                        files,
                        status: first.approved ? 'transferring' : 'queued',
                        accepted: !!first.approved,
                        restored: true,
                        index: Math.max(0, group.findIndex(item => item.status !== 'completed')),
                        acceptResolve: null
                    };
                    if (batch.accepted) {
                        batch.acceptPromise = Promise.resolve(true);
                    } else {
                        batch.acceptPromise = new Promise(resolve => {
                            batch.acceptResolve = resolve;
                        });
                    }
                    this.outgoingQueue.push(batch);
                }
                this.pumpOutgoing();
            } catch (error) {
                console.warn('Could not restore outgoing transfer queue:', error);
            }
        }

        async enqueueOutgoing(request, files) {
            const transferId = request.transferId || createUuid();
            request.transferId = transferId;
            request.protocol = PROTOCOL_VERSION;
            request.resumable = true;
            request.header.forEach((header, index) => {
                header.fileId = header.fileId || createUuid();
                header.transferId = transferId;
                if (files[index]) header.name = files[index].name;
            });

            const batch = {
                id: transferId,
                transferId,
                peerId: this.peerId,
                roomType: this.peer._getRoomTypes ? this.peer._getRoomTypes()[0] : null,
                roomId: this.peer._roomIds && this.peer._roomIds[this.peer._getRoomTypes()[0]],
                request,
                files: request.header.map((header, index) => ({
                    fileId: header.fileId,
                    meta: header,
                    file: files[index],
                    offset: 0,
                    status: 'queued',
                    lastPersistedOffset: 0
                })),
                status: 'queued',
                accepted: false,
                index: 0,
                acceptPromise: null,
                acceptResolve: null
            };
            batch.acceptPromise = new Promise(resolve => {
                batch.acceptResolve = resolve;
            });

            this.outgoingQueue.push(batch);
            await this._persistBatchOutbox(batch);
            this.pumpOutgoing();
            return batch;
        }

        async _persistBatchOutbox(batch) {
            const now = Date.now();
            await Promise.all(batch.files.map((fileState, index) => this.repository.put('outbox', {
                id: `${batch.transferId}:${fileState.fileId}`,
                batchId: batch.id,
                transferId: batch.transferId,
                peerId: batch.peerId,
                roomType: batch.roomType,
                roomId: batch.roomId,
                fileId: fileState.fileId,
                name: fileState.meta.name,
                mime: fileState.meta.mime,
                size: fileState.meta.size,
                lastModified: fileState.file?.lastModified || now,
                file: fileState.file,
                status: 'queued',
                approved: false,
                offset: 0,
                order: index,
                createdAt: now,
                updatedAt: now
            }).catch(error => console.warn('Could not persist queued file:', error))));
        }

        async _persistBatchStatus(batch, status) {
            await Promise.all(batch.files.map(async fileState => {
                const existing = await this.repository.get('outbox', `${batch.transferId}:${fileState.fileId}`);
                if (!existing) return;
                existing.status = status;
                existing.approved = batch.accepted;
                existing.offset = fileState.offset;
                existing.updatedAt = Date.now();
                await this.repository.put('outbox', existing);
            }));
        }

        async _persistFileOffset(batch, fileState) {
            const key = `${batch.transferId}:${fileState.fileId}`;
            const existing = await this.repository.get('outbox', key);
            if (!existing) return;
            existing.offset = fileState.offset;
            existing.status = fileState.status === 'complete' ? 'completed' : 'transferring';
            existing.approved = batch.accepted;
            existing.updatedAt = Date.now();
            await this.repository.put('outbox', existing);
            fileState.lastPersistedOffset = fileState.offset;
        }

        findOutgoingBatch(transferId) {
            if (this.activeOutgoing && this.activeOutgoing.transferId === transferId) return this.activeOutgoing;
            return this.outgoingQueue.find(batch => batch.transferId === transferId) || null;
        }

        pumpOutgoing() {
            if (this.outgoingPumping) return;
            this.outgoingPumping = true;
            Promise.resolve()
                .then(() => this._runOutgoingQueue())
                .catch(error => console.error('Reliable outgoing queue failed:', error))
                .finally(() => { this.outgoingPumping = false; });
        }

        async _runOutgoingQueue() {
            while (this.outgoingQueue.length) {
                const batch = this.outgoingQueue[0];
                this.activeOutgoing = batch;
                try {
                    await this._runOutgoingBatch(batch);
                } catch (error) {
                    console.error('Reliable transfer batch failed:', error);
                    batch.status = 'failed';
                    await this._persistBatchStatus(batch, 'failed').catch(() => {});
                    if (typeof Events !== 'undefined' && Events.fire) {
                        Events.fire('notify-user', translateTransfer(
                            'notifications.transfer-failed-retry',
                            'A file transfer failed. The queued files remain available for retry.'
                        ));
                    }
                } finally {
                    if (this.activeOutgoing === batch) this.activeOutgoing = null;
                    this.outgoingQueue.shift();
                }
            }
        }

        async _runOutgoingBatch(batch) {
            if (!batch.accepted) {
                batch.status = 'requesting';
                await this.waitForReady();
                this.sendJSON(batch.request);

                const accepted = await batch.acceptPromise;
                if (!accepted) {
                    batch.status = 'declined';
                    await this._persistBatchStatus(batch, 'declined').catch(() => {});
                    return;
                }
            }

            batch.status = 'transferring';
            await this._persistBatchStatus(batch, 'transferring').catch(() => {});
            await this._resumeOutgoingBatch(batch);

            while (batch.index < batch.files.length) {
                const fileState = batch.files[batch.index];
                if (fileState.status === 'complete' || fileState.offset >= fileState.meta.size) {
                    fileState.status = 'complete';
                    batch.index++;
                    continue;
                }

                try {
                    await this._transferOneFile(batch, fileState);
                } catch (error) {
                    if (!error.interrupted && !(error instanceof TransferTimeoutError)) throw error;
                    batch.status = 'paused';
                    await this._persistBatchStatus(batch, 'paused').catch(() => {});
                    await this.waitForReady();
                    await this._resumeOutgoingBatch(batch);
                    continue;
                }

                fileState.status = 'complete';
                fileState.offset = fileState.meta.size;
                await this._persistFileOffset(batch, fileState).catch(() => {});
                batch.index++;
            }

            batch.status = 'completed';
            await this._persistBatchStatus(batch, 'completed').catch(() => {});
            if (typeof Events !== 'undefined' && Events.fire) {
                Events.fire('notify-user', (typeof Localization !== 'undefined' && Localization.getTranslation)
                    ? Localization.getTranslation('notifications.file-transfer-completed')
                    : 'File transfer completed');
                Events.fire('files-sent');
            }
        }

        handleResponse(message) {
            const batch = this.findOutgoingBatch(message.transferId);
            if (!batch || !batch.acceptResolve) return false;

            if (message.accepted) {
                batch.accepted = true;
                this._applyResumeEntries(batch, message.resume);
                batch.acceptResolve(true);
            } else {
                batch.accepted = false;
                batch.declineReason = message.reason || null;
                batch.acceptResolve(false);
                if (message.reason === 'ios-memory-limit' && typeof Events !== 'undefined' && Events.fire) {
                    Events.fire('notify-user', (typeof Localization !== 'undefined' && Localization.getTranslation)
                        ? Localization.getTranslation('notifications.ios-memory-limit')
                        : 'iOS memory limit reached');
                }
            }
            return true;
        }

        _applyResumeEntries(batch, entries) {
            if (!Array.isArray(entries)) return;
            for (const entry of entries) {
                const fileState = batch.files.find(file => file.fileId === entry.fileId);
                if (!fileState) continue;
                const offset = Number(entry.offset) || 0;
                fileState.offset = Math.max(fileState.offset, Math.min(offset, fileState.meta.size));
                if (entry.status === 'complete' || fileState.offset >= fileState.meta.size) {
                    fileState.status = 'complete';
                    fileState.offset = fileState.meta.size;
                }
            }
            batch.index = batch.files.findIndex(file => file.status !== 'complete' && file.offset < file.meta.size);
            if (batch.index < 0) batch.index = batch.files.length;
            this._emitOutgoingProgress(batch, true);
        }

        async _resumeActiveSessions() {
            const batches = [];
            if (this.activeOutgoing) batches.push(this.activeOutgoing);
            for (const batch of this.outgoingQueue) {
                if (batch !== this.activeOutgoing) batches.push(batch);
            }
            for (const batch of batches) {
                if (batch.accepted) {
                    this._resumeOutgoingBatch(batch).catch(error => console.warn('Resume failed:', error));
                } else if (batch.status === 'requesting' || batch.status === 'queued') {
                    this.sendJSON(batch.request);
                }
            }
            for (const batch of this.incomingBatches.values()) {
                this._sendIncomingResumeState(batch).catch(() => {});
            }
        }

        _resumeOutgoingBatch(batch) {
            // A reconnect event and the paused transfer loop can both request the
            // same reconciliation. Serialize them so one request cannot cancel the
            // other's acknowledgement waiter and kill the batch loop.
            if (batch._resumePromise) return batch._resumePromise;
            batch._resumePromise = (async () => {
                await this.waitForReady();
                const result = await this._requestResumeState(batch);
                this._applyResumeEntries(batch, result.files);
                if (batch.index < batch.files.length) this._notifyResumed();
            })().finally(() => {
                batch._resumePromise = null;
            });
            return batch._resumePromise;
        }

        _requestResumeState(batch) {
            const transferId = batch.transferId;
            const waiterKey = transferId;
            const existing = this.resumeWaiters.get(waiterKey);
            if (existing) {
                clearTimeout(existing.timer);
                existing.reject(new TransferInterruptedError('Replacing resume request'));
            }
            return new Promise((resolve, reject) => {
                const timer = setTimeout(() => {
                    if (this.resumeWaiters.get(waiterKey) === waiter) {
                        this.resumeWaiters.delete(waiterKey);
                    }
                    reject(new TransferTimeoutError('Resume response timed out'));
                }, RESUME_TIMEOUT_MS);
                const waiter = { resolve, reject, timer };
                this.resumeWaiters.set(waiterKey, waiter);
                this.sendJSON({
                    type: 'transfer-resume',
                    protocol: PROTOCOL_VERSION,
                    transferId,
                    role: 'sender',
                    headers: batch.request.header,
                    currentFileId: batch.files[batch.index]?.fileId || null
                });
            });
        }

        handleResumeMessage(message) {
            if (message.type === 'transfer-resume-result') {
                const waiter = this.resumeWaiters.get(message.transferId);
                if (waiter) {
                    clearTimeout(waiter.timer);
                    this.resumeWaiters.delete(message.transferId);
                    waiter.resolve(message);
                }
                return true;
            }

            if (message.type === 'transfer-resume' && message.role === 'receiver') {
                const batch = this.findOutgoingBatch(message.transferId);
                if (batch) this._applyResumeEntries(batch, message.files);
                return true;
            }

            if (message.type === 'transfer-resume' && message.role === 'sender') {
                this._handleSenderResumeRequest(message).catch(error => console.warn('Incoming resume failed:', error));
                return true;
            }
            return false;
        }

        async _handleSenderResumeRequest(message) {
            const request = {
                transferId: message.transferId,
                header: message.headers || [],
                totalSize: (message.headers || []).reduce((sum, header) => sum + (header.size || 0), 0),
                imagesOnly: (message.headers || []).every(header => (header.mime || '').split('/')[0] === 'image')
            };
            const batch = await this._ensureIncomingBatch(request);
            await this._sendIncomingResumeState(batch);
        }

        async _sendIncomingResumeState(batch) {
            const files = [...batch.files.values()].map(fileState => ({
                fileId: fileState.meta.fileId,
                offset: fileState.meta.offset,
                size: fileState.meta.size,
                status: fileState.meta.status
            }));
            this.sendJSON({
                type: 'transfer-resume-result',
                protocol: PROTOCOL_VERSION,
                transferId: batch.transferId,
                files
            });
        }

        async _transferOneFile(batch, fileState) {
            await this._sendFileHeader(batch, fileState);
            let offset = fileState.offset || 0;

            while (offset < fileState.meta.size) {
                await this.waitForReady();
                const blockSize = this.isRtcTransport() ? RTC_BLOCK_SIZE : BLOCK_SIZE;
                const length = Math.min(blockSize, fileState.meta.size - offset);
                const block = await fileState.file.slice(offset, offset + length).arrayBuffer();
                const checksum = crc32(block);
                const sequence = ++this.blockSequence;
                const endOffset = offset + length;
                const ackKey = `${batch.transferId}:${fileState.fileId}`;

                const ackPromise = new Promise((resolve, reject) => {
                    const timer = setTimeout(() => {
                        if (this.blockAckWaiters.get(ackKey) === waiter) {
                            this.blockAckWaiters.delete(ackKey);
                        }
                        reject(new TransferTimeoutError('Block acknowledgement timed out'));
                    }, ACK_TIMEOUT_MS);
                    const waiter = { resolve, reject, timer, expectedOffset: endOffset };
                    this.blockAckWaiters.set(ackKey, waiter);
                });

                const meta = {
                    type: 'transfer-block-meta',
                    protocol: PROTOCOL_VERSION,
                    transferId: batch.transferId,
                    fileId: fileState.fileId,
                    sequence,
                    offset,
                    length,
                    crc: checksum
                };

                try {
                    if (this.isRtcTransport()) {
                        this.sendJSON(meta);
                        this.peer._send(block);
                    } else {
                        this.sendJSON({
                            type: 'transfer-data',
                            protocol: PROTOCOL_VERSION,
                            transferId: meta.transferId,
                            fileId: meta.fileId,
                            sequence: meta.sequence,
                            offset: meta.offset,
                            length: meta.length,
                            crc: meta.crc,
                            data: typeof arrayBufferToBase64 === 'function' ? arrayBufferToBase64(block) : ''
                        });
                    }
                } catch (error) {
                    const waiter = this.blockAckWaiters.get(ackKey);
                    if (waiter) {
                        clearTimeout(waiter.timer);
                        this.blockAckWaiters.delete(ackKey);
                        waiter.reject(error);
                    }
                    throw error;
                }

                const ack = await ackPromise;
                offset = Math.max(offset, Number(ack.offset) || endOffset);
                fileState.offset = offset;
                this._emitOutgoingProgress(batch);
                if (offset - fileState.lastPersistedOffset >= BLOCK_SIZE || offset >= fileState.meta.size) {
                    await this._persistFileOffset(batch, fileState).catch(() => {});
                }
            }

            this.sendJSON({
                type: 'transfer-file-end',
                protocol: PROTOCOL_VERSION,
                transferId: batch.transferId,
                fileId: fileState.fileId,
                size: fileState.meta.size
            });
            await this._waitFileComplete(batch, fileState);
        }

        async _sendFileHeader(batch, fileState) {
            this.sendJSON({
                type: 'header',
                protocol: PROTOCOL_VERSION,
                transferId: batch.transferId,
                fileId: fileState.fileId,
                size: fileState.meta.size,
                name: fileState.meta.name,
                mime: fileState.meta.mime
            });
        }

        _waitFileComplete(batch, fileState) {
            const key = `${batch.transferId}:${fileState.fileId}`;
            return new Promise((resolve, reject) => {
                const timer = setTimeout(() => {
                    if (this.fileCompleteWaiters.get(key) === waiter) {
                        this.fileCompleteWaiters.delete(key);
                    }
                    reject(new TransferTimeoutError('File completion timed out'));
                }, ACK_TIMEOUT_MS * 2);
                const waiter = { resolve, reject, timer };
                this.fileCompleteWaiters.set(key, waiter);
            });
        }

        handleBlockAck(message) {
            const key = `${message.transferId}:${message.fileId}`;
            const waiter = this.blockAckWaiters.get(key);
            if (!waiter) return true;
            if ((Number(message.offset) || 0) < waiter.expectedOffset) return true;
            clearTimeout(waiter.timer);
            this.blockAckWaiters.delete(key);
            waiter.resolve(message);
            return true;
        }

        handleFileCompleteMessage(message) {
            const key = `${message.transferId}:${message.fileId}`;
            const waiter = this.fileCompleteWaiters.get(key);
            if (!waiter) return false;
            clearTimeout(waiter.timer);
            this.fileCompleteWaiters.delete(key);
            waiter.resolve(message);
            return true;
        }

        _emitOutgoingProgress(batch, force = false) {
            const total = batch.request.totalSize || batch.files.reduce((sum, file) => sum + file.meta.size, 0);
            const bytes = batch.files.reduce((sum, file) => sum + Math.min(file.offset || 0, file.meta.size), 0);
            const progress = total > 0 ? Math.min(1, bytes / total) : 1;
            if (!force && progress < 1 && progress - (batch.lastProgress || 0) < PROGRESS_STEP) return;
            batch.lastProgress = progress;
            if (typeof Events !== 'undefined' && Events.fire) {
                Events.fire('set-progress', { peerId: this.peerId, progress, status: 'transfer' });
            }
        }

        async prepareIncomingRequest(request) {
            const batch = await this._ensureIncomingBatch(request);
            return [...batch.files.values()].map(fileState => ({
                fileId: fileState.meta.fileId,
                offset: fileState.meta.offset || 0,
                size: fileState.meta.size,
                status: fileState.meta.status
            }));
        }

        async _ensureIncomingBatch(request) {
            const transferId = request.transferId || createUuid();
            request.transferId = transferId;
            const existing = this.incomingBatches.get(transferId);
            if (existing) {
                existing.request = request;
                return existing;
            }

            const batch = {
                transferId,
                peerId: this.peerId,
                request,
                files: new Map(),
                receivedFiles: [],
                imagesOnly: request.imagesOnly !== undefined
                    ? request.imagesOnly
                    : (request.header || []).every(header => (header.mime || '').split('/')[0] === 'image'),
                totalSize: request.totalSize || (request.header || []).reduce((sum, header) => sum + (header.size || 0), 0),
                completed: false
            };

            for (const header of request.header || []) {
                const fileId = header.fileId || createUuid();
                header.fileId = fileId;
                const recordId = `${transferId}:${fileId}`;
                let meta = await this.repository.get('incoming', recordId);
                if (!meta) {
                    meta = {
                        id: recordId,
                        transferId,
                        peerId: this.peerId,
                        fileId,
                        name: header.name,
                        mime: header.mime || 'application/octet-stream',
                        size: header.size,
                        offset: 0,
                        status: 'active',
                        createdAt: Date.now(),
                        updatedAt: Date.now()
                    };
                    await this.repository.put('incoming', meta).catch(() => {});
                }
                const sink = await createPartSink(meta);
                batch.files.set(fileId, { meta, sink, pendingBlock: null, lastPersistedOffset: meta.offset || 0 });
            }

            this.incomingBatches.set(transferId, batch);
            return batch;
        }

        onFileHeader(message) {
            if (!message.transferId) return false;
            let batch = this.incomingBatches.get(message.transferId);
            if (!batch && this.peer._requestPending && this.peer._requestPending.transferId === message.transferId) {
                batch = this._ensureIncomingBatch(this.peer._requestPending);
            }
            if (!batch) {
                // A reconnected sender may arrive before the accepted request object is retained.
                batch = this._ensureIncomingBatch({
                    transferId: message.transferId,
                    header: [message],
                    totalSize: message.size,
                    imagesOnly: (message.mime || '').startsWith('image/')
                });
            }

            if (batch instanceof Promise) {
                batch.then(resolved => this._registerFileHeader(resolved, message)).catch(error => console.error(error));
                return true;
            }
            this._registerFileHeader(batch, message);
            return true;
        }

        async _registerFileHeader(batch, message) {
            let fileState = batch.files.get(message.fileId);
            if (!fileState) {
                const recordId = `${batch.transferId}:${message.fileId}`;
                let meta = await this.repository.get('incoming', recordId);
                if (!meta) {
                    meta = {
                        id: recordId,
                        transferId: batch.transferId,
                        peerId: this.peerId,
                        fileId: message.fileId,
                        name: message.name,
                        mime: message.mime || 'application/octet-stream',
                        size: message.size,
                        offset: 0,
                        status: 'active',
                        createdAt: Date.now(),
                        updatedAt: Date.now()
                    };
                    await this.repository.put('incoming', meta).catch(() => {});
                }
                fileState = { meta, sink: await createPartSink(meta), lastPersistedOffset: meta.offset || 0 };
                batch.files.set(message.fileId, fileState);
            }
            fileState.meta.name = message.name || fileState.meta.name;
            fileState.meta.mime = message.mime || fileState.meta.mime;
            fileState.meta.size = message.size || fileState.meta.size;
        }

        onBlockMeta(message) {
            const batch = this.incomingBatches.get(message.transferId);
            const fileState = batch && batch.files.get(message.fileId);
            if (!fileState) {
                console.warn('Received block for unknown transfer file', message.transferId, message.fileId);
                return false;
            }
            fileState.pendingBlock = message;
            this.pendingBinaryBlock = { batch, fileState, meta: message };
            return true;
        }

        handleBinary(chunk) {
            const pending = this.pendingBinaryBlock;
            if (!pending) return false;
            this.pendingBinaryBlock = null;
            const { batch, fileState, meta } = pending;
            this._handleBlock(batch, fileState, meta, chunk).catch(error => this._handleIncomingError(batch, fileState, meta, error));
            return true;
        }

        async handleDataMessage(message) {
            const batch = this.incomingBatches.get(message.transferId);
            const fileState = batch && batch.files.get(message.fileId);
            if (!batch || !fileState) return false;
            const data = typeof base64ToArrayBuffer === 'function'
                ? base64ToArrayBuffer(message.data)
                : new Uint8Array(message.data).buffer;
            try {
                await this._handleBlock(batch, fileState, message, data);
            } catch (error) {
                this._handleIncomingError(batch, fileState, message, error);
            }
            return true;
        }

        async _handleBlock(batch, fileState, meta, data) {
            const length = data.byteLength || data.size || 0;
            if (length !== meta.length) {
                throw new Error(`Block length mismatch: expected ${meta.length}, received ${length}`);
            }
            if ((meta.crc >>> 0) !== crc32(data)) {
                throw new Error('Block CRC32 mismatch');
            }

            if (meta.offset < fileState.meta.offset) {
                if (meta.offset + meta.length <= fileState.meta.offset) {
                    this._sendBlockAck(batch, fileState, meta);
                    return;
                }
                throw new Error('Overlapping block conflicts with received offset');
            }
            if (meta.offset !== fileState.meta.offset) {
                throw new Error(`Block offset gap: expected ${fileState.meta.offset}, received ${meta.offset}`);
            }

            await fileState.sink.write(meta.offset, data);
            fileState.meta.offset += length;
            fileState.meta.updatedAt = Date.now();
            await this._persistIncomingOffset(fileState);

            this._sendBlockAck(batch, fileState, meta);
            this._emitIncomingProgress(batch);
        }

        async _persistIncomingOffset(fileState, force = false) {
            const offset = fileState.meta.offset || 0;
            const lastPersisted = fileState.lastPersistedOffset || 0;
            if (!force && offset - lastPersisted < METADATA_PERSIST_INTERVAL && offset < fileState.meta.size) {
                return;
            }
            await this.repository.put('incoming', fileState.meta).catch(() => {});
            fileState.lastPersistedOffset = offset;
        }

        _sendBlockAck(batch, fileState, meta) {
            this.sendJSON({
                type: 'transfer-block-ack',
                protocol: PROTOCOL_VERSION,
                transferId: batch.transferId,
                fileId: fileState.meta.fileId,
                sequence: meta.sequence,
                offset: fileState.meta.offset,
                crc: meta.crc
            });
        }

        async onFileEnd(message) {
            const batch = this.incomingBatches.get(message.transferId);
            const fileState = batch && batch.files.get(message.fileId);
            if (!batch || !fileState) return false;

            if (fileState.receivedFile) {
                this.peer.sendJSON({ type: 'file-transfer-complete', transferId: batch.transferId, fileId: message.fileId });
                return true;
            }
            if (fileState.meta.offset !== message.size) {
                throw new Error(`File end size mismatch: received ${fileState.meta.offset}, expected ${message.size}`);
            }

            const receivedFile = await fileState.sink.finish(fileState.meta.name, fileState.meta.mime);
            if (receivedFile.size !== fileState.meta.size) {
                throw new Error(`Assembled file size mismatch: ${receivedFile.size} !== ${fileState.meta.size}`);
            }
            fileState.receivedFile = receivedFile;
            fileState.meta.status = 'complete';
            fileState.meta.offset = fileState.meta.size;
            await this.repository.put('incoming', fileState.meta).catch(() => {});

            batch.receivedFiles.push(receivedFile);
            if (typeof Events !== 'undefined' && Events.fire) {
                Events.fire('file-received', receivedFile);
            }
            this.peer.sendJSON({
                type: 'file-transfer-complete',
                protocol: PROTOCOL_VERSION,
                transferId: batch.transferId,
                fileId: message.fileId
            });
            this._emitIncomingProgress(batch, true);

            const allComplete = [...batch.files.values()].every(state => state.meta.status === 'complete' && state.receivedFile);
            if (allComplete && !batch.completed) {
                batch.completed = true;
                const orderedFiles = batch.request.header
                    .map(header => batch.files.get(header.fileId)?.receivedFile)
                    .filter(Boolean);
                if (orderedFiles.length === batch.files.size) {
                    batch.receivedFiles = orderedFiles;
                }
                if (typeof Events !== 'undefined' && Events.fire) {
                    Events.fire('files-received', {
                        peerId: this.peerId,
                        files: batch.receivedFiles,
                        imagesOnly: batch.imagesOnly,
                        totalSize: batch.totalSize
                    });
                }
            }
            return true;
        }

        _emitIncomingProgress(batch, force = false) {
            const bytes = [...batch.files.values()].reduce((sum, fileState) => sum + Math.min(fileState.meta.offset || 0, fileState.meta.size), 0);
            const progress = batch.totalSize > 0 ? Math.min(1, bytes / batch.totalSize) : 1;
            if (!force && progress < 1 && progress - (batch.lastProgress || 0) < PROGRESS_STEP) return;
            batch.lastProgress = progress;
            if (typeof Events !== 'undefined' && Events.fire) {
                Events.fire('set-progress', { peerId: this.peerId, progress, status: 'transfer' });
                this.sendJSON({ type: 'progress', progress });
            }
        }

        _handleIncomingError(batch, fileState, meta, error) {
            console.error('Reliable incoming block failed:', error);
            try {
                this.sendJSON({
                    type: 'transfer-error',
                    transferId: batch?.transferId,
                    fileId: fileState?.meta?.fileId,
                    offset: meta?.offset || 0,
                    message: String(error && error.message || error)
                });
            } catch (_) { /* transport may be closed */ }
            if (typeof Events !== 'undefined' && Events.fire) {
                Events.fire('notify-user', translateTransfer(
                    'notifications.transfer-block-verification-failed',
                    'A received block failed verification. Reconnecting will resume the partial file.'
                ));
            }
        }

        handleTransferError(message) {
            console.warn('Peer reported transfer error:', message);
            if (this.activeOutgoing) {
                this.onTransportClosed();
            }
            return true;
        }

        hasActiveOutgoing() {
            return this.outgoingQueue.some(batch => batch.status === 'transferring' || batch.status === 'requesting' || batch.status === 'paused')
                || (this.activeOutgoing && this.activeOutgoing.status !== 'completed' && this.activeOutgoing.status !== 'declined');
        }
    }

    globalThis.PairDropTransfer = {
        version: PROTOCOL_VERSION,
        createController(peer) {
            return new PeerTransferController(peer);
        },
        createZipArchive,
        crc32,
        Crc32,
        TransferRepository,
        BLOCK_SIZE
    };
})();
