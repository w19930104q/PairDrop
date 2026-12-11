import test from 'node:test';
import assert from 'node:assert/strict';

import {
    OrderedQueue,
    UniqueNameAllocator,
    deduplicateFiles,
    fingerprintBlob,
    getUniqueFileName,
    resolveUniqueFileName
} from '../public/scripts/transfer-queue-core.mjs';

test('unique file names never reuse an existing name', () => {
    assert.equal(getUniqueFileName('photo.png', []), 'photo.png');
    assert.equal(getUniqueFileName('photo.png', ['photo.png']), 'photo (1).png');
    assert.equal(
        getUniqueFileName('photo.png', ['photo.png', 'photo (1).png']),
        'photo (2).png'
    );
    assert.equal(getUniqueFileName('archive.tar.gz', ['archive.tar.gz']), 'archive.tar (1).gz');
    assert.equal(getUniqueFileName('.gitignore', ['.gitignore']), '.gitignore (1)');
});

test('unique names compare case-insensitively by default', () => {
    assert.equal(getUniqueFileName('Photo.PNG', ['photo.png']), 'Photo (1).PNG');
    assert.equal(
        getUniqueFileName('Photo.PNG', ['photo.png'], {caseInsensitive: false}),
        'Photo.PNG'
    );
});

test('async existence checks and allocator claims avoid races', async () => {
    const existing = new Set(['a.txt', 'a (1).txt']);
    const name = await resolveUniqueFileName('a.txt', {
        usedNames: ['a.txt'],
        exists: async candidate => existing.has(candidate)
    });
    assert.equal(name, 'a (2).txt');

    const allocator = new UniqueNameAllocator({existingNames: ['same.jpg']});
    assert.equal(await allocator.allocate('same.jpg'), 'same (1).jpg');
    assert.equal(await allocator.allocate('same.jpg'), 'same (2).jpg');
    assert.equal(await allocator.allocate('other.jpg'), 'other.jpg');
});

test('content fingerprints identify identical bytes independently of file name', async () => {
    const bytes = new Uint8Array([255, 216, 255, 224, 0, 16, 74, 70, 73, 70]);
    const first = new File([bytes], 'first.jpg', {type: 'image/jpeg'});
    const second = new File([bytes], 'second-name.jpg', {type: 'image/jpeg'});
    const different = new File([new Uint8Array([1, 2, 3, 4])], 'different.png', {type: 'image/png'});

    assert.equal(await fingerprintBlob(first), await fingerprintBlob(second));
    assert.notEqual(await fingerprintBlob(first), await fingerprintBlob(different));

    const result = await deduplicateFiles([first, second, different]);
    assert.equal(result.accepted.length, 2);
    assert.equal(result.duplicates.length, 1);
    assert.equal(result.duplicates[0].file.name, 'second-name.jpg');
});

test('ordered queue executes 100 paste jobs strictly in enqueue order', async () => {
    const executionOrder = [];
    const completionOrder = [];
    let activeJobs = 0;
    let maxActiveJobs = 0;

    const queue = new OrderedQueue({
        name: 'paste-order-test',
        process: async job => {
            activeJobs += 1;
            maxActiveJobs = Math.max(maxActiveJobs, activeJobs);
            executionOrder.push(job.sequence);
            await new Promise(resolve => setImmediate(resolve));
            completionOrder.push(job.sequence);
            activeJobs -= 1;
            return job.sequence;
        }
    });

    for (let sequence = 1; sequence <= 100; sequence += 1) {
        queue.enqueue({sequence}, {sequence});
    }

    await queue.drain();

    assert.equal(maxActiveJobs, 1);
    assert.deepEqual(executionOrder, Array.from({length: 100}, (_, index) => index + 1));
    assert.deepEqual(completionOrder, Array.from({length: 100}, (_, index) => index + 1));
    assert.equal(queue.queue.length, 0);
    assert.deepEqual(
        [...queue.entries.values()].map(entry => entry.sequence),
        Array.from({length: 100}, (_, index) => index + 1)
    );
    assert.ok([...queue.entries.values()].every(entry => entry.status === 'completed'));
});

test('queue starts the next job only after the active job settles', async () => {
    const events = [];
    let releaseFirst;
    const firstJobStarted = new Promise(resolve => {
        releaseFirst = resolve;
    });

    const queue = new OrderedQueue({
        process: async job => {
            events.push(`start-${job.id}`);
            if (job.id === 1) await firstJobStarted;
            events.push(`end-${job.id}`);
        }
    });

    queue.enqueue({id: 1}, {id: 'job-1'});
    queue.enqueue({id: 2}, {id: 'job-2'});
    await Promise.resolve();
    await Promise.resolve();

    assert.deepEqual(events, ['start-1']);
    releaseFirst();
    await queue.drain();
    assert.deepEqual(events, ['start-1', 'end-1', 'start-2', 'end-2']);
});
