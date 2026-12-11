class TransferQueuePanel {

    constructor(store) {
        this.store = store || window.TransferQueueCore?.transferQueueStore;
        this.rows = new Map();
        if (!this.store || document.getElementById('transfer-queue-panel')) return;

        this.root = document.createElement('section');
        this.root.id = 'transfer-queue-panel';
        this.root.className = 'transfer-queue-panel';
        this.root.setAttribute('aria-label', 'Transfer queue');
        this.root.innerHTML = `
            <button type="button" class="tq-header" id="transfer-queue-toggle" aria-expanded="true" aria-controls="transfer-queue-list">
                <span class="tq-title" data-i18n-key="transfer_queue.title">Transfer queue</span>
                <span class="tq-count" id="transfer-queue-count">0</span>
                <svg class="tq-chevron" viewBox="0 0 24 24" aria-hidden="true">
                    <path d="M7.41 8.59 12 13.17l4.59-4.58L18 10l-6 6-6-6z"></path>
                </svg>
            </button>
            <div class="tq-body" id="transfer-queue-list" role="list" aria-live="polite"></div>
        `;

        document.body.appendChild(this.root);
        this.$list = this.root.querySelector('#transfer-queue-list');
        this.$count = this.root.querySelector('#transfer-queue-count');
        this.$toggle = this.root.querySelector('#transfer-queue-toggle');
        this.$title = this.root.querySelector('.tq-title');

        this.$toggle.addEventListener('click', () => {
            const collapsed = this.root.classList.toggle('collapsed');
            this.$toggle.setAttribute('aria-expanded', String(!collapsed));
        });

        this.store.addEventListener('entry-added', event => this._addRow(event.detail));
        this.store.addEventListener('entry-updated', event => this._scheduleRender(event.detail));
        this.store.list().forEach(entry => this._addRow(entry));
        this._updateTitle();
    }

    _translate(key, fallback) {
        try {
            if (window.Localization && typeof Localization.getTranslation === 'function') {
                const translated = Localization.getTranslation(`transfer_queue.${key}`, null, {}, true);
                if (translated) return translated;
            }
        } catch (_) {
            // Use the fallback when localization data is not ready.
        }
        return fallback;
    }

    _updateTitle() {
        if (!this.$title) return;
        this.$title.textContent = this._translate('title', 'Transfer queue');
    }

    _directionLabel(direction) {
        const labels = {
            paste: ['direction_paste', 'Paste'],
            send: ['direction_send', 'Send'],
            receive: ['direction_receive', 'Receive'],
            save: ['direction_save', 'Save']
        };
        const [key, fallback] = labels[direction] || labels.send;
        return this._translate(key, fallback);
    }

    _statusLabel(entry) {
        const labels = {
            queued: ['status_queued', 'Queued'],
            preparing: ['status_preparing', 'Preparing'],
            hashing: ['status_hashing', 'Checking content'],
            ready: ['status_ready', 'Ready'],
            running: ['status_running', 'Running'],
            transferring: ['status_transferring', 'Transferring'],
            saving: ['status_saving', 'Saving'],
            completed: ['status_completed', 'Completed'],
            failed: ['status_failed', 'Failed'],
            duplicate: ['status_duplicate', 'Duplicate skipped'],
            cancelled: ['status_cancelled', 'Cancelled']
        };
        const [key, fallback] = labels[entry.status] || ['status_queued', entry.status];
        let label = this._translate(key, fallback);
        if (entry.status === 'failed' && entry.error) label = `${label}: ${entry.error}`;
        return label;
    }

    _addRow(entry) {
        if (this.rows.has(entry.id)) {
            this._scheduleRender(entry);
            return;
        }

        const row = document.createElement('div');
        row.className = `tq-row tq-direction-${entry.direction || 'send'} tq-status-${entry.status || 'queued'}`;
        row.dataset.transferQueueId = entry.id;
        row.dataset.transferSequence = String(entry.sequence || '');
        row.setAttribute('role', 'listitem');
        row.innerHTML = `
            <span class="tq-order"></span>
            <span class="tq-main">
                <span class="tq-name"></span>
                <span class="tq-meta">
                    <span class="tq-direction"></span>
                    <span class="tq-state"></span>
                </span>
                <span class="tq-progress-track"><span class="tq-progress-bar"></span></span>
            </span>
        `;

        this.$list.appendChild(row);
        this.rows.set(entry.id, row);
        this._renderRow(row, entry);
        this._updateCount();
    }

    _scheduleRender(entry) {
        const row = this.rows.get(entry.id);
        if (!row) {
            this._addRow(entry);
            return;
        }

        row._pendingEntry = entry;
        if (row._renderFrame) return;

        row._renderFrame = requestAnimationFrame(() => {
            row._renderFrame = 0;
            this._renderRow(row, row._pendingEntry || entry);
            this._updateCount();
        });
    }

    _renderRow(row, entry) {
        row.className = `tq-row tq-direction-${entry.direction || 'send'} tq-status-${entry.status || 'queued'}`;
        row.querySelector('.tq-order').textContent = entry.sequence || '';

        const displayName = entry.savedName || entry.name || entry.fileName || '';
        const nameNode = row.querySelector('.tq-name');
        nameNode.textContent = displayName || this._translate('unnamed_file', 'Unnamed file');
        nameNode.title = entry.savedName && entry.name && entry.savedName !== entry.name
            ? `${entry.name} → ${entry.savedName}`
            : displayName;

        row.querySelector('.tq-direction').textContent = this._directionLabel(entry.direction);
        row.querySelector('.tq-state').textContent = this._statusLabel(entry);

        const progress = Math.max(0, Math.min(1, Number(entry.progress) || 0));
        const bar = row.querySelector('.tq-progress-bar');
        bar.style.width = `${Math.round(progress * 100)}%`;
        row.setAttribute('aria-label', `${entry.sequence} ${displayName}: ${this._statusLabel(entry)}`);
    }

    _updateCount() {
        if (!this.$count) return;
        const entries = this.store.list();
        const active = entries.filter(entry =>
            [
                window.TransferQueueCore.QUEUE_STATUS.QUEUED,
                window.TransferQueueCore.QUEUE_STATUS.PREPARING,
                window.TransferQueueCore.QUEUE_STATUS.HASHING,
                window.TransferQueueCore.QUEUE_STATUS.READY,
                window.TransferQueueCore.QUEUE_STATUS.RUNNING,
                window.TransferQueueCore.QUEUE_STATUS.TRANSFERRING,
                window.TransferQueueCore.QUEUE_STATUS.SAVING
            ].includes(entry.status)
        ).length;
        this.$count.textContent = active > 0 ? `${active}/${entries.length}` : String(entries.length);
    }
}

window.TransferQueuePanel = TransferQueuePanel;
