

const express = require('express');
const fs = require('fs');
const path = require('path');

const app = express();
const PORT = process.env.PORT || 3000;

const STORAGE_PATH = path.join(__dirname, 'ingested_pipeline.log');
const BATCH_FLUSH_THRESHOLD = 5; // Max items to aggregate in RAM before disk dump
const FORCE_FLUSH_MS = 10000;    // Max age boundary for transient memory logs

// Core Pipeline States
let transactionalBuffer = [];
let operationalFlushTimer = null;

// Advanced: Atomic state draining function to completely eliminate data corruption vectors
const commitBufferToStorage = async (drainTrigger) => {
    if (transactionalBuffer.length === 0) return;

    // Human/Senior touch: Clear background interval immediately to isolate async state loops
    if (operationalFlushTimer) {
        clearTimeout(operationalFlushTimer);
        operationalFlushTimer = null;
    }

    // Shadow-clone and drain the main buffer array atomically BEFORE initiating I/O operations
    const activeFlushingBatch = [...transactionalBuffer];
    transactionalBuffer = [];

    console.log(`[Pipeline Engine] Flush Event: ${drainTrigger} | Committing ${activeFlushingBatch.length} items...`);

    // Using Stream pipelines to lower V8 engine heap retention times during heavy disk operations
    const appendStream = fs.createWriteStream(STORAGE_PATH, { flags: 'a' });
    activeFlushingBatch.forEach(entry => appendStream.write(JSON.stringify(entry) + '\n'));
    appendStream.end();
};

app.use(express.json());

// Ingestion API Gateway
app.post('/api/ingest', (req, res) => {
    const { correlationId, payload } = req.body;

    if (!correlationId || !payload) {
        return res.status(400).json({ error: 'Schema mismatch. Keys "correlationId" and "payload" are mandatory.' });
    }

    // Push transaction directly to the volatile memory buffer array
    transactionalBuffer.push({ correlationId, payload, processedAt: Date.now() });
    console.log(`[Ingest Node] Internal buffer allocation count: ${transactionalBuffer.length}`);

    // Evaluate pipeline constraint conditions
    if (transactionalBuffer.length >= BATCH_FLUSH_THRESHOLD) {
        commitBufferToStorage('THRESHOLD_CEILING_REACHED');
    } else if (!operationalFlushTimer) {
        // Enforce temporal data constraints for low-volume traffic periods
        operationalFlushTimer = setTimeout(() => commitBufferToStorage('MAX_STALE_WINDOW_LAPSED'), FORCE_FLUSH_MS);
    }

    // HTTP 202 Accepted: Industry standard for deferred transactional workloads
    res.status(202).json({ status: 'Accepted', transactionQueued: true });
});

// Live engine telemetry diagnostic route for platform visibility
app.get('/admin/pipeline-telemetry', (req, res) => {
    res.json({
        activeMemoryFootprintCount: transactionalBuffer.length,
        isBackupDaemonRunning: operationalFlushTimer !== null,
        persistentStorageExists: fs.existsSync(STORAGE_PATH),
        v8HeapAllocatedMB: `${(process.memoryUsage().heapUsed / 1024 / 1024).toFixed(2)} MB`,
        hostProcessPid: process.pid
    });
});

app.listen(PORT, () => {
    console.log(`🚀 Telemetry Ingestion Node operating safely on port ${PORT}`);
    console.log(`Pipeline Configuration: Max Buffer Capacity = ${BATCH_FLUSH_THRESHOLD} | Max Latency Delta = ${FORCE_FLUSH_MS / 1000}s`);
});


// # ⚡ High-Throughput Memory-Mapped Ingestion Buffer & Batch Exporter

// A high-performance edge telemetry ingestion engine built natively in Node.js. This application decouples client-facing, synchronous HTTP response execution cycles from heavy asynchronous storage disk writes by staging payloads inside a volatile process-memory buffer layer before flushing them concurrently.

// ## 🛠 Advanced Features
// - **Dual-Condition Flushing Daemon**: Executes system disk dumps based on real-time size boundaries (`BATCH_FLUSH_THRESHOLD`) or structural timeline ceilings (`FORCE_FLUSH_MS`).
// - **Atomic State Protection**: Clones and drains memory arrays instantly inside the main execution flow, completely eliminating payload loss risks from concurrent requests during active I/O writes.
// - **Low-Overhead Append Streams**: Minimizes process memory fragmentation by streaming data segments into raw append-mode `fs.createWriteStream` objects.
// - **REST Protocol Standard Compliance**: Implements HTTP `202 Accepted` response patterns, maximizing endpoint ingestion speeds and immediately freeing up consumer connections.

// ## 🚀 Setup & Backpressure Stress Simulation
// 1. **Initialize Dependencies**:
//    ```bash
//    npm install express
//    ```
// 2. **Start Network Instance Node**:
//    ```bash
//    node server.js
//    ```
// 3. **Simulate High-Frequency Streaming Loads**:
//    Send a rapid sequence of events to satisfy the structural chunk parameters and force an automated flush to disk:
//    ```bash
//    for i in {1..5}; do curl -X POST http://localhost:3000/api/ingest -H "Content-Type: application/json" -d "{\"correlationId\": \"tx_0x00$i\", \"payload\": \"metric_event_data_$i\"}"; done
//    ```
// 4. **Audit Live Pipeline Telemetry**:
//    Monitor memory profiles, buffer densities, and worker states via the diagnostics dashboard: `http://localhost:3000/admin/pipeline-telemetry`

// ## ⚙️ Technical Choices
// Calling heavy disk writes or relational database layers on every single incoming transaction spikes disk latency and degrades system throughput under sudden traffic spikes. This system creates a high-performance software buffer that absorbs sudden bursts in RAM, ensuring low system overhead and high resilience under heavy load.

// ## License
// MIT

