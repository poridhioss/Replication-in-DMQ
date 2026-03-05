const express = require('express');
const axios = require('axios');
const HashRing = require('./hashRing');
const HealthMonitor = require('./healthMonitor');

const app = express();
app.use(express.json());

const REPLICATION_FACTOR = parseInt(process.env.REPLICATION_FACTOR || '3');
const PORT = 7000;

// Build Hash Ring from environment
// BROKER_NODES format: "node-a=http://node-a:5000,node-b=http://node-b:5000,..."
const ring = new HashRing(150);

const brokerNodesEnv = process.env.BROKER_NODES || '';
brokerNodesEnv.split(',').forEach(entry => {
  const [name, url] = entry.trim().split('=');
  if (name && url) {
    ring.addNode(name, url);
    console.log(`[Coordinator] Registered broker: ${name} → ${url}`);
  }
});

// Failover State
// Tracks failover events and which node is the current primary after promotion
const failoverEvents = [];
// nodeName → promoted replica name (used for routing after failover)
const promotedNodes = new Map();

// Health Monitor
const monitor = new HealthMonitor({
  ring,
  checkIntervalMs: 5000,
  failureThreshold: 3,

  onFailure: async (failedNode) => {
    console.log(`\n${'='.repeat(60)}`);
    console.log(`[Coordinator] 🔴 FAILOVER TRIGGERED for ${failedNode}`);
    console.log(`${'='.repeat(60)}`);

    // Per-key promotion: we do not promote a single node. For each key whose
    // primary was failedNode, the effective primary will be resolved at
    // produce/consume time as the first healthy replica for that key.
    promotedNodes.set(failedNode, null);
    monitor.markFailedOver(failedNode);

    const event = {
      failedNode,
      promotedNode: 'per-key (first healthy replica)',
      timestamp: new Date().toISOString(),
    };
    failoverEvents.push(event);

    console.log(`[Coordinator] ✅ ${failedNode} marked failed. Effective primary per key = first healthy replica.`);
    console.log(`${'='.repeat(60)}\n`);
  },

  onRecovery: (recoveredNode) => {
    console.log(`[Coordinator] 🟢 ${recoveredNode} has recovered.`);
    console.log(`[Coordinator] Keeping current topology — effective primary remains first healthy replica per key.`);
  },
});

monitor.start();

// Helper: resolve effective primary for a key (primary + its replica list)
// When primary has failed, returns the first healthy replica for that key.
function resolveEffectivePrimary(primary, replicas) {
  if (!promotedNodes.has(primary)) return primary;

  const status = monitor.getStatus();
  for (const nodeName of replicas) {
    const s = status[nodeName] && status[nodeName].status;
    if (s === 'HEALTHY' || s === 'RECOVERED') return nodeName;
  }
  return replicas[0] || primary;
}

// Routes

/**
 * POST /produce
 * Body: { key, payload }
 * Routes message to the correct primary broker and triggers replication.
 */
app.post('/produce', async (req, res) => {
  const { key, payload } = req.body;

  if (!key || payload === undefined) {
    return res.status(400).json({ error: 'key and payload are required' });
  }

  const { primary: rawPrimary, replicas: rawReplicas, keyHash } = ring.getNodesForKey(key, REPLICATION_FACTOR);
  const primary = resolveEffectivePrimary(rawPrimary, rawReplicas);
  const replicas = rawReplicas.filter(n => n !== primary);

  const primaryUrl = ring.getNodeUrl(primary);
  const replicaUrls = replicas.map(n => ring.getNodeUrl(n)).filter(Boolean);

  console.log(`\n[Coordinator] PRODUCE key="${key}"`);
  console.log(`  Key Hash  : ${keyHash}`);
  console.log(`  Primary   : ${primary} (${primaryUrl})`);
  console.log(`  Replicas  : ${replicas.join(', ')}`);

  try {
    const response = await axios.post(`${primaryUrl}/store`, {
      key,
      payload,
      replicateTo: replicaUrls,
    });

    res.status(201).json({
      success: true,
      key,
      keyHash,
      primary,
      replicas,
      replicationResults: response.data.replicationResults,
    });
  } catch (err) {
    console.log(`[Coordinator] Primary ${primary} unreachable: ${err.message}`);
    res.status(503).json({ success: false, error: `Primary broker ${primary} is unreachable`, key });
  }
});

/**
 * GET /consume/:key
 * Reads a message from the primary (falls back to replica if primary is down).
 */
app.get('/consume/:key', async (req, res) => {
  const { key } = req.params;
  const { primary: rawPrimary, replicas: rawReplicas } = ring.getNodesForKey(key, REPLICATION_FACTOR);
  const primary = resolveEffectivePrimary(rawPrimary, rawReplicas);
  const otherReplicas = rawReplicas.filter(r => r !== primary);

  // Try primary first, then each replica
  const candidates = [primary, ...otherReplicas];

  for (const nodeName of candidates) {
    const url = ring.getNodeUrl(nodeName);
    if (!url) continue;

    try {
      const response = await axios.get(`${url}/fetch/${key}`, { timeout: 2000 });
      if (response.data.success) {
        console.log(`[Coordinator] CONSUME key="${key}" → served by ${nodeName}${promotedNodes.has(rawPrimary) ? ' (FAILOVER)' : ''}`);
        return res.json({
          ...response.data,
          servedBy: nodeName,
          failover: promotedNodes.has(rawPrimary),
          source: nodeName === primary ? 'primary' : 'replica',
        });
      }
    } catch {
      console.log(`[Coordinator] Node ${nodeName} unreachable when consuming key="${key}", trying next...`);
    }
  }

  res.status(404).json({ success: false, key, error: 'Message not found on any node' });
});

/**
 * GET /ring
 * Shows the current state of the hash ring.
 */
app.get('/ring', (req, res) => {
  res.json(ring.getRingInfo());
});

/**
 * GET /route/:key
 * Shows where a given key would be routed without actually producing/consuming.
 */
app.get('/route/:key', (req, res) => {
  const { key } = req.params;
  const { primary: rawPrimary, replicas: rawReplicas, keyHash } = ring.getNodesForKey(key, REPLICATION_FACTOR);
  const primary = resolveEffectivePrimary(rawPrimary, rawReplicas);
  const replicas = rawReplicas.filter(r => r !== primary);

  res.json({
    key,
    keyHash,
    primary,
    primaryUrl: ring.getNodeUrl(primary),
    replicas,
    replicaUrls: replicas.map(n => ring.getNodeUrl(n)),
    failoverActive: promotedNodes.size > 0,
  });
});

/**
 * GET /health/nodes
 * Shows health status of all broker nodes.
 */
app.get('/health/nodes', (req, res) => {
  res.json(monitor.getStatus());
});

/**
 * GET /failover/status
 * Shows failover history.
 */
app.get('/failover/status', (req, res) => {
  const activePromotions = Object.fromEntries(
    [...promotedNodes.entries()].map(([failed, promoted]) => [
      failed,
      promoted ?? 'per-key (first healthy replica)',
    ])
  );
  res.json({
    totalFailovers: failoverEvents.length,
    activePromotions,
    events: failoverEvents,
  });
});

/**
 * GET /health
 * Coordinator self-health check.
 */
app.get('/health', (req, res) => {
  res.json({ status: 'healthy', service: 'coordinator', timestamp: new Date().toISOString() });
});

// Start
app.listen(PORT, () => {
  console.log(`\n${'='.repeat(60)}`);
  console.log('COORDINATOR SERVICE STARTED');
  console.log(`${'='.repeat(60)}`);
  console.log(`Port             : ${PORT}`);
  console.log(`Replication Factor: ${REPLICATION_FACTOR}`);
  console.log(`Brokers          : ${ring.getAllNodeNames().join(', ')}`);
  console.log(`${'='.repeat(60)}\n`);
});