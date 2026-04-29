const { Worker } = require('bullmq');
const { db } = require('./db');
const { bankingApiLimiter } = require('./rateLimiter');
const { redisConnection } = require('./queue');
const axios = require('axios');

const CHUNK_SIZE = 100; // process transactions in chunks to avoid memory issues

// Fetch extra transaction details from banking API (respecting rate limit)
async function fetchTransactionDetails(txnId) {
  await bankingApiLimiter.acquire();
  const { data } = await axios.get(
    `${process.env.BANKING_API_URL}/transactions/${txnId}`,
    { headers: { Authorization: `Bearer ${process.env.BANKING_API_KEY}` }, timeout: 5000 }
  );
  return data;
}

// Split array into smaller arrays of size n
function chunk(arr, n) {
  const chunks = [];
  for (let i = 0; i < arr.length; i += n) {
    chunks.push(arr.slice(i, i + n));
  }
  return chunks;
}

async function processTransactionBatch(job) {
  const { account_id, batch_id, transactions } = job.data;

  // --- Step 1: Idempotency check at the batch level ---
  // If we've fully processed this batch before, bail out immediately.
  const batchRecord = await db('transaction_batches')
    .where({ batch_id })
    .first();

  if (batchRecord?.status === 'completed') {
    console.log(`[worker] Skipping duplicate batch ${batch_id}`);
    return { skipped: true };
  }

  // Mark batch as in-progress (upsert so we don't dupe on concurrent workers)
  await db('transaction_batches')
    .insert({ batch_id, account_id, status: 'processing', created_at: new Date() })
    .onConflict('batch_id')
    .merge({ status: 'processing' });

  // --- Step 2: Process in chunks ---
  const chunks = chunk(transactions, CHUNK_SIZE);
  let totalProcessed = 0;

  for (const txnChunk of chunks) {
    // Pull existing txn_ids in this chunk to detect per-transaction duplicates
    const incomingIds = txnChunk.map((t) => t.transaction_id);
    const existing = await db('transactions')
      .whereIn('transaction_id', incomingIds)
      .pluck('transaction_id');

    const existingSet = new Set(existing);
    const newTxns = txnChunk.filter((t) => !existingSet.has(t.transaction_id));

    if (newTxns.length === 0) continue;

    // --- Step 3: Fetch enrichment data for new transactions only ---
    // We only call the API for transactions that need extra details
    const enriched = await Promise.all(
      newTxns.map(async (txn) => {
        if (!txn.needs_detail) return txn; // not all txns need a round-trip
        try {
          const detail = await fetchTransactionDetails(txn.transaction_id);
          return { ...txn, ...detail };
        } catch (err) {
          // Don't fail the whole batch for one enrichment failure — log and continue
          console.error(`[worker] Failed to enrich txn ${txn.transaction_id}:`, err.message);
          return txn;
        }
      })
    );

    // --- Step 4: Insert new transactions ---
    const rows = enriched.map((t) => ({
      transaction_id: t.transaction_id,
      account_id,
      amount: t.amount, // positive = credit, negative = debit
      currency: t.currency || 'PHP',
      description: t.description,
      category: t.category || null,
      transacted_at: new Date(t.date),
      batch_id,
      created_at: new Date(),
    }));

    await db('transactions').insert(rows).onConflict('transaction_id').ignore();

    totalProcessed += newTxns.length;
    job.updateProgress(Math.round((totalProcessed / transactions.length) * 100));
  }

  // --- Step 5: Recalculate running balance ---
  // We recalculate from the oldest unprocessed txn to keep things consistent.
  // This is a single SQL pass — fast even for large accounts.
  await recalculateBalance(account_id);

  // --- Step 6: Mark batch done ---
  await db('transaction_batches')
    .where({ batch_id })
    .update({ status: 'completed', completed_at: new Date(), txn_count: totalProcessed });

  console.log(`[worker] Batch ${batch_id} done — ${totalProcessed} new txns for account ${account_id}`);
  return { processed: totalProcessed };
}

// Recalculate running_balance for every transaction on this account in date order.
// We do this in the DB to avoid loading thousands of rows into memory.
async function recalculateBalance(account_id) {
  // Raw SQL because Knex doesn't support window functions cleanly across all dialects
  await db.raw(`
    UPDATE transactions t
    JOIN (
      SELECT
        transaction_id,
        SUM(amount) OVER (
          PARTITION BY account_id
          ORDER BY transacted_at ASC, transaction_id ASC
        ) AS running_balance
      FROM transactions
      WHERE account_id = ?
    ) calc ON t.transaction_id = calc.transaction_id
    SET t.running_balance = calc.running_balance
    WHERE t.account_id = ?
  `, [account_id, account_id]);
}

// Boot the worker — concurrency of 5 means 5 batches processed in parallel per process
const worker = new Worker('process-transactions', processTransactionBatch, {
  connection: redisConnection,
  concurrency: 5,
});

worker.on('failed', (job, err) => {
  console.error(`[worker] Job ${job.id} failed after ${job.attemptsMade} attempts:`, err.message);
});

worker.on('completed', (job, result) => {
  if (!result?.skipped) {
    console.log(`[worker] Job ${job.id} completed:`, result);
  }
});

module.exports = { worker };
