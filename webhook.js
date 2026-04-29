const express = require('express');
const crypto = require('crypto');
const { queue } = require('./queue');

const router = express.Router();

// Verify the webhook came from our banking provider
function verifySignature(req) {
  const sig = req.headers['x-webhook-signature'];
  const secret = process.env.WEBHOOK_SECRET;
  if (!sig || !secret) return false;

  const expected = crypto
    .createHmac('sha256', secret)
    .update(JSON.stringify(req.body))
    .digest('hex');

  return crypto.timingSafeEqual(Buffer.from(sig), Buffer.from(expected));
}

// POST /webhooks/transactions
router.post('/transactions', async (req, res) => {

  // quickly invalid it
  if (!verifySignature(req)) {
    return res.status(401).json({ error: 'Invalid signature' });
  }

  const { account_id, batch_id, transactions } = req.body;

  if (!account_id || !batch_id || !Array.isArray(transactions)) {
    return res.status(400).json({ error: 'Malformed payload' });
  }

  // Push to queue immediately and return — processing happens async
  await queue.add('process-transactions', {
    account_id,
    batch_id,
    transactions,
    received_at: Date.now(),
  });

  // 202 = accepted but not yet processed 
  return res.status(202).json({ queued: true, batch_id });
});

module.exports = router;
