require('dotenv').config();
const express = require('express');
const webhookRouter = require('./src/webhook');

// boot th worker in same process to keep it simple
require('./src/worker');

const app = express();
app.use(express.json({ limit: '50mb' })); // as bacthes can be large that's why keeping 50mb

app.use('/webhooks', webhookRouter);

app.get('/health', (_, res) => res.json({ ok: true }));

const PORT = process.env.PORT || 3000;
app.listen(PORT, () => console.log(`Server running on port ${PORT}`));
