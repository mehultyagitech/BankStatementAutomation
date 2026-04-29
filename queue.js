const { Queue, Worker, QueueEvents } = require('bullmq');

const redisConnection = {
  host: process.env.REDIS_HOST || 'localhost',
  port: process.env.REDIS_PORT || 6379,
};

// One queue for incoming webhook batches
const queue = new Queue('process-transactions', {
  connection: redisConnection,
  defaultJobOptions: {
    attempts: 3,
    backoff: {
      type: 'exponential',
      delay: 2000, // 2s → 4s → 8s
    },
    removeOnComplete: 100, // keep only last 100 job for debugging so that space must be at optimized level
    removeOnFail: 500,
  },
});

module.exports = { queue, redisConnection };
