const { createRedisConnection } = require('./redisClient');
const { moveReadyDelayedJobs } = require('./queue');

const INTERVAL_MS = Number(process.env.SCHEDULER_INTERVAL_MS || 2000);
const BATCH_SIZE = Number(process.env.SCHEDULER_BATCH_SIZE || 100);

async function main() {
  const client = createRedisConnection('scheduler');
  await client.connect();

  console.log(`[scheduler] running (interval=${INTERVAL_MS}ms, batchSize=${BATCH_SIZE})`);

  // Scheduler promotes delayed jobs into active queues when their run time arrives.
  setInterval(async () => {
    try {
      const moved = await moveReadyDelayedJobs(client, BATCH_SIZE);
      if (moved > 0) {
        console.log(`[scheduler] moved ${moved} delayed job(s) into active queues`);
      }
    } catch (err) {
      console.error('[scheduler] tick failed:', err.message);
    }
  }, INTERVAL_MS);
}

main().catch((err) => {
  console.error('[scheduler] fatal error:', err);
  process.exit(1);
});
