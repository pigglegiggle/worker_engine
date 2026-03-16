const { createRedisConnection } = require('./redisClient');
const { consumeJobBlocking, retryOrMoveToDeadLetter } = require('./queue');

const WORKER_ID = process.env.WORKER_ID || `worker-${Math.floor(Math.random() * 10000)}`;
const CONCURRENCY = Number(process.env.WORKER_CONCURRENCY || 3);
const MAX_RETRIES = Number(process.env.MAX_RETRIES || 3);

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function processJob(job) {
  // Simulate asynchronous background work performed by this worker process.
  const baseWorkMs = Number(job.payload?.workMs || 500);
  const jitter = Math.floor(Math.random() * 400);
  await sleep(baseWorkMs + jitter);

  const shouldAlwaysFail = Boolean(job.payload?.shouldFail);
  const failRate = typeof job.payload?.failRate === 'number' ? job.payload.failRate : 0;
  const randomFail = Math.random() < failRate;

  if (shouldAlwaysFail || randomFail) {
    throw new Error('Simulated job failure');
  }

  return { simulatedDurationMs: baseWorkMs + jitter };
}

async function main() {
  const blockingClient = createRedisConnection(`${WORKER_ID}-blocking`);
  const commandClient = createRedisConnection(`${WORKER_ID}-commands`);

  await Promise.all([blockingClient.connect(), commandClient.connect()]);

  console.log(`[${WORKER_ID}] online (concurrency=${CONCURRENCY}, maxRetries=${MAX_RETRIES})`);

  // In-flight set enables concurrent async processing in one worker process.
  const inFlight = new Set();

  while (true) {
    if (inFlight.size >= CONCURRENCY) {
      await Promise.race(inFlight);
      continue;
    }

    const consumed = await consumeJobBlocking(blockingClient, 2);
    if (!consumed) {
      continue;
    }

    const { job, priority } = consumed;
    job.priority = priority;

    const task = (async () => {
      console.log(`[${WORKER_ID}] job started id=${job.id} type=${job.type} retry=${job.retryCount}`);

      try {
        const result = await processJob(job);
        console.log(`[${WORKER_ID}] job completed id=${job.id} durationMs=${result.simulatedDurationMs}`);
      } catch (err) {
        console.log(`[${WORKER_ID}] job failed id=${job.id} retry=${job.retryCount} error="${err.message}"`);

        // Failed jobs are retried until max retries, then sent to dead-letter queue.
        const retryResult = await retryOrMoveToDeadLetter(commandClient, job, MAX_RETRIES);

        if (retryResult.status === 'retried') {
          console.log(`[${WORKER_ID}] job retried id=${job.id} nextRetry=${retryResult.retries}`);
        } else {
          console.log(`[${WORKER_ID}] moved to dead-letter id=${job.id} finalRetry=${retryResult.retries}`);
        }
      }
    })();

    inFlight.add(task);
    task.finally(() => inFlight.delete(task));
  }
}

main().catch((err) => {
  console.error(`[${WORKER_ID}] fatal error:`, err);
  process.exit(1);
});
