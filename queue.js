const { deserializeJob, serializeJob } = require('./job');

const QUEUES = {
  HIGH: 'jobs:high',
  NORMAL: 'jobs:normal',
  DEAD_LETTER: 'jobs:dead-letter',
  DELAYED: 'jobs:delayed',
};

function getQueueName(priority = 'normal') {
  return priority === 'high' ? QUEUES.HIGH : QUEUES.NORMAL;
}

async function enqueueJob(client, job, priority = 'normal') {
  const queueName = getQueueName(priority);
  await client.lPush(queueName, serializeJob(job));
}

async function enqueueDelayedJob(client, job, delayMs = 0, priority = 'normal') {
  const runAt = Date.now() + Math.max(delayMs, 0);
  const delayedEntry = JSON.stringify({
    priority,
    job,
  });

  await client.zAdd(QUEUES.DELAYED, [{ score: runAt, value: delayedEntry }]);
}

async function consumeJobBlocking(blockingClient, timeoutSeconds = 0) {
  // BRPOP blocks until one of the queues has data, which is efficient for idle workers.
  const result = await blockingClient.brPop([QUEUES.HIGH, QUEUES.NORMAL], timeoutSeconds);

  if (!result) {
    return null;
  }

  const job = deserializeJob(result.element);
  const priority = result.key === QUEUES.HIGH ? 'high' : 'normal';
  return { job, priority };
}

async function retryOrMoveToDeadLetter(client, job, maxRetries = 3) {
  const nextRetry = job.retryCount + 1;

  if (nextRetry > maxRetries) {
    await client.lPush(QUEUES.DEAD_LETTER, serializeJob(job));
    return { status: 'dead-lettered', retries: job.retryCount };
  }

  const retriedJob = {
    ...job,
    retryCount: nextRetry,
  };

  await enqueueJob(client, retriedJob, job.priority);
  return { status: 'retried', retries: nextRetry };
}

async function moveReadyDelayedJobs(client, batchSize = 100) {
  const now = Date.now();
  const readyItems = await client.zRangeByScore(QUEUES.DELAYED, 0, now, {
    LIMIT: {
      offset: 0,
      count: batchSize,
    },
  });

  if (readyItems.length === 0) {
    return 0;
  }

  let moved = 0;
  for (const value of readyItems) {
    const parsed = JSON.parse(value);
    const queueName = getQueueName(parsed.priority);

    // Move delayed entries back into active lists once their score timestamp is due.
    const tx = client.multi();
    tx.zRem(QUEUES.DELAYED, value);
    tx.lPush(queueName, serializeJob(parsed.job));

    const result = await tx.exec();
    if (Array.isArray(result) && result[0] >= 1) {
      moved += 1;
    }
  }

  return moved;
}

module.exports = {
  QUEUES,
  enqueueJob,
  enqueueDelayedJob,
  consumeJobBlocking,
  retryOrMoveToDeadLetter,
  moveReadyDelayedJobs,
};
