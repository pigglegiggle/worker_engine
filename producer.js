const { createRedisConnection } = require('./redisClient');
const { createJob } = require('./job');
const { enqueueDelayedJob, enqueueJob } = require('./queue');

function parseFlags(argv) {
  const flags = {
    priority: 'normal',
    delayMs: 0,
    failRate: null,
  };

  for (let i = 0; i < argv.length; i += 1) {
    const token = argv[i];

    if (token === '--priority' && argv[i + 1]) {
      flags.priority = argv[i + 1] === 'high' ? 'high' : 'normal';
      i += 1;
      continue;
    }

    if (token === '--delay' && argv[i + 1]) {
      flags.delayMs = Number(argv[i + 1]) || 0;
      i += 1;
      continue;
    }

    if (token === '--fail-rate' && argv[i + 1]) {
      flags.failRate = Number(argv[i + 1]);
      i += 1;
    }
  }

  return flags;
}

function usage() {
  console.log('Usage: node producer.js <type> <payload-json> [--priority high|normal] [--delay ms] [--fail-rate 0.0-1.0]');
  console.log('Example: node producer.js send-email "{\"to\":\"dev@example.com\"}" --priority high --delay 5000');
}

async function main() {
  const [type, payloadText, ...rest] = process.argv.slice(2);

  if (!type || !payloadText) {
    usage();
    process.exit(1);
  }

  let payload;
  try {
    payload = JSON.parse(payloadText);
  } catch (err) {
    console.error('Payload must be valid JSON.');
    process.exit(1);
  }

  const flags = parseFlags(rest);
  if (typeof flags.failRate === 'number' && !Number.isNaN(flags.failRate)) {
    payload.failRate = flags.failRate;
  }

  const job = createJob({
    type,
    payload,
    priority: flags.priority,
  });

  const client = createRedisConnection('producer');
  await client.connect();

  if (flags.delayMs > 0) {
    await enqueueDelayedJob(client, job, flags.delayMs, flags.priority);
    console.log(`[producer] delayed job queued id=${job.id} type=${job.type} priority=${flags.priority} delayMs=${flags.delayMs}`);
  } else {
    await enqueueJob(client, job, flags.priority);
    console.log(`[producer] job queued id=${job.id} type=${job.type} priority=${flags.priority}`);
  }

  await client.quit();
}

main().catch((err) => {
  console.error('[producer] fatal error:', err);
  process.exit(1);
});
