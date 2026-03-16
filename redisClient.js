const { createClient } = require('redis');

const REDIS_URL = process.env.REDIS_URL || 'redis://127.0.0.1:6379';

function createRedisConnection(clientName) {
  const client = createClient({
    url: REDIS_URL,
    socket: {
      reconnectStrategy(retries) {
        return Math.min(retries * 50, 500);
      },
    },
    name: clientName,
  });

  client.on('error', (err) => {
    console.error(`[redis:${clientName}]`, err.message);
  });

  return client;
}

module.exports = {
  REDIS_URL,
  createRedisConnection,
};
