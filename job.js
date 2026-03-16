const { randomUUID } = require('crypto');

function createJob({ type, payload, priority = 'normal' }) {
  return {
    id: randomUUID(),
    type,
    payload,
    priority,
    retryCount: 0,
    timestamp: new Date().toISOString(),
  };
}

function serializeJob(job) {
  return JSON.stringify(job);
}

function deserializeJob(jobString) {
  return JSON.parse(jobString);
}

module.exports = {
  createJob,
  serializeJob,
  deserializeJob,
};
