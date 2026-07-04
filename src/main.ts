import 'dotenv/config';
import { Worker, Queue, Job } from 'bullmq';
import { WS_EVENTS } from '@tibia-platform/shared';

const redisUrl = process.env['REDIS_URL'] ?? 'redis://localhost:6379';
const apiUrl = process.env['API_URL'] ?? 'http://localhost:3001';
const botApiKey = process.env['BOT_API_KEY'] ?? 'dev-bot-api-key';
const concurrency = Number(process.env['WORKER_CONCURRENCY'] ?? 5);

const parsedRedis = new URL(redisUrl);
const connection = {
  host: parsedRedis.hostname,
  port: Number(parsedRedis.port || 6379),
  maxRetriesPerRequest: null as null,
};

async function apiRequest(path: string, method = 'POST'): Promise<unknown> {
  const response = await fetch(`${apiUrl}${path}`, {
    method,
    headers: {
      'Content-Type': 'application/json',
      'X-Api-Key': botApiKey,
    },
  });
  if (!response.ok) {
    throw new Error(`API request failed: ${response.status} ${response.statusText}`);
  }
  return response.json();
}

const expirationWorker = new Worker(
  'respawn-expiration',
  async (_job: Job) => {
    console.log('[respawn-expiration] Checking expired reservations...');
    const result = await apiRequest('/internal/respawns/expire');
    console.log('[respawn-expiration] Result:', result);
    return result;
  },
  { connection, concurrency: 1 },
);

const embedRefreshWorker = new Worker(
  'embed-refresh',
  async (job: Job<{ guildId: string }>) => {
    console.log(`[embed-refresh] Refreshing embed for guild ${job.data.guildId}`);
    return { guildId: job.data.guildId, event: WS_EVENTS.EMBED_REFRESH };
  },
  { connection, concurrency },
);

const tibiaSyncWorker = new Worker(
  'tibia-sync',
  async (_job: Job) => {
    console.log('[tibia-sync] Syncing characters...');
    const result = await apiRequest('/internal/tibia/sync-characters');
    console.log('[tibia-sync] Result:', result);
    return result;
  },
  { connection, concurrency: 1 },
);

async function setupSchedules(): Promise<void> {
  const expirationQueue = new Queue('respawn-expiration', { connection });
  const tibiaSyncQueue = new Queue('tibia-sync', { connection });

  await expirationQueue.add(
    'check-expired',
    {},
    {
      repeat: { every: 30_000 },
      removeOnComplete: true,
      removeOnFail: 100,
    },
  );

  await tibiaSyncQueue.add(
    'daily-sync',
    {},
    {
      repeat: { pattern: '0 6 * * *' },
      removeOnComplete: true,
      removeOnFail: 100,
    },
  );

  console.log('Scheduled jobs: respawn-expiration (30s), tibia-sync (daily 6:00)');
}

expirationWorker.on('failed', (job, err) => {
  console.error(`[respawn-expiration] Job ${job?.id} failed:`, err.message);
});

embedRefreshWorker.on('failed', (job, err) => {
  console.error(`[embed-refresh] Job ${job?.id} failed:`, err.message);
});

tibiaSyncWorker.on('failed', (job, err) => {
  console.error(`[tibia-sync] Job ${job?.id} failed:`, err.message);
});

setupSchedules().then(() => {
  console.log('Tibia Platform Worker started');
  console.log(`  Redis: ${redisUrl}`);
  console.log(`  API: ${apiUrl}`);
  console.log(`  Concurrency: ${concurrency}`);
});

process.on('SIGTERM', async () => {
  await expirationWorker.close();
  await embedRefreshWorker.close();
  await tibiaSyncWorker.close();
  process.exit(0);
});
