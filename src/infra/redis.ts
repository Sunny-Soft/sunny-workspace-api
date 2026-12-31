import Redis from 'ioredis';
import { env } from '../config/env';
import logger from '../logger';

const log = logger.scope('Redis');

let redisClient: Redis | null = null;
let ready = false;

function buildRedisInstance(): Redis {
  const commonOptions = {
    keyPrefix: env.redis.keyPrefix,
    maxRetriesPerRequest: 2,
    enableReadyCheck: true,
    lazyConnect: true,
    retryStrategy(times: number) {
      if (times > 10) return 30_000;
      return Math.min(times * 500, 5_000);
    },
  };

  if (env.redis.url) {
    return new Redis(env.redis.url, {
      ...commonOptions,
      db: env.redis.db,
      ...(env.redis.password ? { password: env.redis.password } : {}),
    });
  }

  return new Redis({
    ...commonOptions,
    host: env.redis.host,
    port: env.redis.port,
    db: env.redis.db,
    ...(env.redis.password ? { password: env.redis.password } : {}),
  });
}

export async function connectRedis(): Promise<Redis | null> {
  if (!env.redis.enabled) {
    log.info('Redis desabilitado via configuração (operando em modo fallback local).');
    return null;
  }

  if (redisClient) {
    return redisClient;
  }

  const client = buildRedisInstance();
  redisClient = client;

  client.on('ready', () => {
    ready = true;
    log.success(
      `Redis conectado (${env.redis.url ? 'REDIS_URL' : `${env.redis.host}:${env.redis.port}`}, db=${env.redis.db}, prefix=${env.redis.keyPrefix})`,
    );
  });

  client.on('error', (err) => {
    if (ready) {
      log.warn(`Erro na conexão Redis: ${err.message}`);
    }
    ready = false;
  });

  client.on('close', () => {
    ready = false;
  });

  try {
    await client.connect();
    await client.ping();
    ready = true;
    return client;
  } catch (err: any) {
    ready = false;
    log.warn(
      `Redis indisponível na inicialização (${env.redis.host}:${env.redis.port}): ${err?.message || String(err)}. API seguirá em modo fallback até reconectar.`,
    );
    return client;
  }
}

export function getRedis(): Redis | null {
  return ready ? redisClient : null;
}

export function isRedisReady(): boolean {
  return ready && Boolean(redisClient);
}

export async function disconnectRedis(): Promise<void> {
  if (!redisClient) return;
  const client = redisClient;
  redisClient = null;
  ready = false;
  try {
    await client.quit();
  } catch {
    client.disconnect();
  }
}

export async function acquireRedisLock(key: string, ttlSeconds: number): Promise<boolean> {
  const client = getRedis();
  if (!client) return true; // Em modo fallback single-instance permite seguir normalmente
  try {
    const res = await client.set(key, '1', 'EX', Math.max(1, Math.floor(ttlSeconds)), 'NX');
    return res === 'OK';
  } catch {
    return true;
  }
}

export async function getRedisHealthStatus() {
  if (!env.redis.enabled) {
    return {
      status: 'UP' as const,
      details: {
        enabled: false,
        mode: 'fallback-memory',
      },
    };
  }

  if (!redisClient) {
    return {
      status: 'DOWN' as const,
      details: {
        enabled: true,
        host: env.redis.host,
        port: env.redis.port,
        db: env.redis.db,
      },
    };
  }

  try {
    const pong = await redisClient.ping();
    return {
      status: pong === 'PONG' ? ('UP' as const) : ('DOWN' as const),
      details: {
        enabled: true,
        host: env.redis.host,
        port: env.redis.port,
        db: env.redis.db,
        keyPrefix: env.redis.keyPrefix,
      },
    };
  } catch (err: any) {
    return {
      status: 'DOWN' as const,
      details: {
        enabled: true,
        host: env.redis.host,
        port: env.redis.port,
        db: env.redis.db,
        error: err?.message || String(err),
      },
    };
  }
}
