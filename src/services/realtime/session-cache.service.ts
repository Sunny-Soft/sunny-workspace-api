import crypto from 'crypto';
import { getRepository } from '@raymondfox/lite-orm';
import { UserSession } from '../../entities';
import { getRedis } from '../../infra/redis';

const SESSION_CACHE_TTL_SECONDS = 300;

export interface CachedSessionRecord {
  id: string;
  userId: string;
  deviceInfo: string;
  sessionName: string;
  lastActivityMs: number;
}

function hashToken(token: string): string {
  return crypto.createHash('sha256').update(token).digest('hex');
}

function tokenKey(tokenHash: string): string {
  return `session:token:${tokenHash}`;
}

function sessionIdKey(sessionId: string): string {
  return `session:id:${sessionId}`;
}

export const sessionCacheService = {
  async resolveActiveSession(token: string, userId: string): Promise<CachedSessionRecord | null> {
    const tokenHash = hashToken(token);
    const redis = getRedis();

    if (redis) {
      try {
        const raw = await redis.get(tokenKey(tokenHash));
        if (raw) {
          const parsed = JSON.parse(raw) as CachedSessionRecord;
          if (parsed && parsed.id && parsed.userId === userId) {
            return parsed;
          }
        }
      } catch {
        // Fallback para PostgreSQL em caso de erro de leitura no Redis
      }
    }

    const session = await getRepository(UserSession).findOne({
      filters: { token, userId, revokedAt: null },
    });

    if (!session) return null;

    const record: CachedSessionRecord = {
      id: session.id,
      userId: session.userId,
      deviceInfo: session.deviceInfo || '',
      sessionName: session.sessionName || session.deviceInfo || '',
      lastActivityMs: session.lastActivity ? new Date(session.lastActivity).getTime() : Date.now(),
    };

    if (redis) {
      void this.cacheSession(token, record);
    }

    return record;
  },

  async cacheSession(token: string, record: CachedSessionRecord): Promise<void> {
    const redis = getRedis();
    if (!redis) return;
    const tokenHash = hashToken(token);
    try {
      const pipeline = redis.pipeline();
      pipeline.set(tokenKey(tokenHash), JSON.stringify(record), 'EX', SESSION_CACHE_TTL_SECONDS);
      pipeline.set(sessionIdKey(record.id), tokenHash, 'EX', SESSION_CACHE_TTL_SECONDS);
      await pipeline.exec();
    } catch {
      // Cache é best-effort
    }
  },

  async touchActivity(token: string, record: CachedSessionRecord, nowMs = Date.now()): Promise<void> {
    const updated: CachedSessionRecord = { ...record, lastActivityMs: nowMs };
    await this.cacheSession(token, updated);
  },

  async invalidateSession(sessionId: string, token?: string | null): Promise<void> {
    const redis = getRedis();
    if (!redis) return;
    try {
      let tokenHash = token ? hashToken(token) : null;
      if (!tokenHash) {
        tokenHash = await redis.get(sessionIdKey(sessionId));
      }
      const pipeline = redis.pipeline();
      pipeline.del(sessionIdKey(sessionId));
      if (tokenHash) {
        pipeline.del(tokenKey(tokenHash));
      }
      await pipeline.exec();
    } catch {
      // Ignora erro de invalidação se Redis estiver indisponível
    }
  },
};
