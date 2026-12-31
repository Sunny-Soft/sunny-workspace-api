import { getRepository } from '@raymondfox/lite-orm';
import { BusinessHours } from '../entities';
import { getRedis } from '../infra/redis';

const CACHE_KEY = 'settings:business_hours';
const CACHE_TTL_SECONDS = 60;

interface CachedBusinessHours {
  timezone: string;
  days: Array<{ weekday: number; isOpen: boolean; start: string; end: string }>;
  holidays: string[];
}

let memoryCache: { data: CachedBusinessHours | null; expiresAt: number } | null = null;

async function loadBusinessHoursConfig(): Promise<CachedBusinessHours | null> {
  const now = Date.now();
  if (memoryCache && memoryCache.expiresAt > now) {
    return memoryCache.data;
  }

  const redis = getRedis();
  if (redis) {
    try {
      const raw = await redis.get(CACHE_KEY);
      if (raw) {
        const parsed = JSON.parse(raw) as CachedBusinessHours | null;
        memoryCache = { data: parsed, expiresAt: now + CACHE_TTL_SECONDS * 1000 };
        return parsed;
      }
    } catch {
      // fallback para Postgres
    }
  }

  const record = await getRepository(BusinessHours).findOne({ sort: { updatedAt: 'desc' } });
  const data: CachedBusinessHours | null = record
    ? {
        timezone: record.timezone || 'America/Sao_Paulo',
        days: Array.isArray(record.days) ? record.days : [],
        holidays: Array.isArray(record.holidays) ? record.holidays : [],
      }
    : null;

  memoryCache = { data, expiresAt: now + CACHE_TTL_SECONDS * 1000 };

  if (redis) {
    void redis.set(CACHE_KEY, JSON.stringify(data), 'EX', CACHE_TTL_SECONDS).catch(() => undefined);
  }

  return data;
}

export async function invalidateBusinessHoursCache(): Promise<void> {
  memoryCache = null;
  const redis = getRedis();
  if (redis) {
    await redis.del(CACHE_KEY).catch(() => undefined);
  }
}

export async function isWithinBusinessHours(date = new Date()): Promise<boolean> {
  const config = await loadBusinessHoursConfig();
  if (!config) return true;

  const tz = config.timezone || 'America/Sao_Paulo';
  const parts = new Intl.DateTimeFormat('en-CA', {
    timeZone: tz,
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    weekday: 'short',
    hour12: false,
  }).formatToParts(date);

  const getPart = (type: string) => parts.find((p) => p.type === type)?.value || '';
  const yyyy = getPart('year');
  const mm = getPart('month');
  const dd = getPart('day');
  const hhmm = `${getPart('hour')}:${getPart('minute')}`;
  const weekdayMap: Record<string, number> = {
    Sun: 0,
    Mon: 1,
    Tue: 2,
    Wed: 3,
    Thu: 4,
    Fri: 5,
    Sat: 6,
  };
  const weekday = weekdayMap[getPart('weekday')] ?? date.getDay();

  if (config.holidays.includes(`${mm}-${dd}`) || config.holidays.includes(`${yyyy}-${mm}-${dd}`)) {
    return false;
  }

  const dayRule = config.days.find((d) => d.weekday === weekday);
  if (!dayRule || !dayRule.isOpen) return false;
  return hhmm >= dayRule.start && hhmm <= dayRule.end;
}

export async function isOutsideBusinessHours(date = new Date()): Promise<boolean> {
  return !(await isWithinBusinessHours(date));
}
