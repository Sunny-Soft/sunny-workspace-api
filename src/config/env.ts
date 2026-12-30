import dotenv from 'dotenv';

dotenv.config();

const parseBoolean = (value: string | undefined, fallback: boolean): boolean => {
  if (value === undefined || value === '') return fallback;
  return ['true', '1', 'yes', 'on'].includes(value.trim().toLowerCase());
};

const parseOptionalBoolean = (value: string | undefined): boolean | undefined => {
  if (value === undefined || value.trim() === '') return undefined;
  return ['true', '1', 'yes', 'on'].includes(value.trim().toLowerCase());
};

const parseNumber = (value: string | undefined, fallback: number): number => {
  if (!value) return fallback;
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : fallback;
};

const isProduction = process.env.NODE_ENV === 'production';

const resolveStorageEndpoint = (): string => {
  const raw = process.env.S3_ENDPOINT?.trim();
  if (raw) return raw;
  // Em produção, S3_ENDPOINT vazio permite usar o endpoint nativo do AWS S3 pela região.
  if (isProduction) return '';
  return process.env.S3_ENDPOINT === undefined ? 'http://localhost:9000' : '';
};

const resolvedStorageEndpoint = resolveStorageEndpoint();

const resolveForcePathStyle = (): boolean => {
  const explicit = parseOptionalBoolean(process.env.S3_FORCE_PATH_STYLE);
  if (explicit !== undefined) return explicit;
  // AWS S3 nativo usa virtual-hosted style (false); endpoints customizados S3-compatíveis usam path-style (true).
  if (!resolvedStorageEndpoint || /\.amazonaws\.com(\/|$)/i.test(resolvedStorageEndpoint)) {
    return false;
  }
  return true;
};

export const env = {
  nodeEnv: process.env.NODE_ENV || 'development',
  isProduction,
  port: parseNumber(process.env.PORT, 3031),
  apiUrl: process.env.API_URL || 'http://localhost:3031',
  corsOrigin: process.env.CORS_ORIGIN || '*',

  pg: {
    host: process.env.PGHOST || 'localhost',
    port: parseNumber(process.env.PGPORT, 5432),
    user: process.env.PGUSER || 'postgres',
    password: process.env.PGPASSWORD || '',
    database: process.env.PGDATABASE || 'sunny_workspace',
    ssl: parseBoolean(process.env.PGSSL, false),
    max: parseNumber(process.env.PG_POOL_MAX, 20),
    runMigrationsOnStartup: parseBoolean(process.env.RUN_MIGRATIONS_ON_STARTUP, true),
  },

  whatsapp: {
    autoConnectOnStartup: parseBoolean(process.env.WHATSAPP_AUTO_CONNECT, false),
    logLevel: process.env.BAILEYS_LOG_LEVEL || 'warn',
  },

  ticket: {
    reopenWindowMinutes: parseNumber(process.env.TICKET_REOPEN_WINDOW_MINUTES, 30),
    botMaxMessageAgeMinutes: parseNumber(process.env.BOT_MAX_MESSAGE_AGE_MINUTES, 15),
    maxInvalidOptionReplies: parseNumber(process.env.MAX_INVALID_OPTION_REPLIES, 3),
    maxEditWindowMinutes: parseNumber(process.env.MAX_EDIT_WINDOW_MINUTES, 10),
    maxLabelsPerTicket: parseNumber(process.env.MAX_LABELS_PER_TICKET, 5),
  },

  auth: {
    maxActiveSessions: parseNumber(process.env.AUTH_MAX_ACTIVE_SESSIONS, 5),
  },

  jwt: {
    secret: process.env.JWT_SECRET || 'sunny-workspace-dev-secret',
    expiresIn: process.env.JWT_EXPIRES_IN || '7d',
  },

  storage: {
    enabled: parseBoolean(process.env.STORAGE_ENABLED, true),
    endpoint: resolvedStorageEndpoint,
    region: process.env.S3_REGION || 'us-east-1',
    bucket: process.env.S3_BUCKET || 'sunny-workspace',
    accessKeyId: process.env.S3_ACCESS_KEY ?? (isProduction ? '' : 'rustfsadmin'),
    secretAccessKey: process.env.S3_SECRET_KEY ?? (isProduction ? '' : 'rustfsadmin'),
    forcePathStyle: resolveForcePathStyle(),
  },

  mongo: {
    uri: process.env.MONGO_URI || '',
  },

  redis: {
    enabled: parseBoolean(
      process.env.REDIS_ENABLED,
      Boolean((process.env.REDIS_URL || process.env.REDIS_HOST || '').trim()),
    ),
    url: (process.env.REDIS_URL || '').trim(),
    host: (process.env.REDIS_HOST || 'localhost').trim(),
    port: parseNumber(process.env.REDIS_PORT, 6379),
    password: (process.env.REDIS_PASSWORD || '').trim(),
    db: parseNumber(process.env.REDIS_DB, 1),
    keyPrefix: (process.env.REDIS_KEY_PREFIX || 'sunny:ws:').trim(),
  },

  notifier: {
    url: (process.env.NOTIFIER_URL || 'https://api.notifier.sunnysoft.com.br').trim().replace(/\/+$/, ''),
    secret: (process.env.NOTIFIER_SECRET || process.env.NOTIFIER_API_KEY || '').trim(),
    enabled: parseBoolean(
      process.env.NOTIFIER_ENABLED,
      Boolean((process.env.NOTIFIER_SECRET || process.env.NOTIFIER_API_KEY || '').trim()),
    ),
    origin: (process.env.NOTIFIER_ORIGIN || 'Sunny Workspace').trim(),
  },

  ai: {
    providerUrl: (
      process.env.AI_PROVIDER_URL ||
      process.env.OPENAI_BASE_URL ||
      'https://api.openai.com/v1'
    ).replace(/\/+$/, ''),
    apiKey: process.env.AI_API_KEY || process.env.OPENAI_API_KEY || '',
    model: process.env.AI_MODEL || process.env.OPENAI_MODEL || 'gpt-4o-mini',
    sttProviderUrl: (
      process.env.AI_STT_PROVIDER_URL ||
      process.env.GROQ_BASE_URL ||
      process.env.AI_PROVIDER_URL ||
      process.env.OPENAI_BASE_URL ||
      'https://api.openai.com/v1'
    ).replace(/\/+$/, ''),
    sttApiKey:
      process.env.AI_STT_API_KEY ||
      process.env.GROQ_API_KEY ||
      process.env.AI_API_KEY ||
      process.env.OPENAI_API_KEY ||
      '',
    sttModel:
      process.env.AI_STT_MODEL ||
      (process.env.GROQ_API_KEY || (process.env.AI_STT_PROVIDER_URL || '').includes('groq.com')
        ? 'whisper-large-v3-turbo'
        : 'whisper-1'),
  },
} as const;
