import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { Pool } from 'pg';
import { getPool } from '@raymondfox/lite-orm';
import { env } from '../config/env';
import { connectDatabase, disconnectDatabase, executeMigrations } from '../infra/database';
import { ensureStorageBucket, uploadObject } from '../infra/storage';
import logger from '../logger';
import { sanitizeFileName } from '../utils/media.util';

const log = logger.scope('LegacyStorageETL');

export type LegacyStorageDomain = 'avatars' | 'messages' | 'internal' | 'groups' | 'tasks';

export interface LegacyStorageMigrationOptions {
  storageDir: string;
  domains?: LegacyStorageDomain[];
  months?: string[];
  concurrency?: number;
  dryRun?: boolean;
  clearDeadAvatarUrls?: boolean;
}

export interface DomainMigrationStats {
  candidates: number;
  migrated: number;
  missingOnDisk: number;
  failed: number;
  clearedDeadUrls?: number;
}

export interface LegacyStorageMigrationSummary {
  avatars: DomainMigrationStats;
  messages: DomainMigrationStats;
  internal: DomainMigrationStats;
  groups: DomainMigrationStats;
  tasks: DomainMigrationStats;
  elapsedSeconds: number;
}

const ALL_DOMAINS: LegacyStorageDomain[] = ['avatars', 'messages', 'internal', 'groups', 'tasks'];

const MIME_BY_EXT: Record<string, string> = {
  '.jpg': 'image/jpeg',
  '.jpeg': 'image/jpeg',
  '.png': 'image/png',
  '.gif': 'image/gif',
  '.webp': 'image/webp',
  '.bmp': 'image/bmp',
  '.heic': 'image/heic',
  '.svg': 'image/svg+xml',
  '.pdf': 'application/pdf',
  '.mp4': 'video/mp4',
  '.3gp': 'video/3gpp',
  '.mov': 'video/quicktime',
  '.webm': 'video/webm',
  '.mp3': 'audio/mpeg',
  '.m4a': 'audio/mp4',
  '.aac': 'audio/aac',
  '.wav': 'audio/wav',
  '.ogg': 'audio/ogg',
  '.opus': 'audio/ogg',
  '.txt': 'text/plain',
  '.csv': 'text/csv',
  '.xml': 'application/xml',
  '.json': 'application/json',
  '.zip': 'application/zip',
  '.rar': 'application/vnd.rar',
  '.7z': 'application/x-7z-compressed',
  '.doc': 'application/msword',
  '.docx': 'application/vnd.openxmlformats-officedocument.wordprocessingml.document',
  '.xls': 'application/vnd.ms-excel',
  '.xlsx': 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
  '.ppt': 'application/vnd.ms-powerpoint',
  '.pptx': 'application/vnd.openxmlformats-officedocument.presentationml.presentation',
};

export function inferMimeTypeFromPath(filePathOrName: string): string {
  const ext = path.extname(filePathOrName || '').toLowerCase();
  return MIME_BY_EXT[ext] || 'application/octet-stream';
}

export function expandHomeDir(rawPath: string): string {
  const trimmed = rawPath.trim();
  if (trimmed === '~') return os.homedir();
  if (trimmed.startsWith('~/') || trimmed.startsWith('~\\')) {
    return path.join(os.homedir(), trimmed.slice(2));
  }
  return trimmed;
}

export function isLegacyDeadAvatarUrl(url?: string | null): boolean {
  const trimmed = (url || '').trim();
  if (!trimmed) return false;
  if (trimmed.startsWith('/api/clients/')) return false;
  if (
    /pps\.whatsapp\.net/i.test(trimmed) ||
    /\/public\/clients\/.+\/profile-picture/i.test(trimmed) ||
    /^https?:\/\//i.test(trimmed)
  ) {
    return true;
  }
  return false;
}

export function normalizeLegacyFilesLink(rawFileLink?: string | null): string | null {
  if (!rawFileLink || typeof rawFileLink !== 'string') return null;
  const trimmed = rawFileLink.trim();
  if (!trimmed || /^(data|blob):/i.test(trimmed)) return null;

  const stripQueryHash = (value: string) => value.split(/[?#]/)[0];

  const apiMarker = '/api/files/';
  const apiIndex = trimmed.indexOf(apiMarker);
  if (apiIndex >= 0) {
    return stripQueryHash(trimmed.slice(apiIndex + apiMarker.length));
  }

  const filesMarker = '/files/';
  const filesIndex = trimmed.indexOf(filesMarker);
  if (filesIndex >= 0 && (trimmed.startsWith('/files/') || /^https?:\/\//i.test(trimmed))) {
    return stripQueryHash(trimmed.slice(filesIndex + filesMarker.length));
  }

  if (trimmed.startsWith('api/files/')) {
    return stripQueryHash(trimmed.slice('api/files/'.length));
  }

  if (trimmed.startsWith('files/')) {
    return stripQueryHash(trimmed.slice('files/'.length));
  }

  return null;
}

function safeDecodeSegment(segment: string): string {
  try {
    return decodeURIComponent(segment);
  } catch {
    return segment;
  }
}

export interface ParsedMonthYear {
  year: number;
  month: number;
  label: string;
}

export function parseMonthYearFolder(folder?: string | null): ParsedMonthYear | null {
  if (!folder) return null;
  const match = /^(\d{2})-(\d{2})$/.exec(folder.trim());
  if (!match) return null;
  const month = Number(match[1]);
  const year = 2000 + Number(match[2]);
  if (month < 1 || month > 12) return null;
  return { year, month, label: `${match[1]}-${match[2]}` };
}

export function compareMonthYearDesc(a: string, b: string): number {
  const pa = parseMonthYearFolder(a);
  const pb = parseMonthYearFolder(b);
  if (pa && pb) {
    if (pb.year !== pa.year) return pb.year - pa.year;
    return pb.month - pa.month;
  }
  if (pa && !pb) return -1;
  if (!pa && pb) return 1;
  return b.localeCompare(a);
}

export interface ResolvedLegacyFile {
  absolutePath: string;
  monthYear: string;
  fileName: string;
  mimeType: string;
  relativeStoragePath: string;
}

export function resolveLegacyFileOnDisk(
  storageDir: string,
  rawFileLink?: string | null,
): ResolvedLegacyFile | null {
  const relativePath = normalizeLegacyFilesLink(rawFileLink);
  if (!relativePath) return null;

  const rawSegments = relativePath.split('/').filter((s) => s.length > 0);
  if (rawSegments.length < 4) return null;

  const rootResolved = path.resolve(storageDir);
  const rootPrefix = rootResolved.endsWith(path.sep) ? rootResolved : `${rootResolved}${path.sep}`;

  const tryCandidate = (segments: string[]): ResolvedLegacyFile | null => {
    const candidatePath = path.resolve(rootResolved, ...segments);
    if (!candidatePath.startsWith(rootPrefix)) {
      return null;
    }
    if (!fs.existsSync(candidatePath)) return null;
    const stat = fs.statSync(candidatePath);
    if (!stat.isFile()) return null;

    const monthYear = segments[0];
    const fileName = segments[segments.length - 1];
    return {
      absolutePath: candidatePath,
      monthYear,
      fileName,
      mimeType: inferMimeTypeFromPath(fileName),
      relativeStoragePath: segments.join('/'),
    };
  };

  const decodedSegments = rawSegments.map(safeDecodeSegment);
  return tryCandidate(decodedSegments) || tryCandidate(rawSegments);
}

export function extractMonthYearFromFileLink(rawFileLink?: string | null): string {
  const relativePath = normalizeLegacyFilesLink(rawFileLink);
  if (!relativePath) return 'outros';
  const firstSegment = safeDecodeSegment(relativePath.split('/').filter(Boolean)[0] || '');
  return parseMonthYearFolder(firstSegment)?.label || 'outros';
}

async function runWithConcurrency<T>(
  items: T[],
  concurrency: number,
  worker: (item: T) => Promise<void>,
): Promise<void> {
  if (items.length === 0) return;
  const limit = Math.max(1, Math.min(concurrency, items.length));
  let cursor = 0;

  const workers = Array.from({ length: limit }, async () => {
    while (true) {
      const idx = cursor++;
      if (idx >= items.length) break;
      await worker(items[idx]);
    }
  });

  await Promise.all(workers);
}

interface MediaWorkItem {
  domain: 'messages' | 'internal' | 'groups' | 'tasks';
  id: string;
  fileLink: string;
  fileName: string | null;
  mimeType: string | null;
  timestampMs: number;
  monthYear: string;
  // Campos específicos por domínio
  ticketId?: string | null;
  channelId?: string | null;
  chatId?: string | null;
  groupId?: string | null;
  taskId?: string | null;
}

function formatYearMonthForKey(timestampMs: number, monthYearFolder: string): string {
  const parsed = parseMonthYearFolder(monthYearFolder);
  if (parsed) {
    return `${parsed.year}-${String(parsed.month).padStart(2, '0')}`;
  }
  const dt = Number.isFinite(timestampMs) && timestampMs > 0 ? new Date(timestampMs) : new Date();
  return `${dt.getUTCFullYear()}-${String(dt.getUTCMonth() + 1).padStart(2, '0')}`;
}

export async function migrateLegacyStorage(
  pool: Pool,
  options: LegacyStorageMigrationOptions,
): Promise<LegacyStorageMigrationSummary> {
  const startedAt = Date.now();
  const storageDir = path.resolve(expandHomeDir(options.storageDir));
  const domains = new Set<LegacyStorageDomain>(
    options.domains && options.domains.length > 0 ? options.domains : ALL_DOMAINS,
  );
  const monthsFilter =
    options.months && options.months.length > 0
      ? new Set(options.months.map((m) => m.trim()))
      : null;
  const concurrency = Math.max(1, options.concurrency ?? 8);
  const dryRun = Boolean(options.dryRun);
  const clearDeadAvatarUrls = options.clearDeadAvatarUrls !== false;

  if (!fs.existsSync(storageDir) || !fs.statSync(storageDir).isDirectory()) {
    throw new Error(`Diretório de storage legado não encontrado: ${storageDir}`);
  }

  if (!dryRun) {
    if (!env.storage.enabled) {
      throw new Error('STORAGE_ENABLED=false. Habilite o S3/Object Storage antes de migrar arquivos.');
    }
    await ensureStorageBucket();
  }

  const summary: LegacyStorageMigrationSummary = {
    avatars: { candidates: 0, migrated: 0, missingOnDisk: 0, failed: 0, clearedDeadUrls: 0 },
    messages: { candidates: 0, migrated: 0, missingOnDisk: 0, failed: 0 },
    internal: { candidates: 0, migrated: 0, missingOnDisk: 0, failed: 0 },
    groups: { candidates: 0, migrated: 0, missingOnDisk: 0, failed: 0 },
    tasks: { candidates: 0, migrated: 0, missingOnDisk: 0, failed: 0 },
    elapsedSeconds: 0,
  };

  log.info(
    `Iniciando migração do storage legado (${storageDir}) | domínios=[${Array.from(domains).join(',')}] | concorrência=${concurrency}${dryRun ? ' | DRY-RUN' : ''}${monthsFilter ? ` | meses=[${Array.from(monthsFilter).join(',')}]` : ''}`,
  );

  // =========================================================================
  // ETAPA 1 — AVATARES DOS CLIENTES (avatars/<digitos>.jpg)
  // =========================================================================
  if (domains.has('avatars')) {
    const avatarsDir = path.join(storageDir, 'avatars');
    const avatarsDirExists = fs.existsSync(avatarsDir) && fs.statSync(avatarsDir).isDirectory();
    if (!avatarsDirExists) {
      log.warn(`Pasta de avatares não encontrada em ${avatarsDir}`);
    }

    const clientsRes = await pool.query<{
      id: string;
      phone: string | null;
      profile_pic_url: string | null;
    }>(
      `SELECT id, phone, profile_pic_url
       FROM clients
       WHERE avatar_storage_key IS NULL
         AND phone IS NOT NULL
         AND phone <> ''
       ORDER BY updated_at DESC`,
    );

    summary.avatars.candidates = clientsRes.rows.length;
    log.info(`[ETAPA 1 — avatars] ${clientsRes.rows.length} cliente(s) sem avatar_storage_key no PostgreSQL.`);

    const avatarExtensions = ['.jpg', '.jpeg', '.png', '.webp'];

    await runWithConcurrency(clientsRes.rows, concurrency, async (client) => {
      const digits = (client.phone || '').replace(/\D/g, '');
      let foundPath: string | null = null;
      if (avatarsDirExists && digits) {
        for (const ext of avatarExtensions) {
          const candidate = path.join(avatarsDir, `${digits}${ext}`);
          if (fs.existsSync(candidate) && fs.statSync(candidate).isFile()) {
            foundPath = candidate;
            break;
          }
        }
      }

      if (!foundPath) {
        summary.avatars.missingOnDisk += 1;
        if (clearDeadAvatarUrls && isLegacyDeadAvatarUrl(client.profile_pic_url)) {
          if (!dryRun) {
            await pool
              .query(
                `UPDATE clients SET profile_pic_url = '' WHERE id = $1::uuid AND avatar_storage_key IS NULL`,
                [client.id],
              )
              .catch(() => undefined);
          }
          summary.avatars.clearedDeadUrls = (summary.avatars.clearedDeadUrls || 0) + 1;
        }
        return;
      }

      try {
        const buffer = await fs.promises.readFile(foundPath);
        if (buffer.length === 0) {
          summary.avatars.missingOnDisk += 1;
          return;
        }

        const storageKey = `avatars/clients/${client.id}.jpg`;
        const contentType = inferMimeTypeFromPath(foundPath);

        if (!dryRun) {
          await uploadObject({
            key: storageKey,
            body: buffer,
            contentType,
          });
          await pool.query(
            `UPDATE clients
             SET avatar_storage_key = $2,
                 profile_pic_url = $3
             WHERE id = $1::uuid`,
            [client.id, storageKey, `/api/clients/${client.id}/avatar`],
          );
        }

        summary.avatars.migrated += 1;
      } catch (err: any) {
        summary.avatars.failed += 1;
        log.warn(`Falha ao migrar avatar do cliente ${client.id} (${client.phone}): ${err?.message || String(err)}`);
      }
    });

    log.success(
      `[ETAPA 1 — avatars] Concluído: ${summary.avatars.migrated} migrados | ${summary.avatars.missingOnDisk} sem arquivo no disco | ${summary.avatars.clearedDeadUrls || 0} URLs expiradas limpas | ${summary.avatars.failed} falhas.`,
    );
  }

  // =========================================================================
  // ETAPA 2 — MÍDIAS POR PASTA MM-YY (DA MAIS RECENTE PARA A MAIS ANTIGA)
  // =========================================================================
  const legacyLinkFilter = `(file_link ILIKE '%/api/files/%' OR file_link ILIKE '%/files/%' OR file_link ILIKE 'files/%' OR file_link ILIKE 'api/files/%')`;
  const workItems: MediaWorkItem[] = [];

  if (domains.has('messages')) {
    const res = await pool.query<{
      id: string;
      ticket_id: string;
      channel_id: string;
      file_link: string;
      file_name: string | null;
      mime_type: string | null;
      timestamp: Date | null;
    }>(
      `SELECT id, ticket_id, channel_id, file_link, file_name, mime_type, timestamp
       FROM messages
       WHERE media_storage_key IS NULL
         AND file_link IS NOT NULL
         AND ${legacyLinkFilter}
       ORDER BY timestamp DESC`,
    );
    summary.messages.candidates = res.rows.length;
    for (const r of res.rows) {
      workItems.push({
        domain: 'messages',
        id: r.id,
        ticketId: r.ticket_id,
        channelId: r.channel_id,
        fileLink: r.file_link,
        fileName: r.file_name,
        mimeType: r.mime_type,
        timestampMs: r.timestamp ? new Date(r.timestamp).getTime() : 0,
        monthYear: extractMonthYearFromFileLink(r.file_link),
      });
    }
  }

  if (domains.has('internal')) {
    const res = await pool.query<{
      id: string;
      chat_id: string;
      file_link: string;
      file_name: string | null;
      timestamp: Date | null;
    }>(
      `SELECT id, chat_id, file_link, file_name, timestamp
       FROM internal_messages
       WHERE media_storage_key IS NULL
         AND file_link IS NOT NULL
         AND ${legacyLinkFilter}
       ORDER BY timestamp DESC`,
    );
    summary.internal.candidates = res.rows.length;
    for (const r of res.rows) {
      workItems.push({
        domain: 'internal',
        id: r.id,
        chatId: r.chat_id,
        fileLink: r.file_link,
        fileName: r.file_name,
        mimeType: null,
        timestampMs: r.timestamp ? new Date(r.timestamp).getTime() : 0,
        monthYear: extractMonthYearFromFileLink(r.file_link),
      });
    }
  }

  if (domains.has('groups')) {
    const res = await pool.query<{
      id: string;
      group_id: string;
      channel_id: string;
      file_link: string;
      file_name: string | null;
      timestamp: Date | null;
    }>(
      `SELECT id, group_id, channel_id, file_link, file_name, timestamp
       FROM internal_group_messages
       WHERE media_storage_key IS NULL
         AND file_link IS NOT NULL
         AND ${legacyLinkFilter}
       ORDER BY timestamp DESC`,
    );
    summary.groups.candidates = res.rows.length;
    for (const r of res.rows) {
      workItems.push({
        domain: 'groups',
        id: r.id,
        groupId: r.group_id,
        channelId: r.channel_id,
        fileLink: r.file_link,
        fileName: r.file_name,
        mimeType: null,
        timestampMs: r.timestamp ? new Date(r.timestamp).getTime() : 0,
        monthYear: extractMonthYearFromFileLink(r.file_link),
      });
    }
  }

  if (domains.has('tasks')) {
    const res = await pool.query<{
      id: string;
      task_id: string;
      file_link: string;
      file_name: string | null;
      file_type: string | null;
      uploaded_at: Date | null;
    }>(
      `SELECT id, task_id, file_link, file_name, file_type, uploaded_at
       FROM task_attachments
       WHERE storage_key IS NULL
         AND file_link IS NOT NULL
         AND ${legacyLinkFilter}
       ORDER BY uploaded_at DESC`,
    );
    summary.tasks.candidates = res.rows.length;
    for (const r of res.rows) {
      workItems.push({
        domain: 'tasks',
        id: r.id,
        taskId: r.task_id,
        fileLink: r.file_link,
        fileName: r.file_name,
        mimeType: r.file_type,
        timestampMs: r.uploaded_at ? new Date(r.uploaded_at).getTime() : 0,
        monthYear: extractMonthYearFromFileLink(r.file_link),
      });
    }
  }

  // Agrupa por pasta MM-YY e ordena da mais recente para a mais antiga (ex.: 12-26, 11-26, 10-26...)
  const byMonth = new Map<string, MediaWorkItem[]>();
  for (const item of workItems) {
    if (monthsFilter && !monthsFilter.has(item.monthYear)) continue;
    const list = byMonth.get(item.monthYear);
    if (list) list.push(item);
    else byMonth.set(item.monthYear, [item]);
  }

  const orderedMonths = Array.from(byMonth.keys()).sort(compareMonthYearDesc);

  if (orderedMonths.length > 0) {
    log.info(
      `[ETAPA 2 — pastas MM-YY] ${workItems.length} mídia(s) pendente(s) em ${orderedMonths.length} pasta(s), ordem: ${orderedMonths.join(' -> ')}`,
    );
  } else {
    log.info('[ETAPA 2 — pastas MM-YY] Nenhuma mídia pendente encontrada para os filtros selecionados.');
  }

  for (const monthLabel of orderedMonths) {
    const items = byMonth.get(monthLabel)!;
    items.sort((a, b) => b.timestampMs - a.timestampMs);

    const monthStart = Date.now();
    let monthMigrated = 0;
    let monthMissing = 0;
    let monthFailed = 0;

    log.info(`[Pasta ${monthLabel}] Processando ${items.length} registro(s)...`);

    await runWithConcurrency(items, concurrency, async (item) => {
      const domainStats = summary[item.domain];
      const resolved = resolveLegacyFileOnDisk(storageDir, item.fileLink);

      if (!resolved) {
        domainStats.missingOnDisk += 1;
        monthMissing += 1;
        return;
      }

      try {
        const buffer = await fs.promises.readFile(resolved.absolutePath);
        if (buffer.length === 0) {
          domainStats.missingOnDisk += 1;
          monthMissing += 1;
          return;
        }

        const safeName = sanitizeFileName(item.fileName || resolved.fileName);
        const contentType =
          item.mimeType && item.mimeType.includes('/') ? item.mimeType : resolved.mimeType;

        if (item.domain === 'messages') {
          const ym = formatYearMonthForKey(item.timestampMs, resolved.monthYear);
          const channelId = item.channelId || '00000000-0000-4000-8000-000000000001';
          const ticketFolder = item.ticketId || 'unlinked';
          const storageKey = `media/${channelId}/${ym}/${ticketFolder}/${item.id}-${safeName}`;
          const newFileLink = `/api/messages/${item.id}/media`;

          if (!dryRun) {
            await uploadObject({ key: storageKey, body: buffer, contentType });
            await pool.query(
              `UPDATE messages
               SET media_storage_key = $2,
                   file_link = $3,
                   has_media = TRUE,
                   mime_type = COALESCE(NULLIF(mime_type, ''), $4),
                   file_size = $5,
                   file_name = COALESCE(NULLIF(file_name, ''), $6)
               WHERE id = $1::uuid`,
              [item.id, storageKey, newFileLink, contentType, buffer.length, safeName],
            );
          }
        } else if (item.domain === 'internal') {
          const storageKey = `internal-chat/${item.chatId}/${item.id}-${safeName}`;
          const newFileLink = `/api/internal-chat/messages/${item.id}/media`;

          if (!dryRun) {
            await uploadObject({ key: storageKey, body: buffer, contentType });
            await pool.query(
              `UPDATE internal_messages
               SET media_storage_key = $2,
                   file_link = $3,
                   file_name = COALESCE(NULLIF(file_name, ''), $4)
               WHERE id = $1::uuid`,
              [item.id, storageKey, newFileLink, safeName],
            );
          }
        } else if (item.domain === 'groups') {
          const storageKey = `internal-groups/${item.groupId}/${item.channelId}/${item.id}-${safeName}`;
          const newFileLink = `/api/internal-groups/messages/${item.id}/media`;

          if (!dryRun) {
            await uploadObject({ key: storageKey, body: buffer, contentType });
            await pool.query(
              `UPDATE internal_group_messages
               SET media_storage_key = $2,
                   file_link = $3,
                   file_name = COALESCE(NULLIF(file_name, ''), $4)
               WHERE id = $1::uuid`,
              [item.id, storageKey, newFileLink, safeName],
            );
          }
        } else if (item.domain === 'tasks') {
          const storageKey = `tasks/${item.taskId}/${item.id}-${safeName}`;
          const newFileLink = `/api/tasks/${item.taskId}/attachments/${item.id}/url`;

          if (!dryRun) {
            await uploadObject({ key: storageKey, body: buffer, contentType });
            await pool.query(
              `UPDATE task_attachments
               SET storage_key = $2,
                   file_link = $3,
                   file_type = CASE
                     WHEN file_type IS NULL OR file_type = '' OR position('/' in file_type) = 0 THEN $4
                     ELSE file_type
                   END
               WHERE id = $1::uuid`,
              [item.id, storageKey, newFileLink, contentType],
            );
          }
        }

        domainStats.migrated += 1;
        monthMigrated += 1;
      } catch (err: any) {
        domainStats.failed += 1;
        monthFailed += 1;
        log.warn(
          `[${monthLabel}] Falha ao migrar ${item.domain}/${item.id} (${item.fileLink}): ${err?.message || String(err)}`,
        );
      }
    });

    const monthSec = ((Date.now() - monthStart) / 1000).toFixed(1);
    log.success(
      `[Pasta ${monthLabel}] Concluída em ${monthSec}s: ${monthMigrated} migrados | ${monthMissing} ausentes no disco | ${monthFailed} falhas.`,
    );
  }

  summary.elapsedSeconds = Number(((Date.now() - startedAt) / 1000).toFixed(1));

  log.success(
    `Migração de storage legado finalizada em ${summary.elapsedSeconds}s${dryRun ? ' (DRY-RUN)' : ''}: ` +
      `avatars=${summary.avatars.migrated}/${summary.avatars.candidates} (ausentes=${summary.avatars.missingOnDisk}, limpas=${summary.avatars.clearedDeadUrls || 0}) | ` +
      `messages=${summary.messages.migrated}/${summary.messages.candidates} (ausentes=${summary.messages.missingOnDisk}) | ` +
      `internal=${summary.internal.migrated}/${summary.internal.candidates} (ausentes=${summary.internal.missingOnDisk}) | ` +
      `groups=${summary.groups.migrated}/${summary.groups.candidates} (ausentes=${summary.groups.missingOnDisk}) | ` +
      `tasks=${summary.tasks.migrated}/${summary.tasks.candidates} (ausentes=${summary.tasks.missingOnDisk})`,
  );

  return summary;
}

function parseCliArgs(): LegacyStorageMigrationOptions {
  const args = process.argv.slice(2);
  const getArgValue = (prefix: string): string | undefined => {
    const found = args.find((a) => a.startsWith(prefix));
    return found ? found.slice(prefix.length) : undefined;
  };

  const storageDir =
    getArgValue('--storage-dir=') ||
    process.env.LEGACY_STORAGE_DIR ||
    '/legacy-storage';

  const onlyRaw = getArgValue('--only=');
  const domains = onlyRaw
    ? (onlyRaw
        .split(',')
        .map((s) => s.trim().toLowerCase())
        .filter((s): s is LegacyStorageDomain =>
          ALL_DOMAINS.includes(s as LegacyStorageDomain),
        ))
    : undefined;

  const monthsRaw = getArgValue('--months=');
  const months = monthsRaw
    ? monthsRaw
        .split(',')
        .map((s) => s.trim())
        .filter(Boolean)
    : undefined;

  const concurrencyRaw = getArgValue('--concurrency=');
  const concurrency = concurrencyRaw ? Math.max(1, Number(concurrencyRaw) || 8) : 8;

  const dryRun = args.includes('--dry-run');
  const clearDeadAvatarUrls = !args.includes('--keep-dead-avatar-urls');

  return {
    storageDir,
    domains,
    months,
    concurrency,
    dryRun,
    clearDeadAvatarUrls,
  };
}

async function main() {
  const options = parseCliArgs();

  await connectDatabase();
  await executeMigrations();

  try {
    await migrateLegacyStorage(getPool(), options);
  } finally {
    await disconnectDatabase();
  }
}

if (require.main === module) {
  main().catch((error) => {
    log.fatal(`Falha na migração de storage legado: ${error?.message || String(error)}`, {
      stack: error?.stack,
    });
    process.exit(1);
  });
}
