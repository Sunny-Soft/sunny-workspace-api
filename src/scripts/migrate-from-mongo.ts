import { MongoClient } from 'mongodb';
import { getPool } from '@raymondfox/lite-orm';
import { env } from '../config/env';
import { connectDatabase, disconnectDatabase, executeMigrations } from '../infra/database';
import logger from '../logger';
import { syncCompaniesFromChamados } from '../services/chamados-companies.service';
import { migrateInternalChats } from './migrate-internal-chat';
import { isLegacyDeadAvatarUrl, migrateLegacyStorage } from './migrate-legacy-storage';

const log = logger.scope('MongoETL');

function stripInvalidPgChars(value: string): string {
  // PostgreSQL UTF-8 / JSONB rejeita bytes NUL (\u0000) e surrogate pairs soltos
  return value
    .replace(/\u0000/g, '')
    .replace(/[\uD800-\uDBFF](?![\uDC00-\uDFFF])|(?<![\uD800-\uDBFF])[\uDC00-\uDFFF]/g, '');
}

function sanitizeText(value: unknown, fallback = ''): string {
  if (value === null || value === undefined) return fallback;
  return stripInvalidPgChars(String(value));
}

function sanitizeJsonString(value: unknown): string | null {
  if (value === null || value === undefined) return null;
  try {
    return JSON.stringify(value)
      .replace(/\\u0000/gi, '')
      .replace(/\u0000/g, '')
      .replace(/\\u[dD][89aAbB][0-9a-fA-F]{2}(?!\\u[dD][c-fC-F][0-9a-fA-F]{2})/g, '')
      .replace(/(?<!\\u[dD][89aAbB][0-9a-fA-F]{2})\\u[dD][c-fC-F][0-9a-fA-F]{2}/g, '');
  } catch {
    return null;
  }
}

function normalizeString(value: unknown): string | null {
  if (value === null || value === undefined) return null;
  const trimmed = stripInvalidPgChars(String(value)).trim();
  return trimmed.length > 0 ? trimmed : null;
}

function normalizeDate(value: unknown, fallback: Date | null = null): Date | null {
  if (!value) return fallback;
  const parsed = value instanceof Date ? value : new Date(String(value));
  return Number.isNaN(parsed.getTime()) ? fallback : parsed;
}

function normalizeMessageDirection(value: unknown): string {
  const clean = (normalizeString(value) || 'inbound').toLowerCase();
  if (clean === 'received') return 'inbound';
  if (clean === 'sent') return 'outbound';
  return clean;
}

function normalizeTicketStatus(value: unknown): string {
  const clean = normalizeString(value);
  if (!clean) return 'Encerrado';
  const lower = clean.toLowerCase();
  if (lower === 'atendendo') return 'Atendendo';
  if (lower === 'aguardando') return 'Aguardando';
  if (lower === 'finalizado' || lower === 'encerrado') return 'Encerrado';
  return clean;
}

/**
 * Mapeia status legados de tarefas ('Hoje', 'Vencido', 'Agendado', 'Cancelado', 'Concluído')
 * para os status válidos após a migration 013 ('Novo', 'Ciência', 'Agendado', 'Cancelado', 'Concluído').
 */
function normalizeTaskStatus(
  rawStatus: unknown,
  scheduledDate: Date | null,
  hasAcknowledgments: boolean,
): 'Novo' | 'Ciência' | 'Agendado' | 'Cancelado' | 'Concluído' {
  const clean = normalizeString(rawStatus);
  if (clean === 'Concluído' || clean === 'Cancelado' || clean === 'Ciência' || clean === 'Agendado' || clean === 'Novo') {
    return clean;
  }
  if (clean === 'Vencido') {
    return scheduledDate ? 'Agendado' : hasAcknowledgments ? 'Ciência' : 'Novo';
  }
  if (clean === 'Hoje') {
    return hasAcknowledgments ? 'Ciência' : 'Novo';
  }
  return scheduledDate ? 'Agendado' : 'Novo';
}

function sleep(ms: number): Promise<void> {
  return ms > 0 ? new Promise((resolve) => setTimeout(resolve, ms)) : Promise.resolve();
}

function parseCliFlags() {
  const args = process.argv.slice(2);
  const onlyLive = args.includes('--only-live') || args.includes('--skip-closed');
  const onlyClosed = args.includes('--only-closed');
  const skipChamados = args.includes('--skip-chamados');
  const delayArg = args.find((a) => a.startsWith('--batch-delay='));
  const batchDelayMs = delayArg ? Math.max(0, Number(delayArg.split('=')[1]) || 0) : 25;
  const storageArg = args.find((a) => a.startsWith('--storage-dir='));
  const storageDir = storageArg
    ? storageArg.slice('--storage-dir='.length).trim()
    : (process.env.LEGACY_STORAGE_DIR || '').trim();
  return { onlyLive, onlyClosed, skipChamados, batchDelayMs, storageDir };
}

async function main() {
  const flags = parseCliFlags();

  if (!env.mongo.uri) {
    log.fatal('MONGO_URI não configurada no .env. Informe a URI do MongoDB legado para rodar a migração.');
    process.exit(1);
  }

  const totalStartedAt = Date.now();
  await connectDatabase();
  await executeMigrations();

  const pool = getPool();
  const mongoClient = new MongoClient(env.mongo.uri);
  await mongoClient.connect();
  const db = mongoClient.db();
  log.success(`Conectado ao MongoDB legado: ${db.databaseName}`);

  const userIdByMongoId = new Map<string, string>();
  const userIdByUsername = new Map<string, string>();
  const departmentIdByName = new Map<string, string>();
  const companyIdByCode = new Map<string, string>();
  const companyIdByName = new Map<string, string>();
  const clientIdByPhone = new Map<string, string>();
  const labelIdByName = new Map<string, string>();
  const labelIdByMongoId = new Map<string, string>();
  const ticketIdByCode = new Map<number, string>();
  const ticketIdByMongoId = new Map<string, string>();
  const pendingTaskTicketLinks: Array<{ pgTaskId: string; rawTicketRef: string }> = [];
  const legacyWhatsAppChannelId = '00000000-0000-4000-8000-000000000001';

  const resolveUserId = (ref: unknown): string | null => {
    const clean = normalizeString(ref);
    if (!clean) return null;
    return userIdByMongoId.get(clean) ?? userIdByUsername.get(clean.toLowerCase()) ?? null;
  };

  const ensureCompany = async (
    code: string | null,
    name: string | null,
    address: string | null = null,
    legacyId: string | null = null,
  ): Promise<string | null> => {
    if (code && companyIdByCode.has(code)) return companyIdByCode.get(code)!;
    const resolvedName = name || (code ? `Empresa ${code}` : null);
    if (!resolvedName) return null;
    if (!code && companyIdByName.has(resolvedName.toLowerCase())) {
      return companyIdByName.get(resolvedName.toLowerCase())!;
    }

    const res = await pool.query(
      code
        ? `
          INSERT INTO companies (legacy_mongo_id, code, name, address)
          VALUES ($1, $2, $3, $4)
          ON CONFLICT (code) DO UPDATE SET
            name = COALESCE(NULLIF(EXCLUDED.name, ''), companies.name),
            address = COALESCE(EXCLUDED.address, companies.address)
          RETURNING id
        `
        : `
          INSERT INTO companies (legacy_mongo_id, name, address)
          VALUES ($1, $2, $3)
          ON CONFLICT (legacy_mongo_id) DO UPDATE SET name = EXCLUDED.name
          RETURNING id
        `,
      code ? [legacyId, code, resolvedName, address] : [legacyId, resolvedName, address],
    );

    const id = res.rows[0].id as string;
    if (code) companyIdByCode.set(code, id);
    companyIdByName.set(resolvedName.toLowerCase(), id);
    return id;
  };

  const hydrateMapsFromPg = async () => {
    const [deptRows, userRows, compRows, clientRows, labelRows] = await Promise.all([
      pool.query<{ id: string; name: string; slug: string }>(`SELECT id, name, slug FROM departments`),
      pool.query<{ id: string; username: string; legacy_mongo_id: string | null }>(
        `SELECT id, username, legacy_mongo_id FROM users`,
      ),
      pool.query<{ id: string; code: string | null; name: string }>(
        `SELECT id, code, name FROM companies`,
      ),
      pool.query<{ id: string; phone: string | null }>(
        `SELECT id, phone FROM clients WHERE phone IS NOT NULL`,
      ),
      pool.query<{ id: string; name: string; legacy_mongo_id: string | null }>(
        `SELECT id, name, legacy_mongo_id FROM labels`,
      ),
    ]);

    for (const row of deptRows.rows) {
      departmentIdByName.set(String(row.name).toLowerCase(), row.id);
      departmentIdByName.set(String(row.slug).toLowerCase(), row.id);
    }
    for (const row of userRows.rows) {
      userIdByUsername.set(row.username.toLowerCase(), row.id);
      if (row.legacy_mongo_id) userIdByMongoId.set(row.legacy_mongo_id, row.id);
    }
    for (const row of compRows.rows) {
      if (row.code) companyIdByCode.set(row.code, row.id);
      if (row.name) companyIdByName.set(row.name.toLowerCase(), row.id);
    }
    for (const row of clientRows.rows) {
      if (row.phone) clientIdByPhone.set(row.phone, row.id);
    }
    for (const row of labelRows.rows) {
      labelIdByName.set(row.name.toLowerCase(), row.id);
      if (row.legacy_mongo_id) labelIdByMongoId.set(row.legacy_mongo_id, row.id);
    }
  };

  const syncMultichannelBackfill = async () => {
    await pool.query(
      `
      INSERT INTO client_identities (client_id, channel_id, identity_type, external_id)
      SELECT c.id, $1::uuid, 'whatsapp_phone', c.phone
      FROM clients c
      WHERE c.phone IS NOT NULL AND c.phone <> ''
      ON CONFLICT (channel_id, identity_type, external_id) DO NOTHING
      `,
      [legacyWhatsAppChannelId],
    );
    await pool.query(
      `
      INSERT INTO client_identities (client_id, channel_id, identity_type, external_id)
      SELECT c.id, $1::uuid, 'whatsapp_lid', c.lid
      FROM clients c
      WHERE c.lid IS NOT NULL AND c.lid <> ''
      ON CONFLICT (channel_id, identity_type, external_id) DO NOTHING
      `,
      [legacyWhatsAppChannelId],
    );
    await pool.query(
      `UPDATE tickets SET contact_identifier = phone_number WHERE contact_identifier IS NULL AND phone_number IS NOT NULL`,
    );
    await pool.query(
      `UPDATE messages SET provider_message_id = wa_message_id WHERE provider_message_id IS NULL AND wa_message_id IS NOT NULL`,
    );
    await pool.query(
      `UPDATE messages SET reply_to_provider_message_id = reply_to_wa_message_id WHERE reply_to_provider_message_id IS NULL AND reply_to_wa_message_id IS NOT NULL`,
    );
  };

  const resolveMessageReplies = async (): Promise<number> => {
    const replyRes = await pool.query(
      `
      UPDATE messages m
      SET reply_to_message_id = target.id
      FROM messages target
      WHERE m.reply_to_message_id IS NULL
        AND m.reply_to_wa_message_id IS NOT NULL
        AND target.wa_message_id = m.reply_to_wa_message_id
      `,
    );
    return replyRes.rowCount ?? 0;
  };

  /**
   * Avança preventivamente a sequence tickets.code para acima do maior código do MongoDB
   * ANTES de liberar o uso da equipe, evitando colisão de código entre novos tickets criados
   * durante o expediente e tickets encerrados migrados na Fase 2.
   */
  const advanceTicketCodeSequence = async () => {
    let maxMongoCode = 0;

    try {
      const counters = await db.collection('counters').find().toArray();
      for (const c of counters) {
        const val = Number(c?.value);
        if (Number.isFinite(val) && val > maxMongoCode) {
          maxMongoCode = Math.floor(val);
        }
      }
    } catch {
      // Coleção counters pode não existir
    }

    try {
      const latestTickets = await db
        .collection('tickets')
        .find({}, { projection: { ticketId: 1 } })
        .sort({ _id: -1 })
        .limit(50)
        .toArray();
      for (const tk of latestTickets) {
        const m = normalizeString(tk.ticketId)?.match(/\d+/);
        const val = m ? Number(m[0]) : 0;
        if (Number.isFinite(val) && val > maxMongoCode) {
          maxMongoCode = Math.floor(val);
        }
      }
    } catch {
      // Ignora erro ao amostrar códigos
    }

    const pgMaxRes = await pool.query<{ maxCode: string }>(
      `SELECT COALESCE(MAX(code), 0)::text AS "maxCode" FROM tickets`,
    );
    const maxPgCode = Number(pgMaxRes.rows[0]?.maxCode || 0);
    const safeNext = Math.max(maxMongoCode, maxPgCode, 1);

    await pool.query(
      `SELECT setval(pg_get_serial_sequence('tickets', 'code'), $1::bigint, true)`,
      [safeNext],
    );
    log.info(`Sequência tickets.code sincronizada com segurança em ${safeNext} (Mongo: ${maxMongoCode}, PG: ${maxPgCode}).`);
  };

  try {
    // 0. Garante canal WhatsApp legado e carrega mapas atuais do PG
    await pool.query(
      `INSERT INTO channels (id, key, name, type) VALUES ($1, 'legacy-whatsapp', 'WhatsApp (legado)', 'whatsapp') ON CONFLICT (key) DO NOTHING`,
      [legacyWhatsAppChannelId],
    );
    await pool.query(
      `UPDATE raw_messages SET channel_id = $1 WHERE channel_id IS NULL`,
      [legacyWhatsAppChannelId],
    );
    await hydrateMapsFromPg();

    // =========================================================================
    // Helpers de migração de tickets e mensagens (compartilhados entre Fase 1 e Fase 2)
    // =========================================================================
    const existingTicketsRes = await pool.query<{
      id: string;
      legacy_mongo_id: string;
      code: number;
      status: string;
    }>(`SELECT id, legacy_mongo_id, code, status FROM tickets WHERE legacy_mongo_id IS NOT NULL`);

    const existingClosedTicketIds = new Set<string>();
    for (const row of existingTicketsRes.rows) {
      ticketIdByMongoId.set(row.legacy_mongo_id, row.id);
      if (Number.isFinite(Number(row.code))) {
        ticketIdByCode.set(Number(row.code), row.id);
      }
      if (row.status !== 'Atendendo' && row.status !== 'Aguardando') {
        existingClosedTicketIds.add(row.legacy_mongo_id);
      }
    }

    const MSG_BATCH_SIZE = 200;
    const MSG_COLS = 39;

    const insertMessagesBatch = async (
      pgTicketId: string,
      clientId: string,
      msgs: any[],
    ): Promise<number> => {
      if (msgs.length === 0) return 0;

      let insertedInTicket = 0;
      for (let i = 0; i < msgs.length; i += MSG_BATCH_SIZE) {
        const chunk = msgs.slice(i, i + MSG_BATCH_SIZE);
        const values: unknown[] = [];
        const placeholders: string[] = [];

        for (let idx = 0; idx < chunk.length; idx++) {
          const m = chunk[idx];
          const offset = idx * MSG_COLS;
          const rowPlaceholders: string[] = [];
          for (let c = 1; c <= MSG_COLS; c++) {
            rowPlaceholders.push(`$${offset + c}`);
          }
          placeholders.push(`(${rowPlaceholders.join(', ')})`);

          values.push(
            m._id ? String(m._id) : null,
            pgTicketId,
            clientId,
            legacyWhatsAppChannelId,
            normalizeString(m.messageId),
            normalizeString(m.tempMessageId),
            sanitizeText(m.message, ''),
            normalizeString(m.type) || 'text',
            normalizeMessageDirection(m.direction),
            normalizeDate(m.timestamp, new Date()),
            normalizeString(m.status),
            Boolean(m.delivered),
            Boolean(m.read),
            normalizeString(m.replyToMessageId),
            Boolean(m.isForwarded),
            Boolean(m.edited),
            normalizeDate(m.editedAt, null),
            Boolean(m.deleted),
            Boolean(m.hasMedia || m.fileLink),
            normalizeString(m.fileLink),
            normalizeString(m.fileName),
            Number.isFinite(Number(m.width)) ? Number(m.width) : null,
            Number.isFinite(Number(m.height)) ? Number(m.height) : null,
            normalizeString(m.notes),
            normalizeString(m.transferredFrom),
            normalizeString(m.transferredTo),
            normalizeString(m.targetUser),
            sanitizeJsonString(m.vcard),
            sanitizeJsonString(m.externalAdReply),
            sanitizeJsonString(m.interactiveData),
            normalizeString(m.botMessageKey),
            normalizeString(m.transcription),
            Boolean(m.transcriptionLoading),
            normalizeString(m.imageAnalysis),
            Boolean(m.imageAnalysisLoading),
            normalizeString(m.pdfText),
            Boolean(m.pdfTextLoading),
            normalizeString(m.pdfSummary),
            Boolean(m.pdfSummaryLoading),
          );
        }

        await pool.query(
          `
          INSERT INTO messages (
            legacy_mongo_id, ticket_id, client_id, channel_id, wa_message_id, temp_message_id,
            body, type, direction, timestamp, status, delivered, read,
            reply_to_wa_message_id, is_forwarded, edited, edited_at, deleted,
            has_media, file_link, file_name, width, height,
            notes, transferred_from, transferred_to, target_user,
            vcard, external_ad_reply, interactive_data, bot_message_key,
            transcription, transcription_loading, image_analysis, image_analysis_loading,
            pdf_text, pdf_text_loading, pdf_summary, pdf_summary_loading
          ) VALUES ${placeholders.join(', ')}
          ON CONFLICT DO NOTHING
          `,
          values,
        );

        insertedInTicket += chunk.length;
      }

      return insertedInTicket;
    };

    const migrateTicketDoc = async (
      t: any,
    ): Promise<{ migrated: boolean; skipped: boolean; messages: number }> => {
      const legacyId = String(t._id);
      const normalizedStatus = normalizeTicketStatus(t.status);
      const isActiveStatus = normalizedStatus === 'Atendendo' || normalizedStatus === 'Aguardando';

      if (!isActiveStatus && existingClosedTicketIds.has(legacyId)) {
        return { migrated: false, skipped: true, messages: 0 };
      }

      const phone = normalizeString(t.phoneNumber);
      if (!phone) return { migrated: false, skipped: true, messages: 0 };

      const rawTicketCode = normalizeString(t.ticketId);
      const numericCodeMatch = rawTicketCode?.match(/\d+/);
      const parsedTicketCode = numericCodeMatch ? Number(numericCodeMatch[0]) : null;

      let clientId = clientIdByPhone.get(phone);
      if (!clientId) {
        const cRes = await pool.query(
          `INSERT INTO clients (phone, name, pushname, profile_pic_url) VALUES ($1, '', '', '') ON CONFLICT (phone) DO UPDATE SET phone = EXCLUDED.phone RETURNING id`,
          [phone],
        );
        clientId = cRes.rows[0].id as string;
        clientIdByPhone.set(phone, clientId);
      }

      const companyCode = normalizeString(t.company);
      const companyId = companyCode ? await ensureCompany(companyCode, null) : null;
      const dept = normalizeString(t.department) || 'Suporte';
      const deptId = departmentIdByName.get(dept.toLowerCase()) || null;
      const acceptedByName = normalizeString(t.acceptedBy);
      const acceptedById = acceptedByName ? userIdByUsername.get(acceptedByName.toLowerCase()) || null : null;
      const closedByName = normalizeString(t.closedBy);
      const closedById = closedByName ? userIdByUsername.get(closedByName.toLowerCase()) || null : null;

      const buildParams = (withCode: boolean, statusToUse: string) => {
        const base = [
          legacyId,
          ...(withCode ? [parsedTicketCode] : []),
          clientId,
          legacyWhatsAppChannelId,
          companyId,
          phone,
          deptId,
          dept,
          statusToUse,
          Number(t.unreadCount) || 0,
          acceptedById,
          acceptedByName,
          closedById,
          closedByName,
          normalizeDate(t.openedAt, normalizeDate(t.updatedAt, new Date())),
          normalizeDate(t.closedAt, null),
          normalizeString(t.closeReason),
          normalizeString(t.closeActivity),
          ['resolvido', 'nao_resolvido', 'em_andamento'].includes(t.resolutionStatus) ? t.resolutionStatus : null,
          normalizeString(t.aiExplanation),
          Boolean(t.isHibernated),
          Array.isArray(t.notifiedLevels) ? t.notifiedLevels.map(Number).filter(Number.isFinite) : [],
          Number(t.invalidOptionCount) || 0,
          normalizeDate(t.awayNotifiedAt, null),
          normalizeDate(t.unassignedDepartmentNotifiedAt, null),
          normalizeDate(t.waitingDepartmentNotifiedAt, null),
          normalizeDate(t.updatedAt, new Date()),
        ];
        return base;
      };

      const insertTicketQuery = (withCode: boolean, statusToUse: string) =>
        pool.query<{ id: string; code: number }>(
          withCode
            ? `
              INSERT INTO tickets (
                legacy_mongo_id, code, client_id, channel_id, company_id, phone_number,
                department_id, department, status, unread_count,
                accepted_by_id, accepted_by_name, closed_by_id, closed_by_name,
                opened_at, closed_at, close_reason, close_activity,
                resolution_status, obs, is_hibernated,
                notified_levels, invalid_option_count,
                away_notified_at, unassigned_department_notified_at, waiting_department_notified_at,
                updated_at
              ) VALUES (
                $1, $2, $3, $4, $5, $6,
                $7, $8, $9, $10,
                $11, $12, $13, $14,
                $15, $16, $17, $18,
                $19, $20, $21,
                $22, $23,
                $24, $25, $26,
                $27
              )
              ON CONFLICT (legacy_mongo_id) DO UPDATE SET
                status = EXCLUDED.status,
                department_id = COALESCE(EXCLUDED.department_id, tickets.department_id),
                department = EXCLUDED.department,
                accepted_by_id = COALESCE(EXCLUDED.accepted_by_id, tickets.accepted_by_id),
                accepted_by_name = COALESCE(EXCLUDED.accepted_by_name, tickets.accepted_by_name),
                company_id = COALESCE(EXCLUDED.company_id, tickets.company_id),
                closed_at = COALESCE(EXCLUDED.closed_at, tickets.closed_at),
                updated_at = GREATEST(tickets.updated_at, EXCLUDED.updated_at)
              RETURNING id, code
            `
            : `
              INSERT INTO tickets (
                legacy_mongo_id, client_id, channel_id, company_id, phone_number,
                department_id, department, status, unread_count,
                accepted_by_id, accepted_by_name, closed_by_id, closed_by_name,
                opened_at, closed_at, close_reason, close_activity,
                resolution_status, obs, is_hibernated,
                notified_levels, invalid_option_count,
                away_notified_at, unassigned_department_notified_at, waiting_department_notified_at,
                updated_at
              ) VALUES (
                $1, $2, $3, $4, $5,
                $6, $7, $8, $9,
                $10, $11, $12, $13,
                $14, $15, $16, $17,
                $18, $19, $20,
                $21, $22,
                $23, $24, $25,
                $26
              )
              ON CONFLICT (legacy_mongo_id) DO UPDATE SET
                status = EXCLUDED.status,
                department_id = COALESCE(EXCLUDED.department_id, tickets.department_id),
                department = EXCLUDED.department,
                accepted_by_id = COALESCE(EXCLUDED.accepted_by_id, tickets.accepted_by_id),
                accepted_by_name = COALESCE(EXCLUDED.accepted_by_name, tickets.accepted_by_name),
                company_id = COALESCE(EXCLUDED.company_id, tickets.company_id),
                closed_at = COALESCE(EXCLUDED.closed_at, tickets.closed_at),
                updated_at = GREATEST(tickets.updated_at, EXCLUDED.updated_at)
              RETURNING id, code
            `,
          buildParams(withCode, statusToUse),
        );

      let tRes;
      try {
        tRes = await insertTicketQuery(parsedTicketCode !== null, normalizedStatus);
      } catch (err: any) {
        if (err?.code === '23505') {
          const constraint = String(err?.constraint || '');
          // Conflito de 2 tickets ativos para o mesmo cliente -> arquiva o mais antigo como Encerrado
          if (constraint.includes('uq_tickets_open_per_client') && isActiveStatus) {
            log.warn(
              `Cliente ${phone} já possui ticket ativo no PG; migrando ticket legado ${legacyId} (#${parsedTicketCode ?? '?'}) como Encerrado.`,
            );
            try {
              tRes = await insertTicketQuery(parsedTicketCode !== null, 'Encerrado');
            } catch (innerErr: any) {
              if (innerErr?.code === '23505') {
                tRes = await insertTicketQuery(false, 'Encerrado');
              } else {
                throw innerErr;
              }
            }
          } else if (constraint.includes('code') && parsedTicketCode !== null) {
            // Conflito de code duplicado no Mongo -> gera próximo código pela sequence
            log.warn(
              `Código #${parsedTicketCode} já utilizado; migrando ticket legado ${legacyId} com novo código sequencial.`,
            );
            tRes = await insertTicketQuery(false, normalizedStatus);
          } else {
            throw err;
          }
        } else {
          throw err;
        }
      }

      const pgTicketId = tRes.rows[0].id;
      ticketIdByCode.set(Number(tRes.rows[0].code), pgTicketId);
      if (parsedTicketCode !== null) ticketIdByCode.set(parsedTicketCode, pgTicketId);
      ticketIdByMongoId.set(legacyId, pgTicketId);

      // Etiquetas do ticket (no Mongo legado, ticket.labels pode guardar ObjectId ou nome)
      for (const labelRef of Array.isArray(t.labels) ? t.labels : []) {
        const cleanLabel = normalizeString(labelRef);
        if (!cleanLabel) continue;
        let labelId =
          labelIdByMongoId.get(cleanLabel) ?? labelIdByName.get(cleanLabel.toLowerCase());
        if (!labelId) {
          if (/^[a-f0-9]{24}$/i.test(cleanLabel)) continue;
          const lRes = await pool.query(
            `INSERT INTO labels (name) VALUES ($1) ON CONFLICT (name) DO UPDATE SET name = EXCLUDED.name RETURNING id`,
            [cleanLabel],
          );
          labelId = lRes.rows[0].id as string;
          labelIdByName.set(cleanLabel.toLowerCase(), labelId);
        }
        await pool.query(
          `INSERT INTO ticket_labels (ticket_id, label_id) VALUES ($1, $2) ON CONFLICT DO NOTHING`,
          [pgTicketId, labelId],
        );
      }

      // Mensagens embutidas -> tabela independente messages (em lote)
      const msgs = Array.isArray(t.messages) ? t.messages : [];
      const insertedMsgs = await insertMessagesBatch(pgTicketId, clientId, msgs);
      return { migrated: true, skipped: false, messages: insertedMsgs };
    };

    // =========================================================================
    // FASE 1 — DADOS OPERACIONAIS (rápida — libera o uso imediato pela equipe!)
    // =========================================================================
    if (!flags.onlyClosed) {
      log.info('======================================================================');
      log.info('FASE 1/2 — Migrando dados operacionais (usuários, empresas, configs, ativos, tarefas e chat interno)...');
      log.info('======================================================================');

      // 1.1 Usuários + TODAS as configurações + Sessões + Push Tokens + WebPush
      const mongoUsers = await db.collection('users').find().toArray();
      log.info(`[1/9] Migrando ${mongoUsers.length} usuários e suas configurações...`);
      for (const u of mongoUsers) {
        const legacyId = String(u._id);
        const dept = normalizeString(u.department) || 'user';
        const deptId = departmentIdByName.get(dept.toLowerCase()) || null;

        const res = await pool.query(
          `
          INSERT INTO users (
            legacy_mongo_id, username, email, password_hash, department_id, department,
            signature_enabled, whatsapp_enabled, phone_number,
            notify_on_duty, notify_on_business_hours,
            web_push_notify_on_duty, web_push_notify_on_business_hours,
            notify_client_messages, is_online, user_status, last_seen,
            is_reset, is_active, is_email_allowed, created_by, created_at, updated_at
          ) VALUES (
            $1, $2, $3, $4, $5, $6,
            $7, $8, $9,
            $10, $11,
            $12, $13,
            $14, $15, $16, $17,
            $18, $19, $20, $21, $22, $23
          )
          ON CONFLICT (username) DO UPDATE SET
            legacy_mongo_id = COALESCE(users.legacy_mongo_id, EXCLUDED.legacy_mongo_id),
            email = COALESCE(EXCLUDED.email, users.email),
            password_hash = COALESCE(NULLIF(users.password_hash, ''), EXCLUDED.password_hash),
            department = EXCLUDED.department,
            department_id = COALESCE(EXCLUDED.department_id, users.department_id),
            signature_enabled = EXCLUDED.signature_enabled,
            whatsapp_enabled = EXCLUDED.whatsapp_enabled,
            phone_number = COALESCE(NULLIF(EXCLUDED.phone_number, ''), users.phone_number),
            notify_on_duty = EXCLUDED.notify_on_duty,
            notify_on_business_hours = EXCLUDED.notify_on_business_hours,
            web_push_notify_on_duty = EXCLUDED.web_push_notify_on_duty,
            web_push_notify_on_business_hours = EXCLUDED.web_push_notify_on_business_hours,
            notify_client_messages = EXCLUDED.notify_client_messages,
            is_reset = EXCLUDED.is_reset,
            is_active = EXCLUDED.is_active,
            is_email_allowed = EXCLUDED.is_email_allowed
          RETURNING id
          `,
          [
            legacyId,
            sanitizeText(u.username, ''),
            normalizeString(u.email)?.toLowerCase() || null,
            sanitizeText(u.password, ''),
            deptId,
            dept,
            Boolean(u.signatureEnabled),
            Boolean(u.whatsappEnabled),
            u.phoneNumber || '',
            Boolean(u.notifyOnDuty),
            Boolean(u.notifyOnBusinessHours),
            u.webPushNotifyOnDuty ?? true,
            u.webPushNotifyOnBusinessHours ?? true,
            Boolean(u.notifyClientMessages),
            Boolean(u.isOnline),
            ['online', 'away', 'offline'].includes(u.userStatus) ? u.userStatus : 'offline',
            normalizeDate(u.lastSeen, new Date()),
            Boolean(u.isReset),
            u.isActive ?? true,
            u.isEmailAllowed ?? true,
            u.createdBy || 'system',
            normalizeDate(u.createdAt, new Date()),
            normalizeDate(u.updatedAt, new Date()),
          ],
        );

        const pgUserId = res.rows[0].id as string;
        userIdByMongoId.set(legacyId, pgUserId);
        userIdByUsername.set(String(u.username).toLowerCase(), pgUserId);

        for (const s of Array.isArray(u.activeSessions) ? u.activeSessions : []) {
          if (!s?.token) continue;
          await pool.query(
            `
            INSERT INTO user_sessions (user_id, token, device_info, ip_address, user_agent, session_name, login_time, last_activity)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
            ON CONFLICT (token) DO NOTHING
            `,
            [
              pgUserId,
              s.token,
              s.deviceInfo || '',
              s.ipAddress || '',
              s.userAgent || '',
              s.sessionName || '',
              normalizeDate(s.loginTime, new Date()),
              normalizeDate(s.lastActivity, new Date()),
            ],
          );
        }

        for (const token of Array.isArray(u.pushTokens) ? u.pushTokens : []) {
          if (!token) continue;
          await pool.query(
            `INSERT INTO user_push_tokens (user_id, token) VALUES ($1, $2) ON CONFLICT (user_id, token) DO NOTHING`,
            [pgUserId, String(token)],
          );
        }

        for (const sub of Array.isArray(u.webPushSubscriptions) ? u.webPushSubscriptions : []) {
          if (!sub?.endpoint || !sub?.keys?.p256dh || !sub?.keys?.auth) continue;
          await pool.query(
            `
            INSERT INTO user_web_push_subscriptions (user_id, endpoint, p256dh, auth, device_type, user_agent, created_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            ON CONFLICT (user_id, endpoint) DO NOTHING
            `,
            [
              pgUserId,
              sub.endpoint,
              sub.keys.p256dh,
              sub.keys.auth,
              sub.deviceType === 'mobile' ? 'mobile' : 'desktop',
              sub.userAgent || '',
              normalizeDate(sub.createdAt, new Date()),
            ],
          );
        }
      }

      // 1.2 Empresas (coleção companies + empresas derivadas de clientes)
      const mongoCompanies = await db.collection('companies').find().toArray();
      log.info(`[2/9] Migrando ${mongoCompanies.length} empresas cadastradas...`);
      for (const comp of mongoCompanies) {
        await ensureCompany(
          null,
          normalizeString(comp.name),
          normalizeString(comp.address),
          String(comp._id),
        );
      }

      // 1.3 Clientes e vínculos iniciais N:N em client_companies
      const mongoClients = await db.collection('clients').find().toArray();
      log.info(`[3/9] Migrando ${mongoClients.length} clientes e vínculos de empresas...`);
      for (const c of mongoClients) {
        const phone = normalizeString(c.phone);
        if (!phone) continue;

        const rawProfilePic = sanitizeText(c.profilePicUrl, '');
        const safeProfilePic = isLegacyDeadAvatarUrl(rawProfilePic) ? '' : rawProfilePic;

        const res = await pool.query(
          `
          INSERT INTO clients (legacy_mongo_id, phone, lid, name, pushname, profile_pic_url, name_manually_updated)
          VALUES ($1, $2, $3, $4, $5, $6, $7)
          ON CONFLICT (phone) DO UPDATE SET
            legacy_mongo_id = COALESCE(clients.legacy_mongo_id, EXCLUDED.legacy_mongo_id),
            lid = COALESCE(EXCLUDED.lid, clients.lid),
            name = CASE WHEN EXCLUDED.name <> '' THEN EXCLUDED.name ELSE clients.name END,
            pushname = CASE WHEN EXCLUDED.pushname <> '' THEN EXCLUDED.pushname ELSE clients.pushname END
          RETURNING id
          `,
          [
            String(c._id),
            phone,
            normalizeString(c.lid),
            sanitizeText(c.name, ''),
            sanitizeText(c.pushname, ''),
            safeProfilePic,
            Boolean(c.nameManuallyUpdated),
          ],
        );

        const pgClientId = res.rows[0].id as string;
        clientIdByPhone.set(phone, pgClientId);

        const companyCode = normalizeString(c.linkedCompanyCode);
        const companyName = normalizeString(c.linkedCompany);
        if (companyCode || companyName) {
          const companyId = await ensureCompany(companyCode, companyName);
          if (companyId) {
            await pool.query(
              `
              INSERT INTO client_companies (client_id, company_id, is_primary)
              VALUES ($1, $2, TRUE)
              ON CONFLICT (client_id, company_id) DO NOTHING
              `,
              [pgClientId, companyId],
            );
          }
        }
      }

      // 1.4 Etiquetas (labels)
      const mongoLabels = await db.collection('labels').find().toArray();
      log.info(`[4/9] Migrando ${mongoLabels.length} etiquetas...`);
      for (const l of mongoLabels) {
        const name = normalizeString(l.name);
        if (!name) continue;
        const res = await pool.query(
          `
          INSERT INTO labels (legacy_mongo_id, name, color, created_by, created_at, updated_at)
          VALUES ($1, $2, $3, $4, $5, $6)
          ON CONFLICT (name) DO UPDATE SET color = EXCLUDED.color
          RETURNING id
          `,
          [
            String(l._id),
            name,
            l.color || '#3B82F6',
            l.createdBy || 'system',
            normalizeDate(l.createdAt, new Date()),
            normalizeDate(l.updatedAt, new Date()),
          ],
        );
        const pgLabelId = res.rows[0].id as string;
        labelIdByName.set(name.toLowerCase(), pgLabelId);
        labelIdByMongoId.set(String(l._id), pgLabelId);
      }

      // 1.5 Configurações do sistema (Quick Replies, Motivos/Atividades, Bot Messages, Menu, Expediente)
      log.info(`[5/9] Migrando configurações (respostas rápidas, motivos/atividades, bot e expediente)...`);
      const quickReplies = await db.collection('quickreplies').find().toArray();
      for (const qr of quickReplies) {
        const shortcut = normalizeString(qr.shortcut);
        if (!shortcut) continue;
        await pool.query(
          `
          INSERT INTO quick_replies (legacy_mongo_id, shortcut, title, message, created_by, updated_by, created_at, updated_at)
          VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
          ON CONFLICT (shortcut) DO UPDATE SET title = EXCLUDED.title, message = EXCLUDED.message
          `,
          [
            String(qr._id),
            shortcut.toLowerCase(),
            sanitizeText(qr.title, ''),
            sanitizeText(qr.message, ''),
            normalizeString(qr.createdBy) || 'system',
            normalizeString(qr.updatedBy),
            normalizeDate(qr.createdAt, new Date()),
            normalizeDate(qr.updatedAt, new Date()),
          ],
        );
      }

      const settings = await db.collection('settings').find().toArray();
      for (const s of settings) {
        if (!s.reason) continue;
        const rRes = await pool.query(
          `INSERT INTO close_reasons (legacy_mongo_id, reason) VALUES ($1, $2) ON CONFLICT (reason) DO UPDATE SET reason = EXCLUDED.reason RETURNING id`,
          [String(s._id), String(s.reason).trim()],
        );
        const reasonId = rRes.rows[0].id as string;
        for (const act of Array.isArray(s.activities) ? s.activities : []) {
          if (!act) continue;
          await pool.query(
            `INSERT INTO close_reason_activities (close_reason_id, activity) VALUES ($1, $2) ON CONFLICT DO NOTHING`,
            [reasonId, String(act).trim()],
          );
        }
      }

      const botMessages = await db.collection('botmessages').find().toArray();
      for (const bm of botMessages) {
        if (!bm.key) continue;
        await pool.query(
          `
          INSERT INTO bot_messages (legacy_mongo_id, channel_id, key, content, is_enabled, updated_by, created_at, updated_at)
          VALUES ($1, NULL, $2, $3, $4, $5, $6, $7)
          ON CONFLICT (key) WHERE channel_id IS NULL DO UPDATE SET
            legacy_mongo_id = COALESCE(bot_messages.legacy_mongo_id, EXCLUDED.legacy_mongo_id),
            content = EXCLUDED.content,
            is_enabled = EXCLUDED.is_enabled,
            updated_by = EXCLUDED.updated_by,
            updated_at = EXCLUDED.updated_at
          `,
          [
            String(bm._id),
            bm.key,
            sanitizeText(bm.content, ''),
            bm.isEnabled ?? true,
            normalizeString(bm.updatedBy) || 'system',
            normalizeDate(bm.createdAt, new Date()),
            normalizeDate(bm.updatedAt, new Date()),
          ],
        );
      }

      const botMenu = await db.collection('botmenuoptions').find().toArray();
      for (const opt of botMenu) {
        const optionKey = normalizeString(opt.option);
        if (!optionKey) continue;
        await pool.query(
          `
          INSERT INTO bot_menu_options (legacy_mongo_id, channel_id, option_key, label, department, reply_content, sort_order, is_enabled, updated_by, created_at, updated_at)
          VALUES ($1, NULL, $2, $3, $4, $5, $6, $7, $8, $9, $10)
          ON CONFLICT (option_key) WHERE channel_id IS NULL DO UPDATE SET
            legacy_mongo_id = COALESCE(bot_menu_options.legacy_mongo_id, EXCLUDED.legacy_mongo_id),
            label = EXCLUDED.label,
            department = EXCLUDED.department,
            reply_content = EXCLUDED.reply_content,
            sort_order = EXCLUDED.sort_order,
            is_enabled = EXCLUDED.is_enabled,
            updated_by = EXCLUDED.updated_by,
            updated_at = EXCLUDED.updated_at
          `,
          [
            String(opt._id),
            optionKey,
            sanitizeText(opt.label, ''),
            normalizeString(opt.department) || 'Suporte',
            sanitizeText(opt.replyContent, ''),
            Number(opt.order) || 0,
            opt.isEnabled ?? true,
            normalizeString(opt.updatedBy) || 'system',
            normalizeDate(opt.createdAt, new Date()),
            normalizeDate(opt.updatedAt, new Date()),
          ],
        );
      }

      const businessHours = await db.collection('businesshours').find().toArray();
      for (const bh of businessHours) {
        await pool.query(
          `
          INSERT INTO business_hours (legacy_mongo_id, timezone, days, holidays, updated_by)
          VALUES ($1, $2, $3, $4, $5)
          ON CONFLICT (legacy_mongo_id) DO UPDATE SET
            timezone = EXCLUDED.timezone,
            days = EXCLUDED.days,
            holidays = EXCLUDED.holidays,
            updated_by = EXCLUDED.updated_by
          `,
          [
            String(bh._id),
            bh.timezone || 'America/Sao_Paulo',
            JSON.stringify(bh.days || []),
            Array.isArray(bh.holidays) ? bh.holidays : [],
            bh.updatedBy || 'system',
          ],
        );
      }

      log.success(
        `Configurações migradas: ${quickReplies.length} respostas rápidas | ${settings.length} motivos | ${botMessages.length} msgs bot | ${botMenu.length} opções menu | ${businessHours.length} expediente`,
      );

      // Avança sequence tickets.code ANTES de migrar tickets ativos / liberar uso
      await advanceTicketCodeSequence();

      // 1.6 Tickets EM ABERTO (Atendendo / Aguardando) + suas mensagens
      const activeTotal = await db
        .collection('tickets')
        .countDocuments({ status: { $in: ['Atendendo', 'Aguardando'] } });
      log.info(`[6/9] Migrando ${activeTotal} tickets EM ABERTO (Atendendo / Aguardando) e suas mensagens...`);
      let activeMigrated = 0;
      let activeMessages = 0;
      const activeCursor = db
        .collection('tickets')
        .find({ status: { $in: ['Atendendo', 'Aguardando'] } })
        .sort({ _id: -1 });

      for await (const t of activeCursor) {
        const res = await migrateTicketDoc(t);
        if (res.migrated) activeMigrated++;
        activeMessages += res.messages;
      }

      await syncMultichannelBackfill();
      const activeReplies = await resolveMessageReplies();
      log.success(
        `Tickets em aberto migrados: ${activeMigrated} | Mensagens: ${activeMessages} | Replies resolvidos: ${activeReplies}`,
      );

      // 1.7 Tarefas (tasks + comentários + anexos + transferências + ciências + seguidores) + Notificações
      const mongoTasks = await db.collection('tasks').find().toArray();
      const taskIdByMongoId = new Map<string, string>();
      const taskIdByCode = new Map<string, string>();

      let migratedTasks = 0;
      let migratedTaskComments = 0;
      let migratedTaskAttachments = 0;
      let migratedTaskTransfers = 0;
      let migratedTaskAcks = 0;

      log.info(`[7/9] Migrando ${mongoTasks.length} tarefas e notificações...`);
      for (const tk of mongoTasks) {
        const legacyId = String(tk._id);
        const taskCode = normalizeString(tk.taskId) || `LEGACY-${legacyId.slice(-8)}`;
        const title = normalizeString(tk.title) || 'Tarefa sem título';
        const description = typeof tk.description === 'string' ? sanitizeText(tk.description, '') : '';
        const isInternal = Boolean(tk.isInternal);
        const companyRaw = normalizeString(tk.company);

        let companyId: string | null = null;
        if (companyRaw && !isInternal) {
          companyId =
            companyIdByCode.get(companyRaw) ??
            companyIdByName.get(companyRaw.toLowerCase()) ??
            null;
          if (!companyId) {
            const looksLikeCode = /^\d+$/.test(companyRaw);
            companyId = await ensureCompany(
              looksLikeCode ? companyRaw : null,
              looksLikeCode ? null : companyRaw,
            );
          }
        }

        const createdByName = normalizeString(tk.createdBy) || 'Sistema';
        const createdById = resolveUserId(createdByName);
        const assignedToName = normalizeString(tk.assignedTo) || createdByName;
        const assignedToId = resolveUserId(assignedToName);
        const completedByName = normalizeString(tk.completedBy);
        const completedById = resolveUserId(completedByName);

        const scheduledDate = normalizeDate(tk.scheduledDate, null);
        const scheduledTime = normalizeString(tk.scheduledTime);
        const hasAcks = Array.isArray(tk.acknowledgments) && tk.acknowledgments.length > 0;
        const status = normalizeTaskStatus(tk.status, scheduledDate, hasAcks);

        const phone = normalizeString(tk.phoneNumber);
        const clientId = phone ? clientIdByPhone.get(phone) ?? null : null;

        let linkedTicketId: string | null = null;
        const rawTaskTicketRef = normalizeString(tk.ticketId);
        if (rawTaskTicketRef) {
          linkedTicketId = ticketIdByMongoId.get(rawTaskTicketRef) ?? null;
          if (!linkedTicketId) {
            const numMatch = rawTaskTicketRef.match(/\d+/);
            if (numMatch) {
              linkedTicketId = ticketIdByCode.get(Number(numMatch[0])) ?? null;
            }
          }
        }

        const taskRes = await pool.query<{ id: string }>(
          `
          INSERT INTO tasks (
            legacy_mongo_id, task_code, title, description,
            company_id, company_name, is_internal,
            created_by_id, created_by_name,
            assigned_to_id, assigned_to_name,
            scheduled_date, scheduled_time,
            completion_description, completed_by_id, completed_by_name, completed_at,
            status, ticket_id, client_id, phone_number,
            created_at, updated_at
          ) VALUES (
            $1, $2, $3, $4,
            $5, $6, $7,
            $8, $9,
            $10, $11,
            $12, $13,
            $14, $15, $16, $17,
            $18, $19, $20, $21,
            $22, $23
          )
          ON CONFLICT (task_code) DO UPDATE SET
            legacy_mongo_id = COALESCE(tasks.legacy_mongo_id, EXCLUDED.legacy_mongo_id),
            title = EXCLUDED.title,
            description = EXCLUDED.description,
            status = EXCLUDED.status,
            company_id = COALESCE(EXCLUDED.company_id, tasks.company_id),
            company_name = COALESCE(EXCLUDED.company_name, tasks.company_name),
            assigned_to_id = COALESCE(EXCLUDED.assigned_to_id, tasks.assigned_to_id),
            assigned_to_name = EXCLUDED.assigned_to_name,
            scheduled_date = EXCLUDED.scheduled_date,
            scheduled_time = EXCLUDED.scheduled_time,
            completion_description = COALESCE(EXCLUDED.completion_description, tasks.completion_description),
            completed_by_id = COALESCE(EXCLUDED.completed_by_id, tasks.completed_by_id),
            completed_by_name = COALESCE(EXCLUDED.completed_by_name, tasks.completed_by_name),
            completed_at = COALESCE(EXCLUDED.completed_at, tasks.completed_at),
            ticket_id = COALESCE(EXCLUDED.ticket_id, tasks.ticket_id),
            updated_at = EXCLUDED.updated_at
          RETURNING id
          `,
          [
            legacyId,
            taskCode,
            title,
            description,
            companyId,
            companyRaw,
            isInternal,
            createdById,
            createdByName,
            assignedToId,
            assignedToName,
            scheduledDate,
            scheduledTime,
            normalizeString(tk.completionDescription),
            completedById,
            completedByName,
            normalizeDate(tk.completedAt, null),
            status,
            linkedTicketId,
            clientId,
            phone,
            normalizeDate(tk.createdAt, new Date()),
            normalizeDate(tk.updatedAt, new Date()),
          ],
        );

        const pgTaskId = taskRes.rows[0].id;
        taskIdByMongoId.set(legacyId, pgTaskId);
        taskIdByCode.set(taskCode, pgTaskId);
        migratedTasks++;

        // Guarda vínculo para backfill após a Fase 2 se o ticket referenciado ainda estiver no histórico encerrado
        if (rawTaskTicketRef && !linkedTicketId) {
          pendingTaskTicketLinks.push({ pgTaskId, rawTicketRef: rawTaskTicketRef });
        }

        // Comentários da tarefa
        for (let idx = 0; idx < (Array.isArray(tk.comments) ? tk.comments.length : 0); idx++) {
          const cm = tk.comments[idx];
          const text = normalizeString(cm?.comment);
          if (!text) continue;
          const commentLegacyId = cm._id ? String(cm._id) : `${legacyId}_cm_${idx}`;
          const authorName = normalizeString(cm.createdBy) || 'Sistema';
          const authorId = resolveUserId(authorName);
          const cmType = cm.type === 'system' ? 'system' : 'comment';
          const mentions = Array.isArray(cm.mentions)
            ? cm.mentions.map((m: unknown) => normalizeString(m)).filter(Boolean)
            : [];

          const cRes = await pool.query(
            `
            INSERT INTO task_comments (legacy_mongo_id, task_id, comment, created_by_id, created_by_name, type, mentions, created_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
            ON CONFLICT (legacy_mongo_id) DO NOTHING
            `,
            [
              commentLegacyId,
              pgTaskId,
              text,
              authorId,
              authorName,
              cmType,
              mentions,
              normalizeDate(cm.createdAt, new Date()),
            ],
          );
          migratedTaskComments += cRes.rowCount ?? 0;
        }

        // Anexos da tarefa
        for (let idx = 0; idx < (Array.isArray(tk.attachments) ? tk.attachments.length : 0); idx++) {
          const att = tk.attachments[idx];
          const fileLink = normalizeString(att?.fileLink);
          const fileName = normalizeString(att?.fileName);
          if (!fileLink || !fileName) continue;
          const attLegacyId = att._id ? String(att._id) : `${legacyId}_att_${idx}`;
          const uploaderName = normalizeString(att.uploadedBy) || createdByName;
          const uploaderId = resolveUserId(uploaderName);

          const aRes = await pool.query(
            `
            INSERT INTO task_attachments (
              legacy_mongo_id, task_id, storage_key, file_link, file_name, file_type,
              uploaded_by_id, uploaded_by_name, uploaded_at
            ) VALUES ($1, $2, NULL, $3, $4, $5, $6, $7, $8)
            ON CONFLICT (legacy_mongo_id) DO NOTHING
            `,
            [
              attLegacyId,
              pgTaskId,
              fileLink,
              fileName,
              normalizeString(att.fileType) || 'image',
              uploaderId,
              uploaderName,
              normalizeDate(att.uploadedAt, new Date()),
            ],
          );
          migratedTaskAttachments += aRes.rowCount ?? 0;
        }

        // Histórico de transferências
        const transfers = Array.isArray(tk.transferHistory) ? tk.transferHistory : [];
        if (transfers.length > 0) {
          const existingTransfers = await pool.query(
            `SELECT 1 FROM task_transfers WHERE task_id = $1 LIMIT 1`,
            [pgTaskId],
          );
          if (existingTransfers.rowCount === 0) {
            for (const tr of transfers) {
              const fromName = normalizeString(tr?.from);
              const toName = normalizeString(tr?.to);
              if (!fromName || !toName) continue;
              await pool.query(
                `
                INSERT INTO task_transfers (task_id, from_user_id, from_user_name, to_user_id, to_user_name, comment, transferred_at)
                VALUES ($1, $2, $3, $4, $5, $6, $7)
                `,
                [
                  pgTaskId,
                  resolveUserId(fromName),
                  fromName,
                  resolveUserId(toName),
                  toName,
                  normalizeString(tr.comment),
                  normalizeDate(tr.transferredAt, new Date()),
                ],
              );
              migratedTaskTransfers++;
            }
          }
        }

        // Ciências (acknowledgments)
        for (const ackUserRef of Array.isArray(tk.acknowledgments) ? tk.acknowledgments : []) {
          const ackUserId = resolveUserId(ackUserRef);
          if (!ackUserId) continue;
          const ackRes = await pool.query(
            `INSERT INTO task_acknowledgments (task_id, user_id) VALUES ($1, $2) ON CONFLICT (task_id, user_id) DO NOTHING`,
            [pgTaskId, ackUserId],
          );
          migratedTaskAcks += ackRes.rowCount ?? 0;
        }
      }

      // Seguidores automáticos das tarefas migradas + sincronização da seq_task_code
      await pool.query(`
        INSERT INTO work_item_watchers (entity_type, entity_id, user_id)
        SELECT 'task', t.id, t.created_by_id
        FROM tasks t
        WHERE t.created_by_id IS NOT NULL
        ON CONFLICT (entity_type, entity_id, user_id) DO NOTHING
      `);
      await pool.query(`
        INSERT INTO work_item_watchers (entity_type, entity_id, user_id)
        SELECT 'task', t.id, t.assigned_to_id
        FROM tasks t
        WHERE t.assigned_to_id IS NOT NULL
        ON CONFLICT (entity_type, entity_id, user_id) DO NOTHING
      `);
      await pool.query(`
        DO $$
        DECLARE v_max_seq BIGINT;
        BEGIN
          SELECT MAX((regexp_match(task_code, '^TSK-[0-9]{4}-([0-9]+)$'))[1]::bigint)
            INTO v_max_seq
            FROM tasks
           WHERE task_code ~ '^TSK-[0-9]{4}-[0-9]+$';
          IF v_max_seq IS NOT NULL AND v_max_seq > 0 THEN
            PERFORM setval('seq_task_code', v_max_seq, true);
          END IF;
        END $$;
      `);

      // Notificações de Tarefas
      const validNotifTypes = new Set([
        'assigned',
        'mentioned',
        'comment',
        'status_change',
        'transfer',
        'edited',
        'scheduled',
        'acknowledged',
      ]);
      const validNotifRoles = new Set(['assignee', 'author', 'mentioned', 'previous_assignee']);

      const mongoTaskNotifs = await db.collection('tasknotifications').find().toArray();
      let migratedTaskNotifs = 0;
      for (const n of mongoTaskNotifs) {
        const targetUserId = resolveUserId(n.userId);
        if (!targetUserId) continue;
        const taskRef = normalizeString(n.taskId);
        const pgTaskId = taskRef ? taskIdByMongoId.get(taskRef) ?? taskIdByCode.get(taskRef) ?? null : null;
        const type = validNotifTypes.has(n.type) ? n.type : 'assigned';
        const role = validNotifRoles.has(n.role) ? n.role : 'assignee';
        const msg = normalizeString(n.message);
        if (!msg) continue;

        const nRes = await pool.query(
          `
          INSERT INTO task_notifications (
            legacy_mongo_id, user_id, task_id, type, role, message, read, task_title, triggered_by, created_at
          ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
          ON CONFLICT (legacy_mongo_id) DO NOTHING
          `,
          [
            String(n._id),
            targetUserId,
            pgTaskId,
            type,
            role,
            msg,
            Boolean(n.read),
            normalizeString(n.taskTitle),
            normalizeString(n.triggeredBy),
            normalizeDate(n.createdAt, new Date()),
          ],
        );
        migratedTaskNotifs += nRes.rowCount ?? 0;
      }

      log.success(
        `Tarefas migradas: ${migratedTasks} | Comentários: ${migratedTaskComments} | Anexos: ${migratedTaskAttachments} | Transferências: ${migratedTaskTransfers} | Ciências: ${migratedTaskAcks} | Notificações: ${migratedTaskNotifs}`,
      );

      // 1.8 Chat Interno completo (DMs 1:1 + Grupos/Mini-Servidores) + Histórico do Assistente IA
      log.info(`[8/9] Migrando Chat Interno (Mensagens Diretas e Grupos) e Assistente IA...`);
      await migrateInternalChats(db, pool);

      const mongoAiChats = await db.collection('aichats').find().toArray();
      let migratedAiChats = 0;
      let migratedAiMessages = 0;
      for (const ac of mongoAiChats) {
        const targetUserId = resolveUserId(ac.userId);
        if (!targetUserId) continue;

        const acRes = await pool.query<{ id: string }>(
          `
          INSERT INTO ai_chats (legacy_mongo_id, user_id, last_updated, created_at)
          VALUES ($1, $2, $3, $4)
          ON CONFLICT (user_id) DO UPDATE SET
            legacy_mongo_id = COALESCE(ai_chats.legacy_mongo_id, EXCLUDED.legacy_mongo_id),
            last_updated = GREATEST(ai_chats.last_updated, EXCLUDED.last_updated)
          RETURNING id
          `,
          [
            String(ac._id),
            targetUserId,
            normalizeDate(ac.lastUpdated, new Date()),
            normalizeDate(ac.createdAt, new Date()),
          ],
        );
        const pgAiChatId = acRes.rows[0].id;
        migratedAiChats++;

        const existingAiMsgs = await pool.query(
          `SELECT 1 FROM ai_chat_messages WHERE ai_chat_id = $1 LIMIT 1`,
          [pgAiChatId],
        );
        if (existingAiMsgs.rowCount === 0 && Array.isArray(ac.messages)) {
          for (const am of ac.messages) {
            const content = normalizeString(am?.content);
            if (!content) continue;
            const role = am.role === 'assistant' ? 'assistant' : 'user';
            await pool.query(
              `INSERT INTO ai_chat_messages (ai_chat_id, role, content, timestamp) VALUES ($1, $2, $3, $4)`,
              [pgAiChatId, role, content, normalizeDate(am.timestamp, new Date())],
            );
            migratedAiMessages++;
          }
        }
      }
      log.success(`Chats do Assistente IA migrados: ${migratedAiChats} (${migratedAiMessages} mensagens)`);

      // 1.9 Enriquecer empresas com CNPJ, Fantasia, Razão Social, Endereço e Ficha Técnica da API do Chamados
      if (!flags.skipChamados) {
        try {
          log.info(`[9/9] Sincronizando dados cadastrais das empresas (CNPJ, fantasia, ficha técnica) com a API do Chamados...`);
          const syncResult = await syncCompaniesFromChamados({ importMissing: false, pool });
          log.success(
            `Sincronização Chamados concluída: ${syncResult.matched} correspondidas, ${syncResult.updated} atualizadas, ${syncResult.cnpjFilled} CNPJs, ${syncResult.technicalSheetFilled} fichas técnicas.`,
          );
        } catch (syncError: any) {
          log.warn(
            `Não foi possível sincronizar empresas com o Chamados agora (rode depois pelo modal Empresas): ${syncError?.message || String(syncError)}`,
          );
        }
      }

      const phase1Sec = ((Date.now() - totalStartedAt) / 1000).toFixed(1);
      log.success('======================================================================');
      log.success(`FASE 1 CONCLUÍDA EM ${phase1Sec}s! A EQUIPE JÁ PODE UTILIZAR O WORKSPACE NORMALMENTE.`);
      log.success('======================================================================');
    }

    if (flags.onlyLive) {
      log.info('Flag --only-live/--skip-closed ativa. Encerrando antes da migração do histórico de tickets finalizados.');
      return;
    }

    // =========================================================================
    // FASE 2 — HISTÓRICO (TICKETS FINALIZADOS + RAW MESSAGES — PODE RODAR COM EQUIPE USANDO!)
    // =========================================================================
    const phase2Start = Date.now();
    const totalClosedMongo = await db
      .collection('tickets')
      .countDocuments({ status: { $nin: ['Atendendo', 'Aguardando'] } });

    log.info('======================================================================');
    log.info(
      `FASE 2/2 — Migrando ${totalClosedMongo} tickets finalizados (${existingClosedTicketIds.size} já existentes no PG serão pulados, delay ${flags.batchDelayMs}ms/50 tickets)...`,
    );
    log.info('======================================================================');

    let processedClosed = 0;
    let migratedClosed = 0;
    let skippedClosed = 0;
    let closedMessages = 0;

    const historyCursor = db
      .collection('tickets')
      .find({ status: { $nin: ['Atendendo', 'Aguardando'] } })
      .sort({ _id: -1 })
      .batchSize(100);

    for await (const t of historyCursor) {
      processedClosed++;
      const res = await migrateTicketDoc(t);
      if (res.migrated) migratedClosed++;
      if (res.skipped) skippedClosed++;
      closedMessages += res.messages;

      // Micro-pausa suave a cada 50 tickets novos para manter baixa carga no PG durante o expediente
      if (res.migrated && migratedClosed % 50 === 0 && flags.batchDelayMs > 0) {
        await sleep(flags.batchDelayMs);
      }

      if (processedClosed % 250 === 0 || processedClosed === totalClosedMongo) {
        const pct = totalClosedMongo > 0 ? ((processedClosed / totalClosedMongo) * 100).toFixed(1) : '100.0';
        const elapsedSec = ((Date.now() - phase2Start) / 1000).toFixed(1);
        log.info(
          `Progresso histórico: ${processedClosed}/${totalClosedMongo} (${pct}%) | Novos: ${migratedClosed} | Pulados: ${skippedClosed} | Mensagens: ${closedMessages} | ${elapsedSec}s`,
        );
      }
    }

    // Backfill de tarefas ligadas a tickets encerrados que acabaram de ser migrados
    let linkedLateTasks = 0;
    for (const pending of pendingTaskTicketLinks) {
      let linkedTicketId = ticketIdByMongoId.get(pending.rawTicketRef) ?? null;
      if (!linkedTicketId) {
        const numMatch = pending.rawTicketRef.match(/\d+/);
        if (numMatch) {
          linkedTicketId = ticketIdByCode.get(Number(numMatch[0])) ?? null;
        }
      }
      if (!linkedTicketId) continue;
      const uRes = await pool.query(
        `UPDATE tasks SET ticket_id = $2::uuid WHERE id = $1::uuid AND ticket_id IS NULL`,
        [pending.pgTaskId, linkedTicketId],
      );
      linkedLateTasks += uRes.rowCount ?? 0;
    }

    // Sincronização final: replies cross-ticket, backfill multicanal e sequence tickets.code
    const resolvedReplies = await resolveMessageReplies();
    await syncMultichannelBackfill();
    await pool.query(
      `SELECT setval(pg_get_serial_sequence('tickets', 'code'), GREATEST(COALESCE((SELECT MAX(code) FROM tickets), 1), 1), true)`,
    );

    log.success(
      `Histórico de tickets encerrados concluído! Novos: ${migratedClosed} | Pulados: ${skippedClosed} | Mensagens: ${closedMessages} | Replies vinculados: ${resolvedReplies} | Tarefas vinculadas retroativamente: ${linkedLateTasks}`,
    );

    // 2.2 Migrar WaRawMessages -> raw_messages em lotes (último passo do histórico)
    const totalRawMessages = await db.collection('warawmessages').countDocuments();
    let migratedRawMessages = 0;
    if (totalRawMessages > 0) {
      log.info(`Migrando ${totalRawMessages} raw_messages do WhatsApp em lotes...`);
      const RAW_BATCH_SIZE = 200;
      const RAW_COLS = 9;
      let rawBatch: any[][] = [];
      let rawProcessed = 0;

      const flushRawBatch = async () => {
        if (rawBatch.length === 0) return;
        const values: unknown[] = [];
        const placeholders: string[] = [];
        for (let idx = 0; idx < rawBatch.length; idx++) {
          const offset = idx * RAW_COLS;
          placeholders.push(
            `($${offset + 1}, $${offset + 2}, $${offset + 3}, $${offset + 4}, $${offset + 5}, $${offset + 6}, $${offset + 7}::jsonb, $${offset + 8}, $${offset + 9})`,
          );
          values.push(...rawBatch[idx]);
        }
        const res = await pool.query(
          `
          INSERT INTO raw_messages (
            channel_id, provider_message_id, conversation_key, is_outbound,
            has_media, content_type, raw_payload, expires_at, created_at
          ) VALUES ${placeholders.join(', ')}
          ON CONFLICT (channel_id, provider_message_id) DO NOTHING
          `,
          values,
        );
        migratedRawMessages += res.rowCount ?? 0;
        rawBatch = [];
      };

      const rawCursor = db.collection('warawmessages').find().batchSize(250);
      for await (const rawDoc of rawCursor) {
        rawProcessed++;
        const providerMsgId = normalizeString(rawDoc.messageId);
        const conversationKey = normalizeString(rawDoc.chatJid);
        if (!providerMsgId || !conversationKey || !rawDoc.raw) continue;

        let parsedPayload: unknown = null;
        try {
          parsedPayload = typeof rawDoc.raw === 'string' ? JSON.parse(rawDoc.raw) : rawDoc.raw;
        } catch {
          continue;
        }
        if (!parsedPayload || typeof parsedPayload !== 'object') continue;

        const cleanJson = sanitizeJsonString(parsedPayload);
        if (!cleanJson) continue;

        const createdAt = normalizeDate(rawDoc.createdAt, new Date())!;
        const expiresAt = new Date(createdAt.getTime() + 180 * 24 * 60 * 60 * 1000);

        rawBatch.push([
          legacyWhatsAppChannelId,
          providerMsgId,
          conversationKey,
          Boolean(rawDoc.fromMe),
          Boolean(rawDoc.hasMedia),
          normalizeString(rawDoc.mediaType),
          cleanJson,
          expiresAt,
          createdAt,
        ]);

        if (rawBatch.length >= RAW_BATCH_SIZE) {
          await flushRawBatch();
          if (flags.batchDelayMs > 0) await sleep(flags.batchDelayMs);
        }

        if (rawProcessed % 2000 === 0) {
          log.info(`Progresso raw_messages: ${rawProcessed}/${totalRawMessages} (novos: ${migratedRawMessages})`);
        }
      }
      await flushRawBatch();
      log.success(`raw_messages migradas: ${migratedRawMessages}/${totalRawMessages}`);
    }

    if (flags.storageDir) {
      log.info(`Iniciando migração complementar de storage físico (${flags.storageDir})...`);
      await migrateLegacyStorage(pool, { storageDir: flags.storageDir });
    }

    const totalSec = ((Date.now() - totalStartedAt) / 1000).toFixed(1);
    log.success(`Migração completa MongoDB -> PostgreSQL finalizada com sucesso em ${totalSec}s!`);
  } finally {
    await mongoClient.close();
    await disconnectDatabase();
  }
}

main().catch((error) => {
  log.fatal(`Falha na migração MongoDB -> PostgreSQL: ${error?.message || String(error)}`, {
    stack: error?.stack,
  });
  process.exit(1);
});
