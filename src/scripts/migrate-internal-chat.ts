import { createHash } from 'node:crypto';
import { Db, MongoClient } from 'mongodb';
import { Pool } from 'pg';
import { getPool } from '@raymondfox/lite-orm';
import { env } from '../config/env';
import { connectDatabase, disconnectDatabase, executeMigrations } from '../infra/database';
import logger from '../logger';

const log = logger.scope('InternalChatETL');

function stripInvalidPgChars(value: string): string {
  return value
    .replace(/\u0000/g, '')
    .replace(/[\uD800-\uDBFF](?![\uDC00-\uDFFF])|(?<![\uD800-\uDBFF])[\uDC00-\uDFFF]/g, '');
}

function normalizeString(value: unknown): string | null {
  if (value === null || value === undefined) return null;
  const trimmed = stripInvalidPgChars(String(value)).trim();
  return trimmed.length > 0 ? trimmed : null;
}

function normalizeDate(value: unknown, fallback = new Date()): Date {
  if (!value) return fallback;
  const parsed = value instanceof Date ? value : new Date(String(value));
  return Number.isNaN(parsed.getTime()) ? fallback : parsed;
}

/**
 * Gera UUID v5-like determinístico a partir de uma chave legada para permitir
 * idempotência absoluta (ON CONFLICT (id) DO NOTHING) em tabelas sem coluna legacy_mongo_id.
 */
function deterministicUuid(namespaceKey: string): string {
  const hash = createHash('sha256').update(namespaceKey).digest();
  hash[6] = (hash[6] & 0x0f) | 0x50;
  hash[8] = (hash[8] & 0x3f) | 0x80;
  const hex = hash.subarray(0, 16).toString('hex');
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20, 32)}`;
}

function slugifyGroup(raw: string, fallback: string): string {
  const slug = raw
    .normalize('NFD')
    .replace(/[\u0300-\u036f]/g, '')
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, '-')
    .replace(/^-+|-+$/g, '')
    .slice(0, 96);
  return slug || fallback;
}

export async function migrateInternalChats(db: Db, pool: Pool): Promise<void> {
  // 1. Mapa de usuários existentes (por username lowercase e legacy_mongo_id)
  const userByKey = new Map<string, { id: string; username: string; department: string }>();
  const usersRes = await pool.query<{
    id: string;
    username: string;
    department: string;
    legacy_mongo_id: string | null;
  }>(`SELECT id, username, department, legacy_mongo_id FROM users`);
  for (const u of usersRes.rows) {
    const info = { id: u.id, username: u.username, department: u.department || '' };
    userByKey.set(u.username.trim().toLowerCase(), info);
    if (u.legacy_mongo_id) userByKey.set(u.legacy_mongo_id, info);
  }

  const departmentIdByName = new Map<string, string>();
  const deptRes = await pool.query<{ id: string; name: string; slug: string }>(
    `SELECT id, name, slug FROM departments`,
  );
  for (const d of deptRes.rows) {
    departmentIdByName.set(d.name.trim().toLowerCase(), d.id);
    departmentIdByName.set(d.slug.trim().toLowerCase(), d.id);
  }

  const resolveOrCreateUser = async (
    ref: unknown,
  ): Promise<{ id: string; username: string; department: string } | null> => {
    const clean = normalizeString(ref);
    if (!clean) return null;
    const existing = userByKey.get(clean) ?? userByKey.get(clean.toLowerCase());
    if (existing) return existing;

    // Cria usuário inativo de histórico para ex-colaboradores sem perder remetentes/conversas
    const inserted = await pool.query<{ id: string; username: string; department: string }>(
      `
      INSERT INTO users (username, password_hash, department, is_active, created_by)
      VALUES ($1, '$2a$10$legacy.inactive.user.placeholder.hash.00000000000000000', 'user', FALSE, 'mongo-etl')
      ON CONFLICT (username) DO UPDATE SET username = EXCLUDED.username
      RETURNING id, username, department
      `,
      [clean],
    );
    const info = {
      id: inserted.rows[0].id,
      username: inserted.rows[0].username,
      department: inserted.rows[0].department || '',
    };
    userByKey.set(clean.toLowerCase(), info);
    return info;
  };

  // 2. Carrega chats internos do MongoDB e separa DMs (1:1) de Grupos
  const mongoChats = await db.collection('internalchats').find().toArray();
  const dmDocs = mongoChats.filter((c) => !c.isGroup);
  const groupDocs = mongoChats.filter((c) => Boolean(c.isGroup));
  log.info(
    `Migrando Chat Interno: ${dmDocs.length} conversa(s) direta(s) (DM) e ${groupDocs.length} grupo(s)...`,
  );

  // ===========================================================================
  // PARTE A: MENSAGENS DIRETAS (1:1) -> internal_chats / internal_messages
  // ===========================================================================
  const MSG_BATCH_SIZE = 250;
  const DM_MSG_COLS = 16;

  let migratedDms = 0;
  let migratedDmMessages = 0;
  let migratedDmReads = 0;

  const pendingDmReads: Array<{ legacyMsgId: string; userId: string }> = [];
  const pendingDmReplies: Array<{ legacyMsgId: string; replyToLegacyId: string }> = [];

  for (const c of dmDocs) {
    const legacyChatId = String(c._id);
    const createdBy = await resolveOrCreateUser(c.createdBy);
    const updatedAt = normalizeDate(c.updatedAt, new Date());

    const participantUsers: Array<{ id: string; username: string; department: string }> = [];
    const seenParticipantIds = new Set<string>();
    for (const p of Array.isArray(c.participants) ? c.participants : []) {
      const resolved = await resolveOrCreateUser(p);
      if (resolved && !seenParticipantIds.has(resolved.id)) {
        seenParticipantIds.add(resolved.id);
        participantUsers.push(resolved);
      }
    }

    let pgChatId: string | null = null;

    // 1. Verifica se já existe DM por legacy_mongo_id
    const byLegacy = await pool.query<{ id: string }>(
      `SELECT id FROM internal_chats WHERE legacy_mongo_id = $1 LIMIT 1`,
      [legacyChatId],
    );
    if (byLegacy.rows[0]?.id) {
      pgChatId = byLegacy.rows[0].id;
    }

    // 2. Se forem exatamente 2 participantes, reutiliza DM existente entre eles no PG para evitar duplicidade
    if (!pgChatId && participantUsers.length === 2) {
      const [u1, u2] = participantUsers;
      const existingPair = await pool.query<{ id: string }>(
        `
        SELECT ic.id
        FROM internal_chats ic
        INNER JOIN internal_chat_participants p1 ON p1.chat_id = ic.id AND p1.user_id = $1::uuid
        INNER JOIN internal_chat_participants p2 ON p2.chat_id = ic.id AND p2.user_id = $2::uuid
        WHERE ic.is_group = FALSE
          AND (SELECT COUNT(*) FROM internal_chat_participants px WHERE px.chat_id = ic.id) = 2
        LIMIT 1
        `,
        [u1.id, u2.id],
      );
      if (existingPair.rows[0]?.id) {
        pgChatId = existingPair.rows[0].id;
        await pool.query(
          `UPDATE internal_chats SET legacy_mongo_id = COALESCE(legacy_mongo_id, $1), updated_at = GREATEST(updated_at, $2) WHERE id = $3`,
          [legacyChatId, updatedAt, pgChatId],
        );
      }
    }

    if (!pgChatId) {
      const chatRes = await pool.query<{ id: string }>(
        `
        INSERT INTO internal_chats (
          legacy_mongo_id, is_group, name, icon, group_kind, department, created_by_id, updated_at
        ) VALUES ($1, FALSE, NULL, NULL, NULL, NULL, $2, $3)
        ON CONFLICT (legacy_mongo_id) DO UPDATE SET
          updated_at = GREATEST(internal_chats.updated_at, EXCLUDED.updated_at)
        RETURNING id
        `,
        [legacyChatId, createdBy?.id ?? null, updatedAt],
      );
      pgChatId = chatRes.rows[0].id;
    }

    for (const participant of participantUsers) {
      await pool.query(
        `INSERT INTO internal_chat_participants (chat_id, user_id) VALUES ($1, $2) ON CONFLICT DO NOTHING`,
        [pgChatId, participant.id],
      );
    }

    const msgs = Array.isArray(c.messages) ? c.messages : [];
    for (let i = 0; i < msgs.length; i += MSG_BATCH_SIZE) {
      const chunk = msgs.slice(i, i + MSG_BATCH_SIZE);
      const values: unknown[] = [];
      const placeholders: string[] = [];

      for (let idx = 0; idx < chunk.length; idx++) {
        const m = chunk[idx];
        const legacyMsgId = m._id ? String(m._id) : `${legacyChatId}_${i + idx}`;
        const sender = await resolveOrCreateUser(m.senderId);
        const receiver = await resolveOrCreateUser(m.receiverId);
        const isRead = Boolean(m.read);

        if (m.replyToMessageId) {
          pendingDmReplies.push({
            legacyMsgId,
            replyToLegacyId: String(m.replyToMessageId),
          });
        }

        if (sender?.id) {
          pendingDmReads.push({ legacyMsgId, userId: sender.id });
        }
        if (isRead && receiver?.id) {
          pendingDmReads.push({ legacyMsgId, userId: receiver.id });
        }
        if (Array.isArray(m.readBy)) {
          for (const readerRef of m.readBy) {
            const reader = await resolveOrCreateUser(readerRef);
            if (reader?.id) pendingDmReads.push({ legacyMsgId, userId: reader.id });
          }
        }

        const offset = idx * DM_MSG_COLS;
        const rowPlaceholders: string[] = [];
        for (let col = 1; col <= DM_MSG_COLS; col++) {
          rowPlaceholders.push(`$${offset + col}`);
        }
        placeholders.push(`(${rowPlaceholders.join(', ')})`);

        values.push(
          legacyMsgId,
          pgChatId,
          sender?.id ?? null,
          receiver?.id ?? null,
          m.message !== null && m.message !== undefined ? stripInvalidPgChars(String(m.message)) : '',
          normalizeString(m.type) || 'text',
          normalizeString(m.direction),
          normalizeDate(m.timestamp, updatedAt),
          isRead,
          Boolean(m.edited),
          Boolean(m.deleted),
          null,
          normalizeString(m.fileLink),
          normalizeString(m.fileName),
          Number.isFinite(Number(m.width)) ? Number(m.width) : null,
          Number.isFinite(Number(m.height)) ? Number(m.height) : null,
        );
      }

      await pool.query(
        `
        INSERT INTO internal_messages (
          legacy_mongo_id, chat_id, sender_id, receiver_id,
          body, type, direction, timestamp,
          read, edited, deleted,
          media_storage_key, file_link, file_name, width, height
        ) VALUES ${placeholders.join(', ')}
        ON CONFLICT (legacy_mongo_id) DO NOTHING
        `,
        values,
      );

      migratedDmMessages += chunk.length;
    }

    migratedDms++;
  }

  let resolvedDmReplies = 0;
  if (pendingDmReplies.length > 0) {
    const legacyIds = pendingDmReplies.map((r) => r.legacyMsgId);
    const targetIds = pendingDmReplies.map((r) => r.replyToLegacyId);
    const replyRes = await pool.query(
      `
      UPDATE internal_messages m
      SET reply_to_message_id = target.id
      FROM unnest($1::text[], $2::text[]) AS pair(src_legacy, dst_legacy)
      JOIN internal_messages target ON target.legacy_mongo_id = pair.dst_legacy
      WHERE m.legacy_mongo_id = pair.src_legacy
        AND m.reply_to_message_id IS NULL
      `,
      [legacyIds, targetIds],
    );
    resolvedDmReplies = replyRes.rowCount ?? 0;
  }

  const READ_BATCH_SIZE = 2000;
  for (let i = 0; i < pendingDmReads.length; i += READ_BATCH_SIZE) {
    const slice = pendingDmReads.slice(i, i + READ_BATCH_SIZE);
    const msgLegacyIds = slice.map((r) => r.legacyMsgId);
    const userIds = slice.map((r) => r.userId);
    const rRes = await pool.query(
      `
      INSERT INTO internal_message_reads (message_id, user_id)
      SELECT m.id, pair.uid
      FROM unnest($1::text[], $2::uuid[]) AS pair(legacy_id, uid)
      JOIN internal_messages m ON m.legacy_mongo_id = pair.legacy_id
      ON CONFLICT DO NOTHING
      `,
      [msgLegacyIds, userIds],
    );
    migratedDmReads += rRes.rowCount ?? 0;
  }

  await pool.query(`
    UPDATE internal_chats c
    SET updated_at = GREATEST(c.updated_at, sub.max_ts)
    FROM (
      SELECT chat_id, MAX(timestamp) AS max_ts
      FROM internal_messages
      GROUP BY chat_id
    ) sub
    WHERE c.id = sub.chat_id
  `);

  // ===========================================================================
  // PARTE B: GRUPOS -> internal_groups / internal_group_channels / internal_group_messages
  // (Alinhado com a arquitetura de Mini-Servidores da migration 012)
  // ===========================================================================
  let migratedGroups = 0;
  let migratedGroupMessages = 0;
  let resolvedGroupReplies = 0;

  const GROUP_MSG_COLS = 16;

  for (const g of groupDocs) {
    const legacyGroupId = String(g._id);
    const groupKind = g.groupKind === 'sector' ? 'sector' : 'custom';
    const department = normalizeString(g.department);
    const title = normalizeString(g.name) || department || `Grupo ${legacyGroupId.slice(-6)}`;
    const baseSlug = slugifyGroup(title, `grupo-${legacyGroupId.slice(-8)}`);
    const deptId = department ? departmentIdByName.get(department.toLowerCase()) ?? null : null;
    const createdBy = await resolveOrCreateUser(g.createdBy);
    const updatedAt = normalizeDate(g.updatedAt, new Date());

    let pgGroupId: string | null = null;
    let pgChannelId: string | null = null;

    // 1. Reaproveita grupo existente pelo department_id, nome ou slug
    if (groupKind === 'sector' && deptId) {
      const byDept = await pool.query<{ id: string }>(
        `SELECT id FROM internal_groups WHERE department_id = $1::uuid LIMIT 1`,
        [deptId],
      );
      pgGroupId = byDept.rows[0]?.id ?? null;
    }

    if (!pgGroupId) {
      const byNameOrSlug = await pool.query<{ id: string }>(
        `SELECT id FROM internal_groups WHERE LOWER(name) = LOWER($1) OR slug = $2 LIMIT 1`,
        [title, baseSlug],
      );
      pgGroupId = byNameOrSlug.rows[0]?.id ?? null;
    }

    if (!pgGroupId) {
      // Garante slug único se houver colisão acidental
      let candidateSlug = baseSlug;
      let suffix = 2;
      while (true) {
        const exists = await pool.query<{ id: string }>(
          `SELECT id FROM internal_groups WHERE slug = $1 LIMIT 1`,
          [candidateSlug],
        );
        if (!exists.rows.length) break;
        candidateSlug = `${baseSlug.slice(0, 88)}-${suffix++}`;
      }

      const visibility = groupKind === 'sector' ? 'public' : 'private';
      const icon = groupKind === 'sector' ? 'workspaces' : 'groups';
      const color = groupKind === 'sector' ? '#3b82f6' : '#8b5cf6';

      const createdGroup = await pool.query<{ id: string }>(
        `
        INSERT INTO internal_groups (
          name, slug, description, icon, color, department_id, visibility, position, created_by_id, updated_at
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, 50, $8, $9)
        RETURNING id
        `,
        [
          title,
          candidateSlug,
          groupKind === 'sector' ? `Mini-servidor do setor ${title}` : 'Grupo migrado do Chat Interno legado',
          icon,
          color,
          deptId,
          visibility,
          createdBy?.id ?? null,
          updatedAt,
        ],
      );
      pgGroupId = createdGroup.rows[0].id;
    }

    // Garante canal padrão #geral dentro do grupo
    const existingChan = await pool.query<{ id: string }>(
      `SELECT id FROM internal_group_channels WHERE group_id = $1::uuid ORDER BY is_default DESC, position ASC LIMIT 1`,
      [pgGroupId],
    );
    if (existingChan.rows[0]?.id) {
      pgChannelId = existingChan.rows[0].id;
    } else {
      const createdChan = await pool.query<{ id: string }>(
        `
        INSERT INTO internal_group_channels (group_id, name, slug, topic, is_default, position, created_by_id)
        VALUES ($1::uuid, 'geral', 'geral', $2, TRUE, 0, $3)
        RETURNING id
        `,
        [pgGroupId, `Canal principal de ${title}`, createdBy?.id ?? null],
      );
      pgChannelId = createdChan.rows[0].id;
    }

    // Membros do grupo
    for (const p of Array.isArray(g.participants) ? g.participants : []) {
      const member = await resolveOrCreateUser(p);
      if (!member) continue;
      const role = createdBy && member.id === createdBy.id ? 'owner' : 'member';
      await pool.query(
        `
        INSERT INTO internal_group_members (group_id, user_id, role)
        VALUES ($1::uuid, $2::uuid, $3)
        ON CONFLICT (group_id, user_id) DO NOTHING
        `,
        [pgGroupId, member.id, role],
      );
    }

    // Mensagens do grupo -> internal_group_messages (com UUID determinístico idempotente!)
    const msgs = Array.isArray(g.messages) ? g.messages : [];
    const lastReadByUser = new Map<string, Date>();
    const groupMsgUuidByLegacyId = new Map<string, string>();
    const pendingGroupReplies: Array<{ msgUuid: string; replyToLegacyId: string }> = [];

    for (let i = 0; i < msgs.length; i += MSG_BATCH_SIZE) {
      const chunk = msgs.slice(i, i + MSG_BATCH_SIZE);
      const values: unknown[] = [];
      const placeholders: string[] = [];

      for (let idx = 0; idx < chunk.length; idx++) {
        const m = chunk[idx];
        const legacyMsgId = m._id ? String(m._id) : `${legacyGroupId}_${i + idx}`;
        const msgUuid = deterministicUuid(`legacy_group_msg:${legacyGroupId}:${legacyMsgId}`);
        groupMsgUuidByLegacyId.set(legacyMsgId, msgUuid);

        const sender = await resolveOrCreateUser(m.senderId);
        const msgTs = normalizeDate(m.timestamp, updatedAt);

        if (m.replyToMessageId) {
          pendingGroupReplies.push({
            msgUuid,
            replyToLegacyId: String(m.replyToMessageId),
          });
        }

        // Registra último timestamp lido por cada usuário para internal_group_channel_reads
        const trackRead = (uid: string) => {
          const prev = lastReadByUser.get(uid);
          if (!prev || msgTs > prev) lastReadByUser.set(uid, msgTs);
        };
        if (sender?.id) trackRead(sender.id);
        if (Array.isArray(m.readBy)) {
          for (const readerRef of m.readBy) {
            const reader = await resolveOrCreateUser(readerRef);
            if (reader?.id) trackRead(reader.id);
          }
        }

        const offset = idx * GROUP_MSG_COLS;
        const rowPlaceholders: string[] = [];
        for (let col = 1; col <= GROUP_MSG_COLS; col++) {
          rowPlaceholders.push(`$${offset + col}`);
        }
        placeholders.push(`(${rowPlaceholders.join(', ')})`);

        values.push(
          msgUuid,
          pgGroupId,
          pgChannelId,
          sender?.id ?? null,
          sender?.username || normalizeString(m.senderId) || 'Equipe',
          sender?.department || '',
          m.message !== null && m.message !== undefined ? stripInvalidPgChars(String(m.message)) : '',
          normalizeString(m.type) || 'text',
          null, // media_storage_key
          normalizeString(m.fileLink),
          normalizeString(m.fileName),
          Number.isFinite(Number(m.width)) ? Number(m.width) : null,
          Number.isFinite(Number(m.height)) ? Number(m.height) : null,
          Boolean(m.edited),
          Boolean(m.deleted),
          msgTs,
        );
      }

      const insRes = await pool.query(
        `
        INSERT INTO internal_group_messages (
          id, group_id, channel_id, sender_id, sender_name, sender_department,
          body, type, media_storage_key, file_link, file_name, width, height,
          edited, deleted, timestamp
        ) VALUES ${placeholders.join(', ')}
        ON CONFLICT (id) DO NOTHING
        `,
        values,
      );
      migratedGroupMessages += insRes.rowCount ?? 0;
    }

    // Resolve replies dentro do grupo
    for (const pair of pendingGroupReplies) {
      const targetUuid = groupMsgUuidByLegacyId.get(pair.replyToLegacyId);
      if (!targetUuid) continue;
      const rRes = await pool.query(
        `
        UPDATE internal_group_messages
        SET reply_to_message_id = $2::uuid
        WHERE id = $1::uuid AND reply_to_message_id IS NULL
        `,
        [pair.msgUuid, targetUuid],
      );
      resolvedGroupReplies += rRes.rowCount ?? 0;
    }

    // Atualiza leituras do canal
    for (const [uid, ts] of lastReadByUser.entries()) {
      await pool.query(
        `
        INSERT INTO internal_group_channel_reads (channel_id, user_id, last_read_at)
        VALUES ($1::uuid, $2::uuid, $3)
        ON CONFLICT (channel_id, user_id) DO UPDATE SET
          last_read_at = GREATEST(internal_group_channel_reads.last_read_at, EXCLUDED.last_read_at)
        `,
        [pgChannelId, uid, ts],
      );
    }

    migratedGroups++;
  }

  log.success(
    `Chat Interno migrado! DMs: ${migratedDms} (${migratedDmMessages} msgs, ${resolvedDmReplies} replies, ${migratedDmReads} leituras) | Grupos: ${migratedGroups} (${migratedGroupMessages} novas msgs, ${resolvedGroupReplies} replies)`,
  );
}

async function main() {
  if (!env.mongo.uri) {
    log.fatal('MONGO_URI não configurada no .env.');
    process.exit(1);
  }

  await connectDatabase();
  await executeMigrations();

  const pool = getPool();
  const mongoClient = new MongoClient(env.mongo.uri);
  await mongoClient.connect();
  const db = mongoClient.db();
  log.success(`Conectado ao MongoDB legado: ${db.databaseName}`);

  try {
    await migrateInternalChats(db, pool);
  } finally {
    await mongoClient.close();
    await disconnectDatabase();
  }
}

if (require.main === module) {
  main().catch((error) => {
    log.fatal(`Falha na migração do Chat Interno: ${error?.message || String(error)}`, {
      stack: error?.stack,
    });
    process.exit(1);
  });
}
