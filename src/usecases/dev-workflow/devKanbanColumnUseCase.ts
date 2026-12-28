import { getDatabase, getPool } from '@raymondfox/lite-orm';
import slugify from 'slugify';
import { socketEmitter } from '../../services/realtime/socket-emitter.service';
import { httpError } from '../../utils/http-error.util';

export interface DevKanbanColumnItem {
  id: string;
  title: string;
  shortTitle: string;
  accent: string;
  wipLimit: number | null;
  isDone: boolean;
  isFinalHidden: boolean;
  position: number;
  createdAt?: string;
  updatedAt?: string;
}

const DEFAULT_COLUMNS: Array<Omit<DevKanbanColumnItem, 'createdAt' | 'updatedAt'>> = [
  { id: 'backlog', title: 'Backlog', shortTitle: 'Backlog', accent: '#64748b', wipLimit: null, isDone: false, isFinalHidden: false, position: 0 },
  { id: 'backlog_refinado', title: 'Backlog Refinado', shortTitle: 'Refinado', accent: '#f59e0b', wipLimit: null, isDone: false, isFinalHidden: false, position: 1 },
  { id: 'em_progresso', title: 'Em progresso - Ongoing', shortTitle: 'Em progresso', accent: '#3b82f6', wipLimit: 10, isDone: false, isFinalHidden: false, position: 2 },
  { id: 'pausado', title: 'Pausado', shortTitle: 'Pausado', accent: '#94a3b8', wipLimit: null, isDone: false, isFinalHidden: false, position: 3 },
  { id: 'a_testar', title: 'A Testar', shortTitle: 'A Testar', accent: '#eab308', wipLimit: 15, isDone: false, isFinalHidden: false, position: 4 },
  { id: 'em_teste', title: 'Em teste - In test', shortTitle: 'Em teste', accent: '#f97316', wipLimit: null, isDone: false, isFinalHidden: false, position: 5 },
  { id: 'a_liberar', title: 'A liberar - Deploy / Revisar Manuais', shortTitle: 'A liberar', accent: '#a855f7', wipLimit: null, isDone: false, isFinalHidden: false, position: 6 },
  { id: 'em_producao', title: 'Em Produção - Done', shortTitle: 'Em Produção', accent: '#10b981', wipLimit: null, isDone: true, isFinalHidden: false, position: 7 },
  { id: 'conferido', title: 'Conferido', shortTitle: 'Conferido', accent: '#14b8a6', wipLimit: null, isDone: true, isFinalHidden: true, position: 8 },
  { id: 'entregas_versoes', title: 'Entregas / Versões', shortTitle: 'Entregas', accent: '#06b6d4', wipLimit: null, isDone: true, isFinalHidden: true, position: 9 },
];

function sanitizeHexColor(input: unknown, fallback = '#64748b'): string {
  const val = typeof input === 'string' ? input.trim() : '';
  if (/^#[0-9a-fA-F]{6}$/.test(val)) return val;
  return fallback;
}

function buildColumnSlug(title: string): string {
  const raw = slugify(title, { lower: true, strict: true, replacement: '_' })
    .replace(/^_+|_+$/g, '')
    .slice(0, 48);
  return raw || `col_${Date.now().toString(36)}`;
}

export default class DevKanbanColumnUseCase {
  async list(): Promise<DevKanbanColumnItem[]> {
    const db = getPool();
    const res = await db.query<DevKanbanColumnItem>(
      `SELECT
         id,
         title,
         short_title AS "shortTitle",
         accent,
         wip_limit AS "wipLimit",
         is_done AS "isDone",
         is_final_hidden AS "isFinalHidden",
         position,
         created_at AS "createdAt",
         updated_at AS "updatedAt"
       FROM dev_kanban_columns
       ORDER BY position ASC, created_at ASC`,
    );
    if (res.rows.length > 0) return res.rows;
    return DEFAULT_COLUMNS;
  }

  async getById(id: string): Promise<DevKanbanColumnItem | null> {
    const db = getPool();
    const res = await db.query<DevKanbanColumnItem>(
      `SELECT
         id,
         title,
         short_title AS "shortTitle",
         accent,
         wip_limit AS "wipLimit",
         is_done AS "isDone",
         is_final_hidden AS "isFinalHidden",
         position,
         created_at AS "createdAt",
         updated_at AS "updatedAt"
       FROM dev_kanban_columns
       WHERE id = $1
       LIMIT 1`,
      [id],
    );
    return res.rows[0] || null;
  }

  async getMap(): Promise<Map<string, DevKanbanColumnItem>> {
    const columns = await this.list();
    return new Map(columns.map((c) => [c.id, c]));
  }

  async getDefaultColumnId(): Promise<string> {
    const columns = await this.list();
    const backlog = columns.find((c) => c.id === 'backlog');
    return backlog?.id || columns[0]?.id || 'backlog';
  }

  async create(input: {
    title: string;
    shortTitle?: string;
    accent?: string;
    wipLimit?: number | null;
    isDone?: boolean;
    isFinalHidden?: boolean;
  }): Promise<DevKanbanColumnItem> {
    const title = (input.title || '').trim();
    if (!title) throw httpError(400, 'Informe o nome da coluna.', 'COLUMN_TITLE_REQUIRED');
    if (title.length > 120) {
      throw httpError(400, 'O nome da coluna deve ter no máximo 120 caracteres.', 'COLUMN_TITLE_TOO_LONG');
    }

    const db = getPool();
    const baseSlug = buildColumnSlug(title);
    let candidateId = baseSlug;
    let suffix = 2;

    while (true) {
      const exists = await db.query<{ id: string }>(
        `SELECT id FROM dev_kanban_columns WHERE id = $1 LIMIT 1`,
        [candidateId],
      );
      if (exists.rows.length === 0) break;
      candidateId = `${baseSlug.slice(0, 56)}_${suffix}`;
      suffix += 1;
    }

    const maxPosRes = await db.query<{ maxPos: number }>(
      `SELECT COALESCE(MAX(position), -1)::int AS "maxPos" FROM dev_kanban_columns`,
    );
    const nextPosition = (maxPosRes.rows[0]?.maxPos ?? -1) + 1;

    const shortTitle = (input.shortTitle || title).trim().slice(0, 60);
    const accent = sanitizeHexColor(input.accent, '#6366f1');
    const wipLimit =
      input.wipLimit !== undefined && input.wipLimit !== null && Number(input.wipLimit) > 0
        ? Math.floor(Number(input.wipLimit))
        : null;
    const isDone = Boolean(input.isDone);
    const isFinalHidden = Boolean(input.isFinalHidden);

    const res = await db.query<DevKanbanColumnItem>(
      `INSERT INTO dev_kanban_columns (id, title, short_title, accent, wip_limit, is_done, is_final_hidden, position)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
       RETURNING
         id,
         title,
         short_title AS "shortTitle",
         accent,
         wip_limit AS "wipLimit",
         is_done AS "isDone",
         is_final_hidden AS "isFinalHidden",
         position,
         created_at AS "createdAt",
         updated_at AS "updatedAt"`,
      [candidateId, title, shortTitle, accent, wipLimit, isDone, isFinalHidden, nextPosition],
    );

    const created = res.rows[0];
    socketEmitter.emitToTickets('dev:columns-updated', { action: 'created', column: created });
    return created;
  }

  async update(
    id: string,
    input: Partial<{
      title: string;
      shortTitle: string;
      accent: string;
      wipLimit: number | null;
      isDone: boolean;
      isFinalHidden: boolean;
      position: number;
    }>,
  ): Promise<DevKanbanColumnItem> {
    const existing = await this.getById(id);
    if (!existing) throw httpError(404, 'Coluna não encontrada.', 'COLUMN_NOT_FOUND');

    const title = input.title !== undefined ? input.title.trim() : existing.title;
    if (!title) throw httpError(400, 'O nome da coluna não pode ficar vazio.', 'COLUMN_TITLE_REQUIRED');
    if (title.length > 120) {
      throw httpError(400, 'O nome da coluna deve ter no máximo 120 caracteres.', 'COLUMN_TITLE_TOO_LONG');
    }

    const shortTitle =
      input.shortTitle !== undefined
        ? input.shortTitle.trim().slice(0, 60) || title.slice(0, 60)
        : input.title !== undefined
          ? title.slice(0, 60)
          : existing.shortTitle;

    const accent =
      input.accent !== undefined ? sanitizeHexColor(input.accent, existing.accent) : existing.accent;

    let wipLimit = existing.wipLimit;
    if (input.wipLimit !== undefined) {
      wipLimit =
        input.wipLimit !== null && Number(input.wipLimit) > 0
          ? Math.floor(Number(input.wipLimit))
          : null;
    }

    const isDone = input.isDone !== undefined ? Boolean(input.isDone) : existing.isDone;
    const isFinalHidden =
      input.isFinalHidden !== undefined ? Boolean(input.isFinalHidden) : existing.isFinalHidden;
    const position =
      input.position !== undefined && Number.isFinite(Number(input.position))
        ? Math.max(0, Math.floor(Number(input.position)))
        : existing.position;

    const db = getPool();
    const res = await db.query<DevKanbanColumnItem>(
      `UPDATE dev_kanban_columns
       SET title = $2,
           short_title = $3,
           accent = $4,
           wip_limit = $5,
           is_done = $6,
           is_final_hidden = $7,
           position = $8
       WHERE id = $1
       RETURNING
         id,
         title,
         short_title AS "shortTitle",
         accent,
         wip_limit AS "wipLimit",
         is_done AS "isDone",
         is_final_hidden AS "isFinalHidden",
         position,
         created_at AS "createdAt",
         updated_at AS "updatedAt"`,
      [id, title, shortTitle, accent, wipLimit, isDone, isFinalHidden, position],
    );

    const updated = res.rows[0];
    socketEmitter.emitToTickets('dev:columns-updated', { action: 'updated', column: updated });
    socketEmitter.emitToTickets('dev-request:updated', { columnId: id });
    return updated;
  }

  async remove(id: string, moveCardsToColumnId?: string | null): Promise<{ deleted: true; movedCards: number }> {
    const columns = await this.list();
    const existing = columns.find((c) => c.id === id);
    if (!existing) throw httpError(404, 'Coluna não encontrada.', 'COLUMN_NOT_FOUND');

    if (columns.length <= 1) {
      throw httpError(400, 'Não é possível excluir a última coluna do quadro.', 'LAST_COLUMN_CANNOT_DELETE');
    }

    const db = getPool();
    const countRes = await db.query<{ count: number }>(
      `SELECT COUNT(*)::int AS count FROM developments WHERE status = $1`,
      [id],
    );
    const cardsCount = countRes.rows[0]?.count ?? 0;

    let targetColumn: DevKanbanColumnItem | undefined;
    if (cardsCount > 0) {
      if (!moveCardsToColumnId || moveCardsToColumnId === id) {
        throw httpError(
          400,
          `Esta coluna possui ${cardsCount} cartão(ões). Selecione outra coluna de destino antes de excluir.`,
          'COLUMN_HAS_CARDS',
        );
      }
      targetColumn = columns.find((c) => c.id === moveCardsToColumnId);
      if (!targetColumn) {
        throw httpError(400, 'Coluna de destino inválida.', 'INVALID_TARGET_COLUMN');
      }
    }

    await getDatabase().transaction(async (client) => {
      if (cardsCount > 0 && targetColumn) {
        await client.query(
          `UPDATE developments
           SET status = $2,
               completed_at = CASE WHEN $3::boolean AND completed_at IS NULL THEN NOW() ELSE completed_at END
           WHERE status = $1`,
          [id, targetColumn.id, targetColumn.isDone],
        );

        if (targetColumn.isDone) {
          await client.query(
            `UPDATE dev_requests
             SET status = 'concluida'
             WHERE development_id IN (SELECT id FROM developments WHERE status = $1)
               AND status = 'aprovada'`,
            [targetColumn.id],
          );
        }
      }

      await client.query(`DELETE FROM dev_kanban_columns WHERE id = $1`, [id]);
    });

    socketEmitter.emitToTickets('dev:columns-updated', { action: 'deleted', columnId: id });
    if (cardsCount > 0) {
      socketEmitter.emitToTickets('dev:updated', { movedFromColumnId: id, targetColumnId: targetColumn?.id });
      socketEmitter.emitToTickets('dev-request:updated', { movedFromColumnId: id });
    }

    return { deleted: true, movedCards: cardsCount };
  }
}
