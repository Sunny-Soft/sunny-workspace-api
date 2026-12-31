import { getPool } from '@raymondfox/lite-orm';
import { DevPriority } from '../../entities';
import { socketEmitter } from '../../services/realtime/socket-emitter.service';
import { httpError } from '../../utils/http-error.util';

export interface PriorityDeadlineRule {
  priority: DevPriority;
  label: string;
  days: number;
  color: string;
  description: string;
  sortOrder: number;
  updatedBy?: string;
  updatedAt?: string | Date;
}

export const DEFAULT_PRIORITY_DEADLINES: PriorityDeadlineRule[] = [
  {
    priority: 'urgent',
    label: 'Urgente',
    days: 2,
    color: '#ef4444',
    description: 'Correções críticas ou bloqueios em produção',
    sortOrder: 0,
  },
  {
    priority: 'high',
    label: 'Alta',
    days: 4,
    color: '#f97316',
    description: 'Demandas prioritárias com impacto relevante',
    sortOrder: 1,
  },
  {
    priority: 'medium',
    label: 'Média',
    days: 15,
    color: '#3b82f6',
    description: 'Melhorias e correções de fluxo normal',
    sortOrder: 2,
  },
  {
    priority: 'low',
    label: 'Baixa',
    days: 30,
    color: '#64748b',
    description: 'Ajustes cosméticos e melhorias de longo prazo',
    sortOrder: 3,
  },
];

const VALID_PRIORITIES = new Set<DevPriority>(['urgent', 'high', 'medium', 'low']);

export function addDaysToIsoDate(baseDate: Date | string, days: number): string {
  const base = baseDate instanceof Date ? new Date(baseDate.getTime()) : new Date(baseDate);
  const safeBase = Number.isNaN(base.getTime()) ? new Date() : base;
  const target = new Date(
    Date.UTC(safeBase.getUTCFullYear(), safeBase.getUTCMonth(), safeBase.getUTCDate() + Math.max(1, Math.floor(days))),
  );
  return target.toISOString().slice(0, 10);
}

export default class DevPriorityDeadlineUseCase {
  async list(): Promise<PriorityDeadlineRule[]> {
    try {
      const res = await getPool().query<PriorityDeadlineRule>(
        `SELECT
           priority,
           label,
           days,
           color,
           description,
           sort_order AS "sortOrder",
           updated_by AS "updatedBy",
           updated_at AS "updatedAt"
         FROM dev_priority_deadlines
         ORDER BY sort_order ASC`,
      );
      if (res.rows.length > 0) {
        return res.rows;
      }
    } catch {
      // Fallback caso a tabela ainda não tenha sido migrada
    }
    return DEFAULT_PRIORITY_DEADLINES.map((item) => ({ ...item }));
  }

  async getDaysForPriority(priority: DevPriority): Promise<number> {
    const rules = await this.list();
    const found = rules.find((r) => r.priority === priority);
    if (found) return found.days;
    const def = DEFAULT_PRIORITY_DEADLINES.find((r) => r.priority === priority);
    return def?.days ?? 15;
  }

  async calculateDueDateIso(priority: DevPriority, baseDate: Date | string = new Date()): Promise<string> {
    const days = await this.getDaysForPriority(priority);
    return addDaysToIsoDate(baseDate, days);
  }

  async updateAll(
    items: Array<{ priority: DevPriority; days: number; description?: string; label?: string; color?: string }>,
    actorUsername: string,
  ): Promise<PriorityDeadlineRule[]> {
    if (!Array.isArray(items) || items.length === 0) {
      throw httpError(400, 'Informe ao menos uma prioridade para atualizar.', 'PRIORITY_DEADLINES_EMPTY');
    }

    const db = getPool();
    for (const item of items) {
      if (!VALID_PRIORITIES.has(item.priority)) {
        throw httpError(400, `Prioridade inválida: ${String(item.priority)}`, 'INVALID_PRIORITY');
      }
      const days = Math.floor(Number(item.days));
      if (!Number.isFinite(days) || days < 1 || days > 3650) {
        throw httpError(
          400,
          `O prazo em dias para ${item.priority} deve estar entre 1 e 3650.`,
          'INVALID_DEADLINE_DAYS',
        );
      }

      const def = DEFAULT_PRIORITY_DEADLINES.find((d) => d.priority === item.priority)!;
      const label = (item.label || def.label).trim() || def.label;
      const color = (item.color || def.color).trim() || def.color;
      const description =
        item.description !== undefined ? String(item.description).trim() : def.description;

      await db.query(
        `INSERT INTO dev_priority_deadlines (priority, label, days, color, description, sort_order, updated_by)
         VALUES ($1, $2, $3, $4, $5, $6, $7)
         ON CONFLICT (priority) DO UPDATE SET
           label = EXCLUDED.label,
           days = EXCLUDED.days,
           color = EXCLUDED.color,
           description = EXCLUDED.description,
           updated_by = EXCLUDED.updated_by,
           updated_at = NOW()`,
        [item.priority, label, days, color, description, def.sortOrder, actorUsername],
      );
    }

    const updated = await this.list();
    socketEmitter.emitToTickets('dev:priority-deadlines-updated', updated);
    return updated;
  }
}
