import { getPool } from '@raymondfox/lite-orm';
import logger from '../../logger';
import { deleteKbStorageObjectSafe } from '../../utils/kb.util';
import { inboundMessagePipeline } from '../channels/inbound-message.pipeline';
import { syncCompaniesFromChamados } from '../chamados-companies.service';
import { ticketSlaNotifier } from '../ticket-sla-notifier.service';
import { workNotifications } from '../work-notifications.service';

const log = logger.scope('Scheduler');
const DEPARTMENT_REMINDER_MS = 2 * 60 * 1000;
const DEPARTMENT_AUTOCLOSE_MS = 5 * 60 * 1000;

class WorkspaceSchedulerService {
  private timers: Array<ReturnType<typeof setInterval>> = [];
  private started = false;
  private lastRuns: Record<string, string> = {};

  start(): void {
    if (this.started) return;
    if (process.env.SCHEDULER_ENABLED === 'false') {
      log.info('Scheduler desabilitado via SCHEDULER_ENABLED=false.');
      return;
    }
    this.started = true;

    // 1. Varredura de tarefas vencidas (a cada 30 min)
    const overdueTimer = setInterval(() => {
      void this.sweepOverdueTasks();
    }, 30 * 60 * 1000);
    overdueTimer.unref();
    this.timers.push(overdueTimer);

    // 2. Limpeza de mídias órfãs da KB e sessões revogadas antigas (a cada 6 horas)
    const cleanupTimer = setInterval(() => {
      void this.cleanupOrphansAndSessions();
    }, 6 * 60 * 60 * 1000);
    cleanupTimer.unref();
    this.timers.push(cleanupTimer);

    // 3. Sincronização diária de empresas/CNPJ com a API do Chamados (a cada 24 horas)
    const chamadosTimer = setInterval(() => {
      void this.syncChamadosDaily();
    }, 24 * 60 * 60 * 1000);
    chamadosTimer.unref();
    this.timers.push(chamadosTimer);

    // 4. Triagem de setor sem escolha: lembrete em 2 min e encerramento automático em 5 min (a cada 30s)
    const unassignedTimer = setInterval(() => {
      void this.sweepUnassignedDepartmentTickets();
    }, 30 * 1000);
    unassignedTimer.unref();
    this.timers.push(unassignedTimer);

    // 5. Alertas SLA via WhatsApp para tickets sem resposta (template 11 — a cada 60s)
    const slaTimer = setInterval(() => {
      void this.sweepUnansweredTicketsSla();
    }, 60 * 1000);
    slaTimer.unref();
    this.timers.push(slaTimer);

    // Executa varredura leve inicial 45s após o boot (sem atrasar inicialização)
    const initial = setTimeout(() => {
      void this.sweepOverdueTasks();
      void this.cleanupOrphansAndSessions();
      void this.sweepUnassignedDepartmentTickets();
      void this.sweepUnansweredTicketsSla();
    }, 45_000);
    initial.unref();

    log.info(
      'Workspace Scheduler iniciado (triagem setor 30s · SLA WhatsApp 60s · tarefas vencidas 30m · limpeza órfãos 6h · sync Chamados 24h).',
    );
  }

  stop(): void {
    for (const t of this.timers) clearInterval(t);
    this.timers = [];
    this.started = false;
  }

  getStatus() {
    return {
      status: this.started ? ('UP' as const) : ('DOWN' as const),
      lastRuns: this.lastRuns,
    };
  }

  async sweepOverdueTasks(): Promise<number> {
    try {
      const db = getPool();
      const res = await db.query<{
        id: string;
        taskCode: string;
        title: string;
        assignedToId: string | null;
        createdById: string | null;
        createdAt: Date;
      }>(
        `SELECT
           t.id,
           t.task_code AS "taskCode",
           t.title,
           t.assigned_to_id AS "assignedToId",
           t.created_by_id AS "createdById",
           t.created_at AS "createdAt"
         FROM tasks t
         WHERE t.status IN ('Novo', 'Ciência', 'Agendado')
           AND t.scheduled_date IS NOT NULL
           AND t.scheduled_date::date < CURRENT_DATE
           AND NOT EXISTS (
             SELECT 1
             FROM work_item_activities a
             WHERE a.entity_type = 'task'
               AND a.entity_id = t.id
               AND a.action_type = 'overdue'
               AND a.created_at >= t.updated_at
           )`,
      );

      for (const task of res.rows) {
        await workNotifications
          .recordActivityAndNotify({
            entityType: 'task',
            entityId: task.id,
            actionType: 'overdue',
            actorId: null,
            actorName: 'Sistema',
            message: 'Prazo agendado da tarefa venceu (status derivado: Vencido)',
            cardCode: task.taskCode,
            cardTitle: task.title,
            boardLabel: 'Tarefas',
            listLabel: 'Vencido',
            startedAt: task.createdAt,
            extraRecipientIds: [task.assignedToId, task.createdById],
          })
          .catch(() => undefined);
      }

      this.lastRuns['overdueTasks'] = new Date().toISOString();
      if (res.rows.length > 0) {
        log.info(`Notificações de tarefas vencidas disparadas: ${res.rows.length}`);
      }
      return res.rows.length;
    } catch (err: any) {
      log.warn(`Falha na varredura de tarefas vencidas: ${err?.message || String(err)}`);
      return 0;
    }
  }

  async cleanupOrphansAndSessions(): Promise<{ orphanMediaDeleted: number; sessionsDeleted: number }> {
    try {
      const db = getPool();

      const orphanRes = await db.query<{ id: string; storageKey: string }>(
        `SELECT id, storage_key AS "storageKey"
         FROM kb_media
         WHERE document_id IS NULL AND created_at < NOW() - INTERVAL '24 hours'
         LIMIT 100`,
      );

      for (const row of orphanRes.rows) {
        await db.query(`DELETE FROM kb_media WHERE id = $1::uuid`, [row.id]);
        await deleteKbStorageObjectSafe(row.storageKey);
      }

      const sessRes = await db.query(
        `DELETE FROM user_sessions
         WHERE (revoked_at IS NOT NULL AND revoked_at < NOW() - INTERVAL '30 days')
            OR (last_activity < NOW() - INTERVAL '90 days')`,
      );

      this.lastRuns['cleanup'] = new Date().toISOString();
      return {
        orphanMediaDeleted: orphanRes.rows.length,
        sessionsDeleted: sessRes.rowCount ?? 0,
      };
    } catch (err: any) {
      log.warn(`Falha na limpeza periódica: ${err?.message || String(err)}`);
      return { orphanMediaDeleted: 0, sessionsDeleted: 0 };
    }
  }

  async syncChamadosDaily(): Promise<void> {
    try {
      const result = await syncCompaniesFromChamados({ importMissing: false });
      this.lastRuns['chamadosSync'] = new Date().toISOString();
      log.info(
        `Sync diário Chamados: ${result.matched} correspondidas, ${result.updated} atualizadas, ${result.cnpjFilled} novos CNPJs.`,
      );
    } catch (err: any) {
      log.warn(`Falha no sync diário Chamados: ${err?.message || String(err)}`);
    }
  }

  async sweepUnansweredTicketsSla(): Promise<void> {
    try {
      await ticketSlaNotifier.sweepUnansweredTickets();
      this.lastRuns['unansweredTicketsSla'] = new Date().toISOString();
    } catch (err: any) {
      log.warn(`Falha na varredura SLA de tickets sem resposta: ${err?.message || String(err)}`);
    }
  }

  /**
   * Monitora atendimentos que chegaram sem setor selecionado (department = 'Aguardando'):
   * - Após 2 minutos sem selecionar o setor -> reenvia pergunta + menu de setores.
   * - Após 5 minutos sem selecionar o setor -> encerra automaticamente com mensagem padrão.
   */
  async sweepUnassignedDepartmentTickets(): Promise<{ reminded: number; closed: number }> {
    let reminded = 0;
    let closed = 0;
    try {
      const db = getPool();
      const res = await db.query<{
        id: string;
        channelId: string;
        openedAt: Date;
        unassignedDepartmentNotifiedAt: Date | null;
        lastInboundAt: Date | null;
      }>(
        `SELECT
           t.id,
           t.channel_id AS "channelId",
           t.opened_at AS "openedAt",
           t.unassigned_department_notified_at AS "unassignedDepartmentNotifiedAt",
           (
             SELECT MAX(m.timestamp)
             FROM messages m
             WHERE m.ticket_id = t.id
               AND m.direction = 'inbound'
               AND m.deleted = FALSE
           ) AS "lastInboundAt"
         FROM tickets t
         INNER JOIN channels ch ON ch.id = t.channel_id AND ch.is_active = TRUE
         WHERE t.status = 'Aguardando'
           AND t.is_hibernated = FALSE
           AND t.accepted_by_id IS NULL
           AND (t.department_id IS NULL OR LOWER(COALESCE(t.department, '')) IN ('', 'aguardando'))
           AND EXISTS (
             SELECT 1
             FROM bot_menu_options bmo
             WHERE bmo.is_enabled = TRUE
               AND (bmo.channel_id = t.channel_id OR bmo.channel_id IS NULL)
           )`,
      );

      const nowMs = Date.now();

      for (const row of res.rows) {
        const refDate = row.lastInboundAt || row.openedAt;
        const refMs = refDate ? new Date(refDate).getTime() : 0;
        if (!refMs || Number.isNaN(refMs)) continue;

        const elapsedMs = Math.max(0, nowMs - refMs);

        if (elapsedMs >= DEPARTMENT_AUTOCLOSE_MS) {
          const didClose = await inboundMessagePipeline.autoCloseUnassignedDepartmentTicket(row.id);
          if (didClose) closed += 1;
          continue;
        }

        if (elapsedMs >= DEPARTMENT_REMINDER_MS && !row.unassignedDepartmentNotifiedAt) {
          const claim = await db.query<{ id: string }>(
            `UPDATE tickets
             SET unassigned_department_notified_at = NOW()
             WHERE id = $1::uuid
               AND unassigned_department_notified_at IS NULL
               AND status = 'Aguardando'
               AND accepted_by_id IS NULL
               AND (department_id IS NULL OR LOWER(COALESCE(department, '')) IN ('', 'aguardando'))
             RETURNING id`,
            [row.id],
          );

          if (claim.rows.length > 0) {
            const didRemind = await inboundMessagePipeline
              .sendUnassignedDepartmentReminder(row.id)
              .catch(() => false);
            if (didRemind) reminded += 1;
          }
        }
      }

      this.lastRuns['unassignedDepartmentSweep'] = new Date().toISOString();
      if (reminded > 0 || closed > 0) {
        log.info(`Triagem sem setor: ${reminded} lembrete(s) de 2m enviado(s), ${closed} encerrado(s) por timeout de 5m.`);
      }
      return { reminded, closed };
    } catch (err: any) {
      log.warn(`Falha na varredura de tickets sem setor: ${err?.message || String(err)}`);
      return { reminded, closed };
    }
  }
}

export const workspaceScheduler = new WorkspaceSchedulerService();
