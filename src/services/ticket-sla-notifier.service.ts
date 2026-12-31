import { getPool } from '@raymondfox/lite-orm';
import { Client, Company, Ticket } from '../entities';
import { env } from '../config/env';
import { acquireRedisLock } from '../infra/redis';
import logger from '../logger';
import { isOutsideBusinessHours } from './business-hours.service';
import {
  buildNewSectorTicketNotifierPayload,
  buildUnansweredTicketNotifierPayload,
  formatNotifierPhoneDisplay,
  sendNotifierTemplate,
} from './notifier.service';
import { presenceStore } from './realtime/socket-emitter.service';

const log = logger.scope('TicketSlaNotifier');

const NOTIFY_INTERVALS_MS = [
  10 * 60 * 1000, // nível 0 = 10 min
  20 * 60 * 1000, // nível 1 = 20 min
  30 * 60 * 1000, // nível 2 = 30 min
  60 * 60 * 1000, // nível 3 = 1 hora (depois +1 por hora cheia)
];

function formatElapsedPtBr(ms: number): string {
  if (ms >= 24 * 60 * 60 * 1000) return `${Math.floor(ms / (24 * 60 * 60 * 1000))} dia(s)`;
  if (ms >= 60 * 60 * 1000) return `${Math.floor(ms / (60 * 60 * 1000))} hora(s)`;
  if (ms >= 60 * 1000) return `${Math.floor(ms / (60 * 1000))} minuto(s)`;
  return `${Math.floor(ms / 1000)} segundo(s)`;
}

function getNotifyLevel(elapsedMs: number): number | null {
  if (elapsedMs >= NOTIFY_INTERVALS_MS[3]) {
    const hours = Math.floor(elapsedMs / NOTIFY_INTERVALS_MS[3]);
    return 3 + hours - 1;
  }
  if (elapsedMs >= NOTIFY_INTERVALS_MS[2]) return 2;
  if (elapsedMs >= NOTIFY_INTERVALS_MS[1]) return 1;
  if (elapsedMs >= NOTIFY_INTERVALS_MS[0]) return 0;
  return null;
}

interface NotifiableUserRow {
  id: string;
  username: string;
  department: string;
  phoneNumber: string;
  whatsappEnabled: boolean;
  notifyOnDuty: boolean;
  notifyOnBusinessHours: boolean;
}

async function fetchWhatsappNotifiableUsers(
  department: string,
  isOnDutyPeriod: boolean,
): Promise<NotifiableUserRow[]> {
  const db = getPool();
  if (isOnDutyPeriod) {
    const res = await db.query<NotifiableUserRow>(
      `SELECT
         id,
         username,
         department,
         phone_number AS "phoneNumber",
         whatsapp_enabled AS "whatsappEnabled",
         notify_on_duty AS "notifyOnDuty",
         notify_on_business_hours AS "notifyOnBusinessHours"
       FROM users
       WHERE is_active = TRUE
         AND whatsapp_enabled = TRUE
         AND COALESCE(TRIM(phone_number), '') <> ''
         AND (
           notify_on_duty = TRUE
           OR (LOWER(COALESCE(department, '')) = LOWER($1) AND notify_on_business_hours = TRUE)
         )`,
      [department],
    );
    return res.rows;
  }

  const res = await db.query<NotifiableUserRow>(
    `SELECT
       id,
       username,
       department,
       phone_number AS "phoneNumber",
       whatsapp_enabled AS "whatsappEnabled",
       notify_on_duty AS "notifyOnDuty",
       notify_on_business_hours AS "notifyOnBusinessHours"
     FROM users
     WHERE is_active = TRUE
       AND whatsapp_enabled = TRUE
       AND notify_on_business_hours = TRUE
       AND COALESCE(TRIM(phone_number), '') <> ''
       AND LOWER(COALESCE(department, '')) = LOWER($1)`,
    [department],
  );
  return res.rows;
}

export const ticketSlaNotifier = {
  /**
   * Template 10: notifica via WhatsApp quando um atendimento entra em um setor
   * (seleção no menu do bot ou transferência).
   */
  async notifyNewSectorTicket(params: {
    ticket: Pick<Ticket, 'id' | 'department' | 'phoneNumber' | 'contactIdentifier'>;
    client?: Pick<Client, 'name' | 'pushname' | 'phone'> | null;
    company?: Pick<Company, 'tradeName' | 'name'> | null;
    trigger?: 'department_selected' | 'transferred';
  }): Promise<number> {
    if (!env.notifier.enabled || !env.notifier.secret) return 0;

    const dept = (params.ticket.department || '').trim();
    if (!dept || dept.toLowerCase() === 'aguardando') return 0;

    const isOnDutyPeriod = await isOutsideBusinessHours();
    const users = await fetchWhatsappNotifiableUsers(dept, isOnDutyPeriod);
    if (users.length === 0) return 0;

    const clientPhoneRaw =
      params.client?.phone || params.ticket.phoneNumber || params.ticket.contactIdentifier || '';
    const clientName =
      params.client?.name || params.client?.pushname || formatNotifierPhoneDisplay(clientPhoneRaw);
    const companyName = params.company?.tradeName || params.company?.name || 'Nao vinculada';

    let sentCount = 0;
    for (const user of users) {
      const shouldNotifyOnDuty = user.whatsappEnabled && isOnDutyPeriod && user.notifyOnDuty;
      const shouldNotifyOnBusinessHours =
        user.whatsappEnabled &&
        user.department.toLowerCase() === dept.toLowerCase() &&
        user.notifyOnBusinessHours;

      if (!shouldNotifyOnDuty && !shouldNotifyOnBusinessHours) continue;

      // Em horário comercial, evita disparar WhatsApp se o atendente já está com o ticket aberto e focado
      if (!isOnDutyPeriod && presenceStore.isUserViewingTicket(user.id, params.ticket.id)) {
        continue;
      }

      const reason = shouldNotifyOnDuty
        ? 'Novo atendimento no plantão'
        : params.trigger === 'transferred'
          ? 'Atendimento transferido para o setor'
          : 'Novo atendimento no setor';

      const ok = await sendNotifierTemplate(
        buildNewSectorTicketNotifierPayload({
          phoneNumber: user.phoneNumber,
          reason,
          userName: user.username,
          department: dept,
          companyName,
          clientName,
          clientPhone: formatNotifierPhoneDisplay(clientPhoneRaw),
        }),
        {
          dedupeKey: `t10:${params.ticket.id}:${dept.toLowerCase()}:${user.id}`,
          dedupeTtlSeconds: 90,
        },
      );
      if (ok) sentCount += 1;
    }

    return sentCount;
  },

  /**
   * Template 11: varredura periódica de tickets aguardando resposta humana
   * (10m, 20m, 30m, 1h e depois a cada hora cheia).
   */
  async sweepUnansweredTickets(): Promise<{ checked: number; notifiedTickets: number; sentMessages: number }> {
    if (!env.notifier.enabled || !env.notifier.secret) {
      return { checked: 0, notifiedTickets: 0, sentMessages: 0 };
    }

    const sweepLock = await acquireRedisLock('scheduler:lock:sla-sweep', 50);
    if (!sweepLock) {
      return { checked: 0, notifiedTickets: 0, sentMessages: 0 };
    }

    const db = getPool();
    const res = await db.query<{
      id: string;
      code: number;
      department: string;
      phoneNumber: string | null;
      contactIdentifier: string | null;
      notifiedLevels: number[] | null;
      clientName: string | null;
      clientPushname: string | null;
      clientPhone: string | null;
      companyTradeName: string | null;
      companyName: string | null;
      lastUnansweredInboundAt: Date | null;
    }>(
      `SELECT
         t.id,
         t.code,
         t.department,
         t.phone_number AS "phoneNumber",
         t.contact_identifier AS "contactIdentifier",
         t.notified_levels AS "notifiedLevels",
         c.name AS "clientName",
         c.pushname AS "clientPushname",
         c.phone AS "clientPhone",
         co.trade_name AS "companyTradeName",
         co.name AS "companyName",
         li.last_inbound_at AS "lastUnansweredInboundAt"
       FROM tickets t
       INNER JOIN clients c ON c.id = t.client_id
       LEFT JOIN companies co ON co.id = t.company_id
       CROSS JOIN LATERAL (
         SELECT MAX(m.timestamp) AS last_inbound_at
         FROM messages m
         WHERE m.ticket_id = t.id
           AND m.direction = 'inbound'
           AND m.deleted = FALSE
       ) li
       LEFT JOIN LATERAL (
         SELECT MAX(m2.timestamp) AS last_human_outbound_at
         FROM messages m2
         WHERE m2.ticket_id = t.id
           AND m2.direction = 'outbound'
           AND m2.visibility = 'public'
           AND m2.deleted = FALSE
           AND COALESCE(m2.bot_message_key, '') = ''
       ) lo ON TRUE
       WHERE t.status IN ('Aguardando', 'Atendendo')
         AND t.is_hibernated = FALSE
         AND COALESCE(TRIM(t.department), '') <> ''
         AND LOWER(t.department) NOT IN ('aguardando', 'desconhecido')
         AND li.last_inbound_at IS NOT NULL
         AND (lo.last_human_outbound_at IS NULL OR li.last_inbound_at > lo.last_human_outbound_at)`,
    );

    const nowMs = Date.now();
    const isOnDutyPeriod = await isOutsideBusinessHours();
    const usersByDeptCache = new Map<string, NotifiableUserRow[]>();

    let notifiedTickets = 0;
    let sentMessages = 0;

    for (const row of res.rows) {
      if (!row.lastUnansweredInboundAt) continue;
      const elapsedMs = Math.max(0, nowMs - new Date(row.lastUnansweredInboundAt).getTime());
      const level = getNotifyLevel(elapsedMs);
      if (level === null) continue;

      const alreadyNotified = Array.isArray(row.notifiedLevels) && row.notifiedLevels.includes(level);
      if (alreadyNotified) continue;

      // Lock atômico no Redis + atualização condicional no Postgres para impedir disparo duplicado
      const levelLock = await acquireRedisLock(`sla:ticket:${row.id}:lvl:${level}`, 7200);
      if (!levelLock) continue;

      const claim = await db.query<{ id: string }>(
        `UPDATE tickets
         SET notified_levels = array_append(COALESCE(notified_levels, ARRAY[]::smallint[]), $2::smallint),
             updated_at = NOW()
         WHERE id = $1::uuid
           AND NOT ($2::smallint = ANY(COALESCE(notified_levels, ARRAY[]::smallint[])))
         RETURNING id`,
        [row.id, level],
      );
      if (claim.rows.length === 0) continue;

      const deptKey = row.department.toLowerCase();
      let users = usersByDeptCache.get(deptKey);
      if (!users) {
        users = await fetchWhatsappNotifiableUsers(row.department, isOnDutyPeriod);
        usersByDeptCache.set(deptKey, users);
      }
      if (users.length === 0) continue;

      const clientLabel =
        row.companyTradeName ||
        row.companyName ||
        row.clientName ||
        row.clientPushname ||
        formatNotifierPhoneDisplay(row.clientPhone || row.phoneNumber || row.contactIdentifier);
      const elapsedLabel = formatElapsedPtBr(elapsedMs);

      let ticketSentAny = false;
      for (const user of users) {
        const shouldNotifyOnDuty = user.whatsappEnabled && isOnDutyPeriod && user.notifyOnDuty;
        const shouldNotifyOnBusinessHours =
          user.whatsappEnabled &&
          user.department.toLowerCase() === deptKey &&
          user.notifyOnBusinessHours;

        if (!shouldNotifyOnDuty && !shouldNotifyOnBusinessHours) continue;

        if (!isOnDutyPeriod && presenceStore.isUserViewingTicket(user.id, row.id)) {
          continue;
        }

        const ok = await sendNotifierTemplate(
          buildUnansweredTicketNotifierPayload({
            phoneNumber: user.phoneNumber,
            userName: user.username,
            clientName: clientLabel,
            elapsedTime: elapsedLabel,
            department: row.department,
          }),
          {
            dedupeKey: `t11:${row.id}:lvl:${level}:${user.id}`,
            dedupeTtlSeconds: 3600,
          },
        );
        if (ok) {
          sentMessages += 1;
          ticketSentAny = true;
        }
      }

      if (ticketSentAny) {
        notifiedTickets += 1;
      }
    }

    if (notifiedTickets > 0) {
      log.info(
        `SLA WhatsApp: ${notifiedTickets} ticket(s) notificado(s), ${sentMessages} mensagem(ns) enviada(s).`,
      );
    }

    return {
      checked: res.rows.length,
      notifiedTickets,
      sentMessages,
    };
  },

  /**
   * Reseta os níveis notificados de um ticket quando um atendente envia uma resposta humana.
   */
  async resetTicketSlaLevels(ticketId: string): Promise<void> {
    if (!ticketId) return;
    await getPool()
      .query(
        `UPDATE tickets
         SET notified_levels = ARRAY[]::smallint[]
         WHERE id = $1::uuid
           AND COALESCE(array_length(notified_levels, 1), 0) > 0`,
        [ticketId],
      )
      .catch(() => undefined);
  },
};
