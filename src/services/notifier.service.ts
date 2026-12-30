import { env } from '../config/env';
import { acquireRedisLock } from '../infra/redis';
import logger from '../logger';

const log = logger.scope('Notifier');

export const NOTIFIER_TEMPLATE_CODES = {
  newSectorTicket: '10',
  unansweredTicket: '11',
} as const;

export interface NotifierTemplatePayload {
  origin: string;
  reason: string;
  phoneNumber: string;
  messageType: 'template';
  templateCode: string;
  data: Record<string, string>;
}

export interface NewSectorTicketNotifierParams {
  phoneNumber: string;
  reason: string;
  userName?: string | null;
  department?: string | null;
  companyName?: string | null;
  clientName?: string | null;
  clientPhone?: string | null;
}

export interface UnansweredTicketNotifierParams {
  phoneNumber: string;
  userName?: string | null;
  clientName?: string | null;
  elapsedTime?: string | null;
  department?: string | null;
}

function normalizeNotifierValue(value: string | null | undefined, fallback: string): string {
  if (typeof value === 'string' && value.trim()) {
    return value.trim();
  }
  return fallback;
}

function resolveNotifierSendUrl(): string {
  const base = env.notifier.url;
  if (!base) return 'https://api.notifier.sunnysoft.com.br/send';
  return base.endsWith('/send') ? base : `${base}/send`;
}

export function formatNotifierPhoneDisplay(phone?: string | null): string {
  if (!phone) return 'Nao informado';
  const cleanedPhone = phone.replace(/@(c\.us|s\.whatsapp\.net|lid)$/i, '').replace(/\D/g, '');
  const normalizedPhone =
    cleanedPhone.startsWith('55') && cleanedPhone.length > 11 ? cleanedPhone.slice(2) : cleanedPhone;

  if (normalizedPhone.length < 10) {
    return phone.replace(/@(c\.us|s\.whatsapp\.net|lid)$/i, '');
  }

  const ddd = normalizedPhone.slice(0, 2);
  const number = normalizedPhone.slice(2);

  if (number.length === 8) {
    return `(${ddd}) ${number.replace(/(\d{4})(\d{4})/, '$1-$2')}`;
  }

  if (number.length === 9) {
    return `(${ddd}) ${number.replace(/(\d{5})(\d{4})/, '$1-$2')}`;
  }

  return phone.replace(/@(c\.us|s\.whatsapp\.net|lid)$/i, '');
}

export function buildNewSectorTicketNotifierPayload(
  params: NewSectorTicketNotifierParams,
): NotifierTemplatePayload {
  return {
    origin: env.notifier.origin,
    reason: params.reason,
    phoneNumber: params.phoneNumber,
    messageType: 'template',
    templateCode: NOTIFIER_TEMPLATE_CODES.newSectorTicket,
    data: {
      user: normalizeNotifierValue(params.userName, 'Usuario'),
      department: normalizeNotifierValue(params.department, 'Nao informado'),
      company: normalizeNotifierValue(params.companyName, 'Nao vinculada'),
      clientname: normalizeNotifierValue(params.clientName, 'Nao informado'),
      phonenumber: normalizeNotifierValue(params.clientPhone, 'Nao informado'),
    },
  };
}

export function buildUnansweredTicketNotifierPayload(
  params: UnansweredTicketNotifierParams,
): NotifierTemplatePayload {
  return {
    origin: env.notifier.origin,
    reason: 'Ticket sem resposta',
    phoneNumber: params.phoneNumber,
    messageType: 'template',
    templateCode: NOTIFIER_TEMPLATE_CODES.unansweredTicket,
    data: {
      user: normalizeNotifierValue(params.userName, 'Usuario'),
      company: normalizeNotifierValue(params.clientName, 'Nao informado'),
      time: normalizeNotifierValue(params.elapsedTime, 'Nao informado'),
      department: normalizeNotifierValue(params.department, 'Nao informado'),
    },
  };
}

export async function sendNotifierTemplate(
  payload: NotifierTemplatePayload,
  options?: { dedupeKey?: string; dedupeTtlSeconds?: number },
): Promise<boolean> {
  if (!env.notifier.enabled || !env.notifier.secret) {
    return false;
  }

  if (options?.dedupeKey) {
    const acquired = await acquireRedisLock(
      `notifier:dedupe:${options.dedupeKey}`,
      options.dedupeTtlSeconds ?? 120,
    );
    if (!acquired) return false;
  }

  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), 10_000);

  try {
    const response = await fetch(resolveNotifierSendUrl(), {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'X-API-Key': env.notifier.secret,
      },
      body: JSON.stringify(payload),
      signal: controller.signal,
    });

    if (!response.ok) {
      const bodyText = await response.text().catch(() => '');
      log.warn(
        `Notifier retornou HTTP ${response.status} (template=${payload.templateCode}, phone=${payload.phoneNumber}): ${bodyText.slice(0, 160)}`,
      );
      return false;
    }

    return true;
  } catch (err: any) {
    log.warn(
      `Falha ao enviar template ${payload.templateCode} via Notifier para ${payload.phoneNumber}: ${err?.message || String(err)}`,
    );
    return false;
  } finally {
    clearTimeout(timeout);
  }
}
