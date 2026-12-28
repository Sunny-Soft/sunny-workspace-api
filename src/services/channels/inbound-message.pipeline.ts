import { getPool, getRepository } from '@raymondfox/lite-orm';
import {
  BotMenuOption,
  BotMessage,
  BusinessHours,
  Channel,
  Client,
  ClientCompany,
  ClientIdentity,
  ClientIdentityType,
  Company,
  Department,
  ExternalAdReplyData,
  InteractiveData,
  Message,
  RawMessage,
  Ticket,
  User,
  VCardContact,
} from '../../entities';
import { env } from '../../config/env';
import { uploadObject } from '../../infra/storage';
import logger from '../../logger';
import { buildMediaStorageKey, sanitizeFileName } from '../../utils/media.util';
import { socketEmitter } from '../realtime/socket-emitter.service';
import { channelDispatcher } from './channel-dispatcher.service';

const log = logger.scope('InboundPipeline');
const ACTIVE_STATUSES = ['Aguardando', 'Atendendo'];
const RAW_TTL_MS = 180 * 24 * 60 * 60 * 1000;
const STATUS_BUFFER_TTL_MS = 5 * 60 * 1000;

export interface InboundMessageInput {
  channelId: string;
  conversationKey: string;
  providerMessageId: string;
  direction: 'inbound' | 'outbound';
  identityType: ClientIdentityType;
  externalId: string;
  secondaryIdentity?: {
    identityType: ClientIdentityType;
    externalId: string;
  };
  contactName?: string;
  pushname?: string;
  phone?: string | null;
  email?: string | null;
  companyId?: string | null;
  originMetadata?: Record<string, unknown>;
  body: string;
  type: string;
  timestamp: Date;
  replyToProviderMessageId?: string | null;
  isForwarded?: boolean;
  media?: {
    buffer: Buffer;
    fileName?: string;
    mimeType?: string;
    width?: number | null;
    height?: number | null;
  };
  vcard?: VCardContact | VCardContact[] | null;
  externalAdReply?: ExternalAdReplyData | null;
  interactiveData?: InteractiveData | null;
  metadata?: Record<string, unknown>;
  rawPayload?: Record<string, unknown>;
  isBackfill?: boolean;
}

interface PendingStatusUpdate {
  status: 'sent' | 'delivered' | 'read';
  delivered: boolean;
  read: boolean;
  expiresAt: number;
}

class InboundMessagePipeline {
  private readonly queues = new Map<string, Promise<unknown>>();
  private readonly pendingStatus = new Map<string, PendingStatusUpdate>();

  private enqueue<T>(key: string, task: () => Promise<T>): Promise<T> {
    const previous = this.queues.get(key) || Promise.resolve();
    const next = previous.catch(() => undefined).then(task);
    this.queues.set(key, next);
    next.finally(() => {
      if (this.queues.get(key) === next) {
        this.queues.delete(key);
      }
    });
    return next;
  }

  async process(
    input: InboundMessageInput,
  ): Promise<{ ticket: Ticket; message: Message; client: Client } | null> {
    const queueKey = `${input.channelId}:${input.conversationKey}`;
    return this.enqueue(queueKey, () => this.processSequential(input));
  }

  private async processSequential(
    input: InboundMessageInput,
  ): Promise<{ ticket: Ticket; message: Message; client: Client } | null> {
    const channel = await getRepository(Channel).findById(input.channelId);
    if (!channel || !channel.isActive) {
      log.warn(`Mensagem ignorada: canal ${input.channelId} inexistente ou inativo.`);
      return null;
    }

    const messageRepo = getRepository(Message);
    const ticketRepo = getRepository(Ticket);

    // 1. Deduplicação por (channelId, providerMessageId)
    const alreadyExists = await messageRepo.findOne({
      filters: { channelId: channel.id, providerMessageId: input.providerMessageId },
    });
    if (alreadyExists) {
      return null;
    }

    // 2. Persiste payload bruto em raw_messages (para quote, mídia sob demanda e auditoria)
    if (input.rawPayload) {
      try {
        await getRepository(RawMessage).upsert(
          {
            channelId: channel.id,
            providerMessageId: input.providerMessageId,
            conversationKey: input.conversationKey,
            isOutbound: input.direction === 'outbound',
            hasMedia: Boolean(input.media),
            contentType: input.type,
            rawPayload: input.rawPayload,
            expiresAt: new Date(Date.now() + RAW_TTL_MS),
          },
          { conflictTarget: ['channelId', 'providerMessageId'] },
        );
      } catch (err: any) {
        log.warn(`Falha ao gravar raw_message (${input.providerMessageId}): ${err?.message}`);
      }
    }

    // 3. Resolve ou cria Client + ClientIdentity
    const client = await this.resolveOrCreateClient(channel, input);

    // 4. Resolve empresa principal se não informada
    let companyId = input.companyId ?? null;
    if (!companyId) {
      const primaryLink = await getRepository(ClientCompany).findOne({
        filters: { clientId: client.id, isPrimary: true },
      });
      companyId = primaryLink?.companyId ?? null;
    }

    // 5. Resolve ou cria Ticket (regras de auto-reabertura e bot)
    const { ticket, createdNew } = await this.resolveOrCreateTicket(channel, client, companyId, input);
    if (!ticket) {
      return null;
    }

    // 6. Resolve reply cross-ticket
    let replyToMessageId: string | null = null;
    if (input.replyToProviderMessageId) {
      const ref = await messageRepo.findOne({
        filters: { channelId: channel.id, providerMessageId: input.replyToProviderMessageId },
      });
      replyToMessageId = ref?.id ?? null;
    }

    // 7. Upload de mídia para S3/RustFS
    let mediaStorageKey: string | null = null;
    let fileName: string | null = null;
    let mimeType: string | null = null;
    let fileSize: number | null = null;

    if (input.media) {
      fileName = sanitizeFileName(input.media.fileName || `midia-${Date.now()}`);
      mimeType = input.media.mimeType || 'application/octet-stream';
      fileSize = input.media.buffer.length;
      if (env.storage.enabled) {
        mediaStorageKey = buildMediaStorageKey({
          channelId: channel.id,
          ticketId: ticket.id,
          fileName,
        });
        try {
          await uploadObject({
            key: mediaStorageKey,
            body: input.media.buffer,
            contentType: mimeType,
          });
        } catch (err: any) {
          log.warn(`Falha ao subir mídia inbound para S3 (${mediaStorageKey}): ${err?.message}`);
          mediaStorageKey = null;
        }
      }
    }

    // 8. Aplica ACK em buffer se chegou antes da persistência
    const bufferedAck = this.consumeBufferedStatus(input.providerMessageId);

    const savedMessage = await messageRepo.insert({
      ticketId: ticket.id,
      channelId: channel.id,
      clientId: client.id,
      waMessageId: channel.type === 'whatsapp' ? input.providerMessageId : null,
      providerMessageId: input.providerMessageId,
      body: input.body || '',
      type: input.type || 'text',
      direction: input.direction,
      visibility: 'public',
      timestamp: input.timestamp || new Date(),
      status: bufferedAck?.status || 'sent',
      delivered: bufferedAck?.delivered ?? false,
      read: bufferedAck?.read ?? false,
      replyToMessageId,
      replyToWaMessageId: channel.type === 'whatsapp' ? input.replyToProviderMessageId ?? null : null,
      replyToProviderMessageId: input.replyToProviderMessageId ?? null,
      isForwarded: Boolean(input.isForwarded),
      hasMedia: Boolean(input.media),
      mediaStorageKey,
      fileName,
      mimeType,
      fileSize,
      width: input.media?.width ?? null,
      height: input.media?.height ?? null,
      vcard: input.vcard ?? null,
      externalAdReply: input.externalAdReply ?? null,
      interactiveData: input.interactiveData ?? null,
      metadata: input.metadata || {},
    });

    if (input.media) {
      const fileLink = `/api/messages/${savedMessage.id}/media`;
      await messageRepo.update({ id: savedMessage.id }, { fileLink });
      savedMessage.fileLink = fileLink;
    }

    // 9. Atualiza ticket (unreadCount + auto-deshibernação + updated_at)
    const ticketPatch: Partial<Ticket> = {};
    if (input.direction === 'inbound') {
      ticketPatch.unreadCount = (ticket.unreadCount || 0) + 1;
    }
    if (ticket.isHibernated) {
      ticketPatch.isHibernated = false;
      socketEmitter.emitToTickets('ticket:hibernated', {
        ticketId: ticket.id,
        isHibernated: false,
      });
    }
    let currentTicket = ticket;
    if (Object.keys(ticketPatch).length > 0) {
      const [updatedTicket] = await ticketRepo.update({ id: ticket.id }, ticketPatch);
      if (updatedTicket) currentTicket = updatedTicket;
    }
    await getPool().query(`UPDATE tickets SET updated_at = NOW() WHERE id = $1`, [ticket.id]);
    currentTicket.updatedAt = new Date();

    // 10. Emite evento em tempo real (atualização da fila para todos os clientes conectados)
    const company = currentTicket.companyId
      ? await getRepository(Company).findById(currentTicket.companyId).catch(() => null)
      : null;
    const enrichedTicket = { ...currentTicket, client, company };

    socketEmitter.emitToTickets('message:received', {
      ticketId: currentTicket.id,
      channelId: channel.id,
      ticket: enrichedTicket,
      client,
      message: savedMessage,
    });

    // Notificação direcionada conforme regras:
    // - Sem setor selecionado ('Aguardando' / sem departmentId) -> não notifica ninguém
    // - Com responsável -> notifica somente o responsável
    // - Com setor definido e sem responsável -> notifica somente usuários desse setor
    if (input.direction === 'inbound' && !input.isBackfill) {
      this.emitTargetedTicketNotification(enrichedTicket, client, savedMessage, 'message');
    }

    // 11. Regras de Bot (Welcome, Menu de Setores e Fora do Horário Comercial)
    const ageMinutes = (Date.now() - savedMessage.timestamp.getTime()) / 60_000;
    const allowAutoReply =
      input.direction === 'inbound' &&
      !input.isBackfill &&
      ageMinutes <= env.ticket.botMaxMessageAgeMinutes;

    if (allowAutoReply) {
      await this.runBotAutomation(channel, client, currentTicket, savedMessage, createdNew, company);
    }

    return { ticket: currentTicket, message: savedMessage, client };
  }

  private async resolveOrCreateClient(channel: Channel, input: InboundMessageInput): Promise<Client> {
    const clientRepo = getRepository(Client);
    const identityRepo = getRepository(ClientIdentity);

    // Procura primeiro na tabela client_identities
    let identity = await identityRepo.findOne({
      filters: {
        channelId: channel.id,
        identityType: input.identityType,
        externalId: input.externalId,
      },
    });

    if (!identity && input.secondaryIdentity) {
      identity = await identityRepo.findOne({
        filters: {
          channelId: channel.id,
          identityType: input.secondaryIdentity.identityType,
          externalId: input.secondaryIdentity.externalId,
        },
      });
    }

    let client: Client | null = identity ? await clientRepo.findById(identity.clientId) : null;

    const resolvedLid =
      input.identityType === 'whatsapp_lid'
        ? input.externalId
        : input.secondaryIdentity?.identityType === 'whatsapp_lid'
          ? input.secondaryIdentity.externalId
          : null;

    // Fallback por phone / lid / email (unifica cliente entre canais)
    if (!client && input.phone) {
      client = await clientRepo.findOne({ filters: { phone: input.phone } });
    }
    if (!client && resolvedLid) {
      client = await clientRepo.findOne({ filters: { lid: resolvedLid } });
    }
    if (!client && input.email) {
      client = await clientRepo.findOne({ filters: { email: input.email.trim().toLowerCase() } });
    }

    if (!client) {
      client = await clientRepo.insert({
        phone: input.phone ?? null,
        lid: resolvedLid,
        email: input.email?.trim().toLowerCase() || null,
        name: input.contactName?.trim() || input.pushname?.trim() || input.phone || input.email || 'Visitante',
        pushname: input.pushname?.trim() || '',
        profilePicUrl: '',
        nameManuallyUpdated: false,
      });
    } else {
      const patch: Partial<Client> = {};
      if (input.pushname && input.pushname !== client.pushname) {
        patch.pushname = input.pushname.trim();
        if (!client.nameManuallyUpdated && (!client.name || client.name === client.phone)) {
          patch.name = input.pushname.trim();
        }
      }
      if (!client.phone && input.phone) patch.phone = input.phone;
      if (!client.email && input.email) patch.email = input.email.trim().toLowerCase();
      if (resolvedLid && !client.lid) {
        patch.lid = resolvedLid;
      }
      if (Object.keys(patch).length > 0) {
        const [updated] = await clientRepo.update({ id: client.id }, patch);
        if (updated) client = updated;
      }
    }

    // Garante registro em client_identities
    if (!identity) {
      try {
        await identityRepo.upsert(
          {
            clientId: client.id,
            channelId: channel.id,
            identityType: input.identityType,
            externalId: input.externalId,
            metadata: input.originMetadata || {},
          },
          { conflictTarget: ['channelId', 'identityType', 'externalId'] },
        );
      } catch {
        // Race condition inofensiva
      }
    }

    if (input.secondaryIdentity) {
      try {
        await identityRepo.upsert(
          {
            clientId: client.id,
            channelId: channel.id,
            identityType: input.secondaryIdentity.identityType,
            externalId: input.secondaryIdentity.externalId,
            metadata: {},
          },
          { conflictTarget: ['channelId', 'identityType', 'externalId'] },
        );
      } catch {
        // Race condition inofensiva
      }
    }

    return client;
  }

  private async resolveOrCreateTicket(
    channel: Channel,
    client: Client,
    companyId: string | null,
    input: InboundMessageInput,
  ): Promise<{ ticket: Ticket | null; createdNew: boolean }> {
    const ticketRepo = getRepository(Ticket);

    const existingOpen = await ticketRepo.findOne({
      filters: {
        clientId: client.id,
        channelId: channel.id,
        status: { $in: ACTIVE_STATUSES },
      },
    });

    if (existingOpen) {
      return { ticket: existingOpen, createdNew: false };
    }

    const latestClosed = await ticketRepo.findOne({
      filters: { clientId: client.id, channelId: channel.id, status: 'Encerrado' },
      sort: { closedAt: 'desc' },
    });

    // Mensagens outbound sem ticket aberto (ex.: eco do celular ou despedida) ficam no último ticket sem reabrir
    if (input.direction === 'outbound') {
      return { ticket: latestClosed, createdNew: false };
    }

    // Regra do legado: auto-reabre se último fechado estava 'em_andamento' ou fechado há <= 30 min
    if (latestClosed) {
      const closedAtMs = latestClosed.closedAt ? new Date(latestClosed.closedAt).getTime() : 0;
      const withinReopenWindow =
        closedAtMs > 0 && Date.now() - closedAtMs <= env.ticket.reopenWindowMinutes * 60_000;

      if (latestClosed.resolutionStatus === 'em_andamento' || withinReopenWindow) {
        const reasonText =
          latestClosed.resolutionStatus === 'em_andamento'
            ? 'resolução em andamento'
            : `nova mensagem dentro de ${env.ticket.reopenWindowMinutes} minutos`;

        const { departmentId: reopenDeptId, department: reopenDeptName } =
          await this.resolveReopenDepartment(latestClosed);

        const [reopened] = await ticketRepo.update(
          { id: latestClosed.id },
          {
            status: 'Aguardando',
            departmentId: reopenDeptId,
            department: reopenDeptName,
            acceptedById: null,
            acceptedByName: null,
            openedAt: new Date(),
            closedAt: null,
            closedById: null,
            closedByName: null,
            isHibernated: false,
            notifiedLevels: [],
            unassignedDepartmentNotifiedAt: null,
            waitingDepartmentNotifiedAt: null,
          },
        );

        const target = reopened || {
          ...latestClosed,
          status: 'Aguardando',
          departmentId: reopenDeptId,
          department: reopenDeptName,
          acceptedById: null,
          acceptedByName: null,
        };
        const deptSuffix =
          reopenDeptName && reopenDeptName.toLowerCase() !== 'aguardando'
            ? ` no setor ${reopenDeptName}`
            : '';
        const sysMsg = await getRepository(Message).insert({
          ticketId: target.id,
          channelId: channel.id,
          clientId: client.id,
          body: `Atendimento reaberto automaticamente (${reasonText})${deptSuffix}.`,
          type: 'system',
          direction: 'system',
          visibility: 'public',
          timestamp: new Date(),
          status: 'sent',
          delivered: true,
          read: true,
          metadata: {
            event: 'ticket-auto-reopened',
            departmentId: reopenDeptId,
            department: reopenDeptName,
          },
        });

        const company = target.companyId
          ? await getRepository(Company).findById(target.companyId).catch(() => null)
          : null;

        socketEmitter.emitToTickets('ticket:auto-reopened', {
          ticketId: target.id,
          ticket: { ...target, client, company },
          systemMessage: sysMsg,
        });

        return { ticket: target, createdNew: false };
      }
    }

    // Cria novo atendimento em Aguardando (ou departamento padrão configurado no canal)
    let defaultDepartmentId: string | null = null;
    let defaultDepartmentName = 'Aguardando';
    const configuredDeptId = channel.settings?.defaultDepartmentId;
    if (typeof configuredDeptId === 'string' && configuredDeptId) {
      const dept = await getRepository(Department).findById(configuredDeptId);
      if (dept && dept.isActive && dept.isServiceable) {
        defaultDepartmentId = dept.id;
        defaultDepartmentName = dept.name;
      }
    }

    const created = await ticketRepo.insert({
      clientId: client.id,
      channelId: channel.id,
      companyId,
      phoneNumber: client.phone ?? input.phone ?? null,
      contactIdentifier: client.phone || client.email || input.externalId,
      originMetadata: input.originMetadata || {},
      departmentId: defaultDepartmentId,
      department: defaultDepartmentName,
      status: 'Aguardando',
      unreadCount: 0,
      openedAt: new Date(),
      isHibernated: false,
      notifiedLevels: [],
      invalidOptionCount: 0,
    });

    socketEmitter.emitToTickets('ticket:created', {
      ticket: created,
      client,
      channel: { id: channel.id, key: channel.key, name: channel.name, type: channel.type },
    });

    return { ticket: created, createdNew: true };
  }

  /**
   * Resolve o setor de destino para reabertura automática:
   * 1. Setor atendível do último usuário que encerrou o atendimento (`closedById`)
   * 2. Setor registrado no próprio atendimento encerrado (resolvendo `departmentId` se ausente)
   * 3. Fallback para setor ativo do usuário que encerrou (caso o atendimento estivesse em 'Aguardando')
   */
  private async resolveReopenDepartment(
    closedTicket: Ticket,
  ): Promise<{ departmentId: string | null; department: string }> {
    const deptRepo = getRepository(Department);

    const findDepartment = async (
      deptId?: string | null,
      deptName?: string | null,
    ): Promise<Department | null> => {
      if (deptId) {
        const byId = await deptRepo.findById(deptId).catch(() => null);
        if (byId && byId.isActive) return byId;
      }
      const trimmed = (deptName || '').trim();
      if (trimmed && trimmed.toLowerCase() !== 'aguardando') {
        const byName = await deptRepo
          .findOne({ filters: { name: trimmed, isActive: true } })
          .catch(() => null);
        if (byName) return byName;

        const { rows } = await getPool()
          .query<{ id: string; name: string; is_serviceable: boolean; is_active: boolean }>(
            `SELECT id, name, is_serviceable, is_active
             FROM departments
             WHERE LOWER(name) = LOWER($1) AND is_active = TRUE
             LIMIT 1`,
            [trimmed],
          )
          .catch(() => ({ rows: [] }));
        if (rows[0]) {
          return {
            id: rows[0].id,
            name: rows[0].name,
            isServiceable: rows[0].is_serviceable,
            isActive: rows[0].is_active,
          } as Department;
        }
      }
      return null;
    };

    let closerDept: Department | null = null;
    let closerRawDeptName: string | null = null;

    if (closedTicket.closedById) {
      const closedByUser = await getRepository(User)
        .findById(closedTicket.closedById)
        .catch(() => null);
      if (closedByUser) {
        closerRawDeptName = (closedByUser.department || '').trim() || null;
        closerDept = await findDepartment(closedByUser.departmentId, closedByUser.department);
        if (closerDept && closerDept.isServiceable) {
          return { departmentId: closerDept.id, department: closerDept.name };
        }
      }
    }

    const ticketDept = await findDepartment(closedTicket.departmentId, closedTicket.department);
    if (ticketDept) {
      return { departmentId: ticketDept.id, department: ticketDept.name };
    }

    const rawTicketDept = (closedTicket.department || '').trim();
    if (rawTicketDept && rawTicketDept.toLowerCase() !== 'aguardando') {
      return { departmentId: closedTicket.departmentId ?? null, department: rawTicketDept };
    }

    if (closerDept) {
      return { departmentId: closerDept.id, department: closerDept.name };
    }

    if (closerRawDeptName && closerRawDeptName.toLowerCase() !== 'aguardando') {
      return { departmentId: null, department: closerRawDeptName };
    }

    return { departmentId: null, department: 'Aguardando' };
  }

  private emitTargetedTicketNotification(
    ticket: Ticket & { client?: Client; company?: Company | null },
    client: Client,
    message: Message | null,
    reason: 'message' | 'department_selected' | 'transferred',
  ): void {
    const payload = {
      id: message ? `ticket:${message.id}` : `ticket:${ticket.id}:${reason}:${Date.now()}`,
      reason,
      ticketId: ticket.id,
      channelId: ticket.channelId,
      ticket,
      client,
      message,
    };

    // Regra c: se já há um responsável no chat, notifica somente ele
    if (ticket.acceptedById) {
      socketEmitter.emitToUser(ticket.acceptedById, 'ticket:notify', payload);
      return;
    }

    // Regra a: sem setor selecionado -> não notifica ninguém
    const dept = (ticket.department || '').trim();
    if (!dept || dept.toLowerCase() === 'aguardando') {
      return;
    }

    // Regra b: setor selecionado (sem responsável) -> notifica apenas usuários desse setor
    socketEmitter.emitToDepartment(dept, 'ticket:notify', payload);
  }

  private async runBotAutomation(
    channel: Channel,
    client: Client,
    ticket: Ticket,
    inboundMsg: Message,
    createdNew: boolean,
    company: Company | null = null,
  ): Promise<void> {
    try {
      // 1. Mensagem de boas-vindas em ticket novo
      if (createdNew) {
        const menuOptions = await this.getEnabledMenuOptions(channel.id);
        const menuText = menuOptions.map((o) => `*${o.optionKey}* - ${o.label}`).join('\n');
        const welcomeTpl = await this.resolveBotTemplate(channel.id, 'welcome');

        if (welcomeTpl && welcomeTpl.isEnabled && welcomeTpl.content.trim()) {
          const text = this.interpolateTemplate(welcomeTpl.content, {
            nome: client.name || client.pushname || 'Cliente',
            menu: menuText,
          });
          await this.sendBotMessage(channel, client, ticket, text, 'welcome');
        }
      } else if (ticket.department === 'Aguardando') {
        // 2. Roteamento pelo menu de setores
        const menuOptions = await this.getEnabledMenuOptions(channel.id);
        if (menuOptions.length > 0) {
          const normalizedInput = inboundMsg.body
            .replace(/[\uFE0F\u20E3]/g, '')
            .trim()
            .toLowerCase();

          const matched = menuOptions.find(
            (opt) =>
              opt.optionKey.trim().toLowerCase() === normalizedInput ||
              opt.label.trim().toLowerCase() === normalizedInput,
          );

          if (matched) {
            const dept = await getRepository(Department).findOne({
              filters: { name: matched.department, isActive: true },
            });

            const [updatedTicket] = await getRepository(Ticket).update(
              { id: ticket.id },
              {
                departmentId: dept?.id ?? null,
                department: matched.department,
                invalidOptionCount: 0,
                unassignedDepartmentNotifiedAt: null,
              },
            );

            const resolvedTicket = {
              ...(updatedTicket || ticket),
              departmentId: dept?.id ?? null,
              department: matched.department,
              client,
              company,
            };

            socketEmitter.emitToTickets('ticket:department-updated', {
              ticketId: ticket.id,
              departmentId: dept?.id ?? null,
              department: matched.department,
              ticket: resolvedTicket,
            });

            // Regra b: ao selecionar o setor, notifica apenas os usuários deste setor
            this.emitTargetedTicketNotification(
              resolvedTicket,
              client,
              inboundMsg,
              'department_selected',
            );

            if (matched.replyContent?.trim()) {
              const replyText = this.interpolateTemplate(matched.replyContent, {
                nome: client.name || client.pushname || 'Cliente',
              });
              await this.sendBotMessage(channel, client, ticket, replyText, 'menuReply');
            }

            // Envio automático do link de faturas no Financeiro usando o CNPJ da empresa no PostgreSQL
            if (matched.department.toLowerCase() === 'financeiro' && ticket.companyId) {
              const company = await getRepository(Company).findById(ticket.companyId);
              const digitsCnpj = (company?.cnpj || '').replace(/\D/g, '');
              if (digitsCnpj) {
                const invoiceTpl = await this.resolveBotTemplate(channel.id, 'financialInvoiceLink');
                if (invoiceTpl && invoiceTpl.isEnabled && invoiceTpl.content.trim()) {
                  const invoiceText = this.interpolateTemplate(invoiceTpl.content, {
                    nome: client.name || client.pushname || 'Cliente',
                    cnpj: digitsCnpj,
                  });
                  await this.sendBotMessage(channel, client, ticket, invoiceText, 'financialInvoiceLink');
                }
              }
            }
          } else if (ticket.invalidOptionCount < env.ticket.maxInvalidOptionReplies) {
            await getRepository(Ticket).update(
              { id: ticket.id },
              { invalidOptionCount: ticket.invalidOptionCount + 1 },
            );
            const invalidTpl = await this.resolveBotTemplate(channel.id, 'invalidOption');
            if (invalidTpl && invalidTpl.isEnabled && invalidTpl.content.trim()) {
              const menuText = menuOptions.map((o) => `*${o.optionKey}* - ${o.label}`).join('\n');
              const text = this.interpolateTemplate(invalidTpl.content, {
                nome: client.name || client.pushname || 'Cliente',
                menu: menuText,
              });
              await this.sendBotMessage(channel, client, ticket, text, 'invalidOption');
            }
          }
        }
      }

      // 3. Aviso único de fora do horário comercial
      if (!ticket.awayNotifiedAt) {
        const withinHours = await this.isWithinBusinessHours();
        if (!withinHours) {
          const { rowCount } = await getPool().query(
            `UPDATE tickets SET away_notified_at = NOW() WHERE id = $1 AND away_notified_at IS NULL`,
            [ticket.id],
          );
          if (rowCount && rowCount > 0) {
            const awayTpl = await this.resolveBotTemplate(channel.id, 'awayHours');
            if (awayTpl && awayTpl.isEnabled && awayTpl.content.trim()) {
              const text = this.interpolateTemplate(awayTpl.content, {
                nome: client.name || client.pushname || 'Cliente',
              });
              await this.sendBotMessage(channel, client, ticket, text, 'awayHours');
            }
          }
        }
      }
    } catch (error: any) {
      log.warn(`Erro na automação de bot do ticket ${ticket.id}: ${error?.message}`);
    }
  }

  private async sendBotMessage(
    channel: Channel,
    client: Client,
    ticket: Ticket,
    body: string,
    botMessageKey: string,
  ): Promise<void> {
    const messageRepo = getRepository(Message);
    const botMsg = await messageRepo.insert({
      ticketId: ticket.id,
      channelId: channel.id,
      clientId: client.id,
      body,
      type: 'text',
      direction: 'outbound',
      visibility: 'public',
      timestamp: new Date(),
      status: 'sent',
      delivered: false,
      read: false,
      botMessageKey,
      metadata: { automated: true },
    });

    const dispatched = await channelDispatcher.sendMessage({
      channel,
      ticket,
      client,
      message: botMsg,
    });

    if (dispatched.providerMessageId) {
      await messageRepo.update(
        { id: botMsg.id },
        {
          providerMessageId: dispatched.providerMessageId,
          waMessageId: channel.type === 'whatsapp' ? dispatched.providerMessageId : null,
        },
      );
      botMsg.providerMessageId = dispatched.providerMessageId;
    }

    socketEmitter.emitToTickets('message:received', {
      ticketId: ticket.id,
      channelId: channel.id,
      message: botMsg,
    });
  }

  async sendUnassignedDepartmentReminder(ticketId: string): Promise<boolean> {
    const ticket = await getRepository(Ticket).findById(ticketId);
    if (!ticket || ticket.status !== 'Aguardando' || ticket.acceptedById) return false;
    if (ticket.department && ticket.department.toLowerCase() !== 'aguardando') return false;

    const [channel, client] = await Promise.all([
      getRepository(Channel).findById(ticket.channelId),
      getRepository(Client).findById(ticket.clientId),
    ]);
    if (!channel || !channel.isActive || !client) return false;

    const menuOptions = await this.getEnabledMenuOptions(channel.id);
    if (menuOptions.length === 0) return false;

    const menuText = menuOptions.map((o) => `*${o.optionKey}* - ${o.label}`).join('\n');
    const tpl = await this.resolveBotTemplate(channel.id, 'departmentReminder');
    if (tpl && !tpl.isEnabled) return false;

    const templateContent =
      tpl?.content?.trim() ||
      'Olá *{{nome|cliente}}*, com qual setor você gostaria de falar? Por favor, escolha uma das opções abaixo:\n\n{{menu}}';

    const body = this.interpolateTemplate(templateContent, {
      nome: client.name || client.pushname || 'Cliente',
      menu: menuText,
    });

    await this.sendBotMessage(channel, client, ticket, body, 'departmentReminder');
    return true;
  }

  async autoCloseUnassignedDepartmentTicket(ticketId: string): Promise<boolean> {
    const db = getPool();
    const now = new Date();
    const closeMsgText = 'Atendimento encerrado, não identificamos com qual setor precisa falar.';

    const closedRes = await db.query<{ id: string }>(
      `UPDATE tickets
       SET status = 'Encerrado',
           closed_at = $2,
           closed_by_id = NULL,
           closed_by_name = 'Sistema',
           close_reason = 'Triagem automática',
           close_activity = 'Setor não selecionado',
           resolution_status = 'nao_resolvido',
           obs = $3,
           is_hibernated = FALSE,
           unread_count = 0
       WHERE id = $1::uuid
         AND status = 'Aguardando'
         AND accepted_by_id IS NULL
         AND (department_id IS NULL OR LOWER(COALESCE(department, '')) IN ('', 'aguardando'))
       RETURNING id`,
      [ticketId, now, closeMsgText],
    );

    if (!closedRes.rows.length) return false;

    const ticket = await getRepository(Ticket).findById(ticketId);
    if (!ticket) return false;

    const [channel, client] = await Promise.all([
      getRepository(Channel).findById(ticket.channelId),
      getRepository(Client).findById(ticket.clientId),
    ]);

    const messageRepo = getRepository(Message);
    const systemMessage = await messageRepo.insert({
      ticketId: ticket.id,
      channelId: ticket.channelId,
      clientId: ticket.clientId,
      body: 'Atendimento encerrado automaticamente após 5 minutos sem seleção de setor.',
      type: 'system',
      direction: 'system',
      visibility: 'public',
      timestamp: now,
      status: 'sent',
      delivered: true,
      read: true,
      metadata: { event: 'ticket-auto-closed-no-department' },
    });

    if (channel && channel.isActive && client) {
      try {
        await this.sendBotMessage(channel, client, ticket, closeMsgText, 'departmentTimeoutClosure');
      } catch (err: any) {
        log.warn(`Falha ao enviar mensagem de encerramento automático (${ticket.id}): ${err?.message}`);
      }
    }

    socketEmitter.emitToTickets('ticket:closed', {
      ticketId: ticket.id,
      ticket,
      closedById: null,
      closedByName: 'Sistema',
      closedAt: now.toISOString(),
      systemMessage,
    });

    return true;
  }

  private async resolveBotTemplate(channelId: string, key: string): Promise<BotMessage | null> {
    const repo = getRepository(BotMessage);
    const specific = await repo.findOne({ filters: { channelId, key } });
    if (specific) return specific;
    return repo.findOne({ filters: { channelId: null, key } });
  }

  private async getEnabledMenuOptions(channelId: string): Promise<BotMenuOption[]> {
    const repo = getRepository(BotMenuOption);
    const specific = await repo.find({
      filters: { channelId, isEnabled: true },
      sort: { sortOrder: 'asc' },
    });
    if (specific.length > 0) return specific;
    return repo.find({
      filters: { channelId: null, isEnabled: true },
      sort: { sortOrder: 'asc' },
    });
  }

  private interpolateTemplate(template: string, vars: Record<string, string>): string {
    return template.replace(/\{\{\s*([a-zA-Z0-9_]+)(?:\|([^}]*))?\s*\}\}/g, (_match, key, fallback) => {
      const value = vars[key.toLowerCase()];
      return value && value.trim() ? value : fallback ?? '';
    });
  }

  private async isWithinBusinessHours(): Promise<boolean> {
    const config = await getRepository(BusinessHours).findOne({});
    if (!config) return true;

    const tz = config.timezone || 'America/Sao_Paulo';
    const now = new Date();
    const parts = new Intl.DateTimeFormat('en-CA', {
      timeZone: tz,
      year: 'numeric',
      month: '2-digit',
      day: '2-digit',
      hour: '2-digit',
      minute: '2-digit',
      weekday: 'short',
      hour12: false,
    }).formatToParts(now);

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
    const weekday = weekdayMap[getPart('weekday')] ?? now.getDay();

    const holidays = config.holidays || [];
    if (holidays.includes(`${mm}-${dd}`) || holidays.includes(`${yyyy}-${mm}-${dd}`)) {
      return false;
    }

    const dayRule = (config.days || []).find((d) => d.weekday === weekday);
    if (!dayRule || !dayRule.isOpen) return false;
    return hhmm >= dayRule.start && hhmm <= dayRule.end;
  }

  async handleMessageStatusUpdate(params: {
    channelId: string;
    providerMessageId: string;
    status: 'sent' | 'delivered' | 'read';
  }): Promise<void> {
    const delivered = params.status === 'delivered' || params.status === 'read';
    const read = params.status === 'read';

    const repo = getRepository(Message);
    const msg = await repo.findOne({
      filters: { channelId: params.channelId, providerMessageId: params.providerMessageId },
    });

    if (!msg) {
      this.pendingStatus.set(params.providerMessageId, {
        status: params.status,
        delivered,
        read,
        expiresAt: Date.now() + STATUS_BUFFER_TTL_MS,
      });
      return;
    }

    await repo.update(
      { id: msg.id },
      {
        status: params.status,
        delivered: msg.delivered || delivered,
        read: msg.read || read,
      },
    );

    socketEmitter.emitToTickets('message:status', {
      ticketId: msg.ticketId,
      messageId: msg.id,
      providerMessageId: params.providerMessageId,
      status: params.status,
      delivered: msg.delivered || delivered,
      read: msg.read || read,
    });
  }

  async handleInboundEdit(params: {
    channelId: string;
    providerMessageId: string;
    newBody: string;
  }): Promise<void> {
    const repo = getRepository(Message);
    const msg = await repo.findOne({
      filters: { channelId: params.channelId, providerMessageId: params.providerMessageId },
    });
    if (!msg) return;

    const now = new Date();
    await repo.update({ id: msg.id }, { body: params.newBody, edited: true, editedAt: now });

    socketEmitter.emitToTickets('message:updated', {
      ticketId: msg.ticketId,
      messageId: msg.id,
      body: params.newBody,
      edited: true,
      editedAt: now.toISOString(),
    });
  }

  async handleInboundDelete(params: { channelId: string; providerMessageId: string }): Promise<void> {
    const repo = getRepository(Message);
    const msg = await repo.findOne({
      filters: { channelId: params.channelId, providerMessageId: params.providerMessageId },
    });
    if (!msg) return;

    const now = new Date();
    await repo.update({ id: msg.id }, { deleted: true, deletedAt: now });

    socketEmitter.emitToTickets('message:deleted', {
      ticketId: msg.ticketId,
      messageId: msg.id,
      deletedAt: now.toISOString(),
    });
  }

  private consumeBufferedStatus(providerMessageId: string): PendingStatusUpdate | null {
    const now = Date.now();
    for (const [key, value] of this.pendingStatus) {
      if (value.expiresAt <= now) this.pendingStatus.delete(key);
    }
    const found = this.pendingStatus.get(providerMessageId) || null;
    if (found) this.pendingStatus.delete(providerMessageId);
    return found;
  }
}

export const inboundMessagePipeline = new InboundMessagePipeline();
