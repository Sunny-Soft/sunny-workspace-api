import { getRepository } from '@raymondfox/lite-orm';
import { Client, Company, Department, Message, Ticket, User } from '../../../entities';
import { presenceStore, socketEmitter } from '../../../services/realtime/socket-emitter.service';
import { ticketSlaNotifier } from '../../../services/ticket-sla-notifier.service';
import { httpError } from '../../../utils/http-error.util';
import { TicketActor } from '../ticket.helpers';
import { TransferTicketDTO } from './transferTicketUseCaseDTO';

export default class TransferTicketUseCase {
  async execute(ticketId: string, dto: TransferTicketDTO, actor: TicketActor) {
    const ticketRepo = getRepository(Ticket);
    const ticket = await ticketRepo.findById(ticketId);
    if (!ticket) throw httpError(404, 'Atendimento não encontrado.', 'TICKET_NOT_FOUND');
    if (ticket.status === 'Encerrado') {
      throw httpError(400, 'Não é possível transferir um atendimento encerrado.', 'TICKET_CLOSED');
    }

    let targetDepartmentId = ticket.departmentId ?? null;
    let targetDepartmentName = ticket.department;
    let targetUserId: string | null = null;
    let targetUserName: string | null = null;

    if (dto.targetUserId) {
      const targetUser = await getRepository(User).findById(dto.targetUserId);
      if (!targetUser || !targetUser.isActive) {
        throw httpError(400, 'Usuário de destino inválido ou inativo.', 'INVALID_TARGET_USER');
      }
      targetUserId = targetUser.id;
      targetUserName = targetUser.username;
      targetDepartmentId = targetUser.departmentId ?? targetDepartmentId;
      targetDepartmentName = targetUser.department || targetDepartmentName;
    }

    if (dto.departmentId) {
      const dept = await getRepository(Department).findById(dto.departmentId);
      if (!dept || !dept.isActive || !dept.isServiceable) {
        throw httpError(400, 'Departamento de destino inválido ou indisponível.', 'INVALID_DEPARTMENT');
      }
      targetDepartmentId = dept.id;
      targetDepartmentName = dept.name;
    }

    const previousDepartment = ticket.department;
    const now = new Date();

    const [updated] = await ticketRepo.update(
      { id: ticket.id },
      {
        status: 'Aguardando',
        departmentId: targetDepartmentId,
        department: targetDepartmentName,
        acceptedById: targetUserId,
        acceptedByName: targetUserName,
        unreadCount: 1,
        isHibernated: false,
        notifiedLevels: [],
        unassignedDepartmentNotifiedAt: null,
        waitingDepartmentNotifiedAt: null,
      },
    );

    const destinationLabel = targetUserName
      ? `${targetUserName} (${targetDepartmentName})`
      : targetDepartmentName;

    const transferMessage = await getRepository(Message).insert({
      ticketId: ticket.id,
      channelId: ticket.channelId,
      clientId: ticket.clientId,
      senderUserId: actor.userId,
      body: `Atendimento transferido por ${actor.username} para ${destinationLabel}.${dto.notes?.trim() ? ` Obs: ${dto.notes.trim()}` : ''}`,
      type: 'transfer',
      direction: 'system',
      visibility: 'public',
      timestamp: now,
      status: 'sent',
      delivered: true,
      read: true,
      notes: dto.notes?.trim() || null,
      transferredFrom: previousDepartment,
      transferredTo: targetDepartmentName,
      targetUser: targetUserName,
      metadata: { event: 'ticket-transferred' },
    });

    const result = updated || ticket;
    const [client, company] = await Promise.all([
      getRepository(Client).findById(result.clientId).catch(() => null),
      result.companyId ? getRepository(Company).findById(result.companyId).catch(() => null) : Promise.resolve(null),
    ]);
    const enrichedTicket = { ...result, client: client || undefined, company };

    socketEmitter.emitToTickets('ticket:transferred', {
      ticketId: result.id,
      ticket: enrichedTicket,
      transferMessage,
      fromDepartment: previousDepartment,
      toDepartment: targetDepartmentName,
      targetUserId,
      targetUserName,
    });

    const notifyPayload = {
      id: `transfer:${transferMessage.id}`,
      reason: 'transferred' as const,
      ticketId: result.id,
      channelId: result.channelId,
      ticket: enrichedTicket,
      client,
      message: transferMessage,
    };

    if (targetUserId) {
      if (targetUserId !== actor.userId) {
        const suppressAlert = presenceStore.isUserViewingTicket(targetUserId, result.id);
        socketEmitter.emitToUser(targetUserId, 'ticket:notify', {
          ...notifyPayload,
          suppressAlert,
        });
      }
    } else if (targetDepartmentName && targetDepartmentName.toLowerCase() !== 'aguardando') {
      socketEmitter.emitToDepartment(targetDepartmentName, 'ticket:notify', notifyPayload);
      void ticketSlaNotifier
        .notifyNewSectorTicket({
          ticket: result,
          client,
          company,
          trigger: 'transferred',
        })
        .catch(() => undefined);
    }

    return { ticket: result, transferMessage };
  }
}
