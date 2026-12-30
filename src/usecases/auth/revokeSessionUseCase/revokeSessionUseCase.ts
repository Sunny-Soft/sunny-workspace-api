import { getRepository } from '@raymondfox/lite-orm';
import { UserSession } from '../../../entities';
import { httpError } from '../../../utils/http-error.util';
import { sessionCacheService } from '../../../services/realtime/session-cache.service';
import { socketEmitter } from '../../../services/realtime/socket-emitter.service';

export default class RevokeSessionUseCase {
  async execute(userId: string, sessionId: string) {
    const repo = getRepository(UserSession);
    const session = await repo.findOne({ filters: { id: sessionId, userId, revokedAt: null } });
    if (!session) {
      throw httpError(404, 'Sessão não encontrada.', 'SESSION_NOT_FOUND');
    }

    await repo.update({ id: sessionId }, { revokedAt: new Date() });
    await sessionCacheService.invalidateSession(sessionId, session.token);
    socketEmitter.disconnectSession(sessionId, 'SESSION_REVOKED');
    return { message: 'Sessão encerrada com sucesso.' };
  }
}
