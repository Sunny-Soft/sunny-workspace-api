import { getRepository } from '@raymondfox/lite-orm';
import { UserSession } from '../../../entities';
import { sessionCacheService } from '../../../services/realtime/session-cache.service';
import { socketEmitter } from '../../../services/realtime/socket-emitter.service';

export default class LogoutUseCase {
  async execute(sessionId: string) {
    const repo = getRepository(UserSession);
    const session = await repo.findById(sessionId);
    await repo.update({ id: sessionId }, { revokedAt: new Date() });
    await sessionCacheService.invalidateSession(sessionId, session?.token);
    socketEmitter.disconnectSession(sessionId, 'LOGOUT');
    return { message: 'Logout realizado com sucesso.' };
  }
}
