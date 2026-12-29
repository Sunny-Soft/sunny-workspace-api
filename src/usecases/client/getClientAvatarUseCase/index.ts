import { NextFunction, Response } from 'express';
import { Readable } from 'stream';
import { getRepository } from '@raymondfox/lite-orm';
import Joi from 'joi';
import { Client } from '../../../entities';
import { env } from '../../../config/env';
import { getObjectData } from '../../../infra/storage';
import { AuthenticatedRequest } from '../../../middleware/auth.middleware';
import { RequestValidatorSchema, Segments } from '../../../middleware/request-validator.middleware';
import { whatsappChannelManager } from '../../../services/channels/whatsapp/whatsapp-channel.manager';
import { httpError } from '../../../utils/http-error.util';

export const getClientAvatarSchema: Partial<RequestValidatorSchema> = {
  [Segments.PARAMS]: Joi.object({
    clientId: Joi.string().uuid().required(),
  }),
};

class GetClientAvatarController {
  async handle(req: AuthenticatedRequest, res: Response, next: NextFunction) {
    try {
      if (!req.auth) {
        throw httpError(401, 'Token de acesso necessário', 'NO_TOKEN');
      }

      const clientId = String(req.params.clientId);
      const clientRepo = getRepository(Client);
      let client = await clientRepo.findById(clientId);
      if (!client) {
        throw httpError(404, 'Cliente não encontrado.', 'CLIENT_NOT_FOUND');
      }

      // Se ainda não tem avatar salvo no storage, tenta sincronizar sob demanda via WhatsApp conectado
      if (!client.avatarStorageKey && (client.phone || client.lid)) {
        const connectedChannels = whatsappChannelManager.getConnectedChannelIds();
        for (const channelId of connectedChannels) {
          const synced = await whatsappChannelManager
            .syncClientProfilePicture(channelId, client)
            .catch(() => null);
          if (synced) {
            client = (await clientRepo.findById(clientId)) || client;
            break;
          }
        }
      }

      if (client.avatarStorageKey && env.storage.enabled) {
        const s3Object = await getObjectData(client.avatarStorageKey);
        const contentType = s3Object.ContentType || 'image/jpeg';
        res.setHeader('Content-Type', contentType);
        res.setHeader('Cache-Control', 'private, max-age=3600');
        if (s3Object.ContentLength !== undefined) {
          res.setHeader('Content-Length', String(s3Object.ContentLength));
        }
        res.status(200);
        const body = s3Object.Body;
        if (body && typeof (body as Readable).pipe === 'function') {
          (body as Readable).pipe(res);
        } else if (body && typeof (body as any).transformToByteArray === 'function') {
          const bytes = await (body as any).transformToByteArray();
          res.end(Buffer.from(bytes));
        } else {
          res.end();
        }
        return;
      }

      if (
        client.profilePicUrl &&
        /^https?:\/\//i.test(client.profilePicUrl) &&
        !/\/public\/clients\/.+\/profile-picture/i.test(client.profilePicUrl)
      ) {
        const controller = new AbortController();
        const timeout = setTimeout(() => controller.abort(), 5_000);
        try {
          const response = await fetch(client.profilePicUrl, { signal: controller.signal });
          if (response.ok) {
            const bytes = Buffer.from(await response.arrayBuffer());
            res.setHeader('Content-Type', response.headers.get('content-type') || 'image/jpeg');
            res.setHeader('Cache-Control', 'private, max-age=1800');
            res.status(200).end(bytes);
            return;
          }
        } catch {
          // URL externa expirada ou indisponível
        } finally {
          clearTimeout(timeout);
        }
      }

      res.status(404).end();
    } catch (error) {
      next(error);
    }
  }
}

export default new GetClientAvatarController();
