import { NextFunction, Response } from 'express';
import { AuthenticatedRequest } from './auth.middleware';

export function adminMiddleware(req: AuthenticatedRequest, res: Response, next: NextFunction) {
  if (req.auth?.role !== 'admin') {
    return res.status(403).json({ message: 'Apenas administradores podem realizar esta operação.', code: 'ADMIN_REQUIRED' });
  }
  return next();
}
