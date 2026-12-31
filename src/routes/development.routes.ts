import { Router } from 'express';
import { AuthenticatedRequest, authMiddleware } from '../middleware/auth.middleware';
import DevKanbanColumnUseCase from '../usecases/dev-workflow/devKanbanColumnUseCase';
import DevPriorityDeadlineUseCase from '../usecases/dev-workflow/devPriorityDeadlineUseCase';
import DevelopmentUseCase from '../usecases/dev-workflow/developmentUseCase';

const router = Router();
const useCase = new DevelopmentUseCase();
const columnUseCase = new DevKanbanColumnUseCase();
const priorityDeadlineUseCase = new DevPriorityDeadlineUseCase();

router.use(authMiddleware);

router.get('/priority-deadlines', async (_req, res, next) => {
  try {
    const items = await priorityDeadlineUseCase.list();
    res.json(items);
  } catch (err) {
    next(err);
  }
});

router.put('/priority-deadlines', async (req: AuthenticatedRequest, res, next) => {
  try {
    const items = Array.isArray(req.body?.items) ? req.body.items : req.body;
    const updated = await priorityDeadlineUseCase.updateAll(items, req.auth!.username);
    res.json(updated);
  } catch (err) {
    next(err);
  }
});

router.get('/columns', async (_req, res, next) => {
  try {
    const columns = await columnUseCase.list();
    res.json(columns);
  } catch (err) {
    next(err);
  }
});

router.post('/columns', async (req, res, next) => {
  try {
    const created = await columnUseCase.create(req.body || {});
    res.status(201).json(created);
  } catch (err) {
    next(err);
  }
});

router.patch('/columns/:columnId', async (req, res, next) => {
  try {
    const updated = await columnUseCase.update(String(req.params.columnId), req.body || {});
    res.json(updated);
  } catch (err) {
    next(err);
  }
});

router.delete('/columns/:columnId', async (req, res, next) => {
  try {
    const moveTo =
      typeof req.body?.moveCardsToColumnId === 'string'
        ? req.body.moveCardsToColumnId
        : typeof req.query.moveCardsToColumnId === 'string'
          ? req.query.moveCardsToColumnId
          : null;
    const result = await columnUseCase.remove(String(req.params.columnId), moveTo);
    res.json(result);
  } catch (err) {
    next(err);
  }
});

router.get('/', async (req: AuthenticatedRequest, res, next) => {
  try {
    const items = await useCase.list(
      {
        systemId: typeof req.query.systemId === 'string' ? req.query.systemId : undefined,
        assignedToId: typeof req.query.assignedToId === 'string' ? req.query.assignedToId : undefined,
        targetPackageId: typeof req.query.targetPackageId === 'string' ? req.query.targetPackageId : undefined,
        type: typeof req.query.type === 'string' ? req.query.type : undefined,
        priority: typeof req.query.priority === 'string' ? req.query.priority : undefined,
        search: typeof req.query.search === 'string' ? req.query.search : undefined,
        watchedOnly: req.query.watchedOnly === 'true' || req.query.watchedOnly === '1',
      },
      req.auth?.userId,
    );
    res.json(items);
  } catch (err) {
    next(err);
  }
});

router.get('/:id', async (req: AuthenticatedRequest, res, next) => {
  try {
    const recordView = req.query.trackView !== 'false';
    const detail = await useCase.getById(String(req.params.id), req.auth?.userId, { recordView });
    res.json(detail);
  } catch (err) {
    next(err);
  }
});

router.post('/:id/watch', async (req: AuthenticatedRequest, res, next) => {
  try {
    const desired =
      req.body?.watching !== undefined ? Boolean(req.body.watching) : undefined;
    const result = await useCase.toggleWatch(
      String(req.params.id),
      req.auth!.userId,
      desired,
    );
    res.json(result);
  } catch (err) {
    next(err);
  }
});

router.delete('/:id/watch', async (req: AuthenticatedRequest, res, next) => {
  try {
    const result = await useCase.toggleWatch(
      String(req.params.id),
      req.auth!.userId,
      false,
    );
    res.json(result);
  } catch (err) {
    next(err);
  }
});

router.post('/:id/watchers/:userId', async (req: AuthenticatedRequest, res, next) => {
  try {
    const result = await useCase.setMemberWatcher(
      String(req.params.id),
      String(req.params.userId),
      true,
    );
    res.json(result);
  } catch (err) {
    next(err);
  }
});

router.delete('/:id/watchers/:userId', async (req: AuthenticatedRequest, res, next) => {
  try {
    const result = await useCase.setMemberWatcher(
      String(req.params.id),
      String(req.params.userId),
      false,
    );
    res.json(result);
  } catch (err) {
    next(err);
  }
});

router.post('/', async (req: AuthenticatedRequest, res, next) => {
  try {
    const created = await useCase.create(req.body || {}, {
      userId: req.auth!.userId,
      username: req.auth!.username,
    });
    res.status(201).json(created);
  } catch (err) {
    next(err);
  }
});

router.patch('/:id', async (req: AuthenticatedRequest, res, next) => {
  try {
    const updated = await useCase.update(String(req.params.id), req.body || {}, {
      userId: req.auth!.userId,
      username: req.auth!.username,
    });
    res.json(updated);
  } catch (err) {
    next(err);
  }
});

router.patch('/:id/move', async (req: AuthenticatedRequest, res, next) => {
  try {
    const updated = await useCase.move(
      String(req.params.id),
      req.body?.status,
      req.body?.position ?? 0,
      { userId: req.auth!.userId, username: req.auth!.username },
    );
    res.json(updated);
  } catch (err) {
    next(err);
  }
});

router.post('/:id/relations', async (req: AuthenticatedRequest, res, next) => {
  try {
    const updated = await useCase.addRelation(String(req.params.id), req.body || {}, {
      userId: req.auth!.userId,
      username: req.auth!.username,
    });
    res.status(201).json(updated);
  } catch (err) {
    next(err);
  }
});

router.delete('/:id/relations/:relationId', async (req, res, next) => {
  try {
    const updated = await useCase.removeRelation(
      String(req.params.id),
      String(req.params.relationId),
    );
    res.json(updated);
  } catch (err) {
    next(err);
  }
});

router.post('/:id/checklists', async (req, res, next) => {
  try {
    const created = await useCase.createChecklist(String(req.params.id), req.body?.title);
    res.status(201).json(created);
  } catch (err) {
    next(err);
  }
});

router.patch('/:id/checklists/:checklistId', async (req, res, next) => {
  try {
    const updated = await useCase.updateChecklist(
      String(req.params.id),
      String(req.params.checklistId),
      req.body || {},
    );
    res.json(updated);
  } catch (err) {
    next(err);
  }
});

router.delete('/:id/checklists/:checklistId', async (req, res, next) => {
  try {
    await useCase.deleteChecklist(String(req.params.id), String(req.params.checklistId));
    res.status(204).end();
  } catch (err) {
    next(err);
  }
});

router.post('/:id/checklist', async (req, res, next) => {
  try {
    const created = await useCase.addChecklistItem(
      String(req.params.id),
      req.body?.label,
      req.body?.checklistId ?? null,
    );
    res.status(201).json(created);
  } catch (err) {
    next(err);
  }
});

router.patch('/:id/checklist/:itemId', async (req: AuthenticatedRequest, res, next) => {
  try {
    const updated = await useCase.updateChecklistItem(
      String(req.params.id),
      String(req.params.itemId),
      req.body || {},
      { userId: req.auth!.userId, username: req.auth!.username },
    );
    res.json(updated);
  } catch (err) {
    next(err);
  }
});

router.delete('/:id/checklist/:itemId', async (req, res, next) => {
  try {
    await useCase.deleteChecklistItem(String(req.params.id), String(req.params.itemId));
    res.status(204).end();
  } catch (err) {
    next(err);
  }
});

export default router;
