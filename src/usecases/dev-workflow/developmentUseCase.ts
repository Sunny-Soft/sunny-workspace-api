import { getPool, getRepository } from '@raymondfox/lite-orm';
import {
  Development,
  DevelopmentStatus,
  DevItemType,
  DevPriority,
  DevRelationType,
  SystemEntity,
  User,
} from '../../entities';
import {
  DEV_STATUS_LABELS,
  DONE_DEV_STATUSES,
  VALID_DEV_STATUSES,
} from '../../constants/dev-workflow.constants';
import { socketEmitter } from '../../services/realtime/socket-emitter.service';
import { workNotifications } from '../../services/work-notifications.service';
import { httpError } from '../../utils/http-error.util';
import { isUuid } from '../releases/systemUseCase';
import {
  addDevelopmentChecklistItem,
  addDevelopmentRelation,
  cleanupOrphanDevThreadAttachments,
  createDevelopmentChecklist,
  deleteDevelopmentChecklist,
  deleteDevelopmentChecklistItem,
  removeDevelopmentRelation,
  updateDevelopmentChecklist,
  updateDevelopmentChecklistItem,
} from './development-extras.service';
import { nextDevCode } from './devRequestUseCase';
import DevKanbanColumnUseCase from './devKanbanColumnUseCase';
import DevPriorityDeadlineUseCase from './devPriorityDeadlineUseCase';
import DevThreadUseCase, { DevActor } from './devThreadUseCase';

export { VALID_DEV_STATUSES };

const VALID_TYPES: DevItemType[] = ['bug', 'improvement', 'legislative'];
const VALID_PRIORITIES: DevPriority[] = ['low', 'medium', 'high', 'urgent'];

export default class DevelopmentUseCase {
  private readonly threads = new DevThreadUseCase();
  private readonly columns = new DevKanbanColumnUseCase();
  private readonly priorityDeadlines = new DevPriorityDeadlineUseCase();

  async list(
    filters?: {
      systemId?: string;
      assignedToId?: string;
      targetPackageId?: string;
      type?: string;
      priority?: string;
      search?: string;
      watchedOnly?: boolean;
    },
    viewerUserId?: string,
  ) {
    const db = getPool();
    const params: unknown[] = [];
    const where: string[] = [];

    if (filters?.systemId && isUuid(filters.systemId)) {
      params.push(filters.systemId);
      where.push(`d.system_id = $${params.length}::uuid`);
    }
    if (filters?.assignedToId && isUuid(filters.assignedToId)) {
      params.push(filters.assignedToId);
      where.push(`d.assigned_to_id = $${params.length}::uuid`);
    }
    if (filters?.targetPackageId && isUuid(filters.targetPackageId)) {
      params.push(filters.targetPackageId);
      where.push(`d.target_package_id = $${params.length}::uuid`);
    }
    if (filters?.type && VALID_TYPES.includes(filters.type as DevItemType)) {
      params.push(filters.type);
      where.push(`d.type = $${params.length}`);
    }
    if (filters?.priority && VALID_PRIORITIES.includes(filters.priority as DevPriority)) {
      params.push(filters.priority);
      where.push(`d.priority = $${params.length}`);
    }
    if (filters?.search?.trim()) {
      params.push(`%${filters.search.trim()}%`);
      where.push(
        `(d.dev_code ILIKE $${params.length} OR d.title ILIKE $${params.length} OR d.description ILIKE $${params.length} OR s.name ILIKE $${params.length} OR d.assigned_to_name ILIKE $${params.length})`,
      );
    }
    if (filters?.watchedOnly && viewerUserId && isUuid(viewerUserId)) {
      params.push(viewerUserId);
      where.push(
        `EXISTS (SELECT 1 FROM work_item_watchers w WHERE w.entity_type = 'development' AND w.entity_id = d.id AND w.user_id = $${params.length}::uuid)`,
      );
    }

    const whereSql = where.length ? `WHERE ${where.join(' AND ')}` : '';

    const [rowsRes, relRes, subRes, watchersMap, viewersMap, columnsMap] = await Promise.all([
      db.query(
        `SELECT
           d.id,
           d.dev_code AS "devCode",
           d.thread_id AS "threadId",
           d.parent_id AS "parentId",
           pd.dev_code AS "parentDevCode",
           pd.title AS "parentTitle",
           d.is_blocking_parent AS "isBlockingParent",
           d.title,
           d.description,
           d.type,
           d.priority,
           d.status,
           d.position,
           d.system_id AS "systemId",
           s.name AS "systemName",
           s.color AS "systemColor",
           d.module_name AS "moduleName",
           d.target_package_id AS "targetPackageId",
           rp.package_number AS "targetPackageNumber",
           rp.title AS "targetPackageTitle",
           d.target_system_version_id AS "targetSystemVersionId",
           sv.version_string AS "targetVersionString",
           d.assigned_to_id AS "assignedToId",
           d.assigned_to_name AS "assignedToName",
           d.created_by_id AS "createdById",
           d.created_by_name AS "createdByName",
           d.branch_name AS "branchName",
           d.pr_url AS "prUrl",
           d.due_date AS "dueDate",
           d.started_at AS "startedAt",
           d.completed_at AS "completedAt",
           d.labels,
           d.created_at AS "createdAt",
           d.updated_at AS "updatedAt",
           (SELECT COUNT(DISTINCT COALESCE(dr.company_id::text, dr.client_id::text, dr.id::text))::int
            FROM dev_requests dr WHERE dr.development_id = d.id) AS "clientsCount",
           (SELECT COUNT(*)::int FROM dev_requests dr WHERE dr.development_id = d.id) AS "requestsCount",
           (SELECT COUNT(*)::int FROM dev_comments dc WHERE dc.thread_id = d.thread_id AND dc.type = 'comment') AS "commentsCount",
           (SELECT COUNT(*)::int FROM dev_attachments da WHERE da.thread_id = d.thread_id) AS "attachmentsCount",
           (SELECT COUNT(*)::int FROM dev_checklist_items ci WHERE ci.development_id = d.id) AS "checklistTotal",
           (SELECT COUNT(*)::int FROM dev_checklist_items ci WHERE ci.development_id = d.id AND ci.completed = TRUE) AS "checklistDone"
         FROM developments d
         INNER JOIN systems s ON s.id = d.system_id
         LEFT JOIN developments pd ON pd.id = d.parent_id
         LEFT JOIN release_packages rp ON rp.id = d.target_package_id
         LEFT JOIN system_versions sv ON sv.id = d.target_system_version_id
         ${whereSql}
         ORDER BY d.position ASC, d.updated_at DESC`,
        params,
      ),
      db.query<{
        source_dev_id: string;
        target_dev_id: string;
        relation_type: DevRelationType;
        source_status: DevelopmentStatus;
      }>(
        `SELECT r.source_dev_id, r.target_dev_id, r.relation_type, ds.status AS source_status
         FROM development_relations r
         INNER JOIN developments ds ON ds.id = r.source_dev_id`,
      ),
      db.query<{
        id: string;
        parent_id: string;
        status: DevelopmentStatus;
        is_blocking_parent: boolean;
      }>(
        `SELECT id, parent_id, status, is_blocking_parent
         FROM developments
         WHERE parent_id IS NOT NULL`,
      ),
      workNotifications.getWatchersMap('development'),
      workNotifications.getViewersMap('development'),
      this.columns.getMap(),
    ]);

    const isDoneStatus = (st: string) => columnsMap.get(st)?.isDone ?? DONE_DEV_STATUSES.has(st);

    // Indexa dependências e subtarefas em O(N) para highlight instantâneo no hover do Kanban
    const blockedByMap = new Map<string, Set<string>>();
    const blocksMap = new Map<string, Set<string>>();
    const relatedMap = new Map<string, Set<string>>();
    const subtasksMap = new Map<string, { ids: string[]; total: number; done: number; blockingOpen: number }>();

    const addTo = (map: Map<string, Set<string>>, key: string, val: string) => {
      let s = map.get(key);
      if (!s) {
        s = new Set<string>();
        map.set(key, s);
      }
      s.add(val);
    };

    for (const rel of relRes.rows) {
      if (rel.relation_type === 'blocks') {
        addTo(blocksMap, rel.source_dev_id, rel.target_dev_id);
        addTo(blockedByMap, rel.target_dev_id, rel.source_dev_id);
      } else {
        addTo(relatedMap, rel.source_dev_id, rel.target_dev_id);
        addTo(relatedMap, rel.target_dev_id, rel.source_dev_id);
      }
    }

    for (const sub of subRes.rows) {
      let entry = subtasksMap.get(sub.parent_id);
      if (!entry) {
        entry = { ids: [], total: 0, done: 0, blockingOpen: 0 };
        subtasksMap.set(sub.parent_id, entry);
      }
      entry.ids.push(sub.id);
      entry.total += 1;
      if (isDoneStatus(sub.status)) {
        entry.done += 1;
      } else if (sub.is_blocking_parent) {
        entry.blockingOpen += 1;
      }
    }

    return rowsRes.rows.map((row) => {
      const sub = subtasksMap.get(row.id) || { ids: [], total: 0, done: 0, blockingOpen: 0 };
      const watcherIds = watchersMap.get(row.id) || [];
      const itemViews = viewersMap.get(row.id);
      const assigneeViewedAt =
        row.assignedToId && itemViews ? itemViews.get(row.assignedToId) ?? null : null;
      return {
        ...row,
        subtasksTotal: sub.total,
        subtasksDone: sub.done,
        subtasksBlockingOpen: sub.blockingOpen,
        subtaskIds: sub.ids,
        blockedByIds: Array.from(blockedByMap.get(row.id) || []),
        blocksIds: Array.from(blocksMap.get(row.id) || []),
        relatedIds: Array.from(relatedMap.get(row.id) || []),
        watcherIds,
        watchersCount: watcherIds.length,
        isWatching: viewerUserId ? watcherIds.includes(viewerUserId) : false,
        assigneeViewed: Boolean(assigneeViewedAt),
        assigneeViewedAt,
      };
    });
  }

  async getById(id: string, viewerUserId?: string, options?: { recordView?: boolean }) {
    if (!isUuid(id)) {
      throw httpError(404, 'Demanda de desenvolvimento não encontrada.', 'DEV_NOT_FOUND');
    }

    if (options?.recordView && viewerUserId && isUuid(viewerUserId)) {
      const existing = await getRepository(Development).findById(id);
      if (!existing) {
        throw httpError(404, 'Demanda de desenvolvimento não encontrada.', 'DEV_NOT_FOUND');
      }
      const viewRes = await workNotifications.recordView('development', id, viewerUserId);
      if (viewRes?.firstView) {
        socketEmitter.emitToTickets('dev:updated', { developmentId: id });
      }
    }

    const list = await this.list(undefined, viewerUserId);
    const base = list.find((item) => item.id === id);
    if (!base) throw httpError(404, 'Demanda de desenvolvimento não encontrada.', 'DEV_NOT_FOUND');

    const db = getPool();
    const [subtasksRes, relationsRes, checklistGroupsRes, checklistRes, requestsRes, watchers, activities] =
      await Promise.all([
      db.query(
        `SELECT
           d.id,
           d.dev_code AS "devCode",
           d.title,
           d.status,
           d.priority,
           d.is_blocking_parent AS "isBlockingParent",
           s.name AS "systemName",
           d.assigned_to_name AS "assignedToName"
         FROM developments d
         INNER JOIN systems s ON s.id = d.system_id
         WHERE d.parent_id = $1::uuid
         ORDER BY d.created_at ASC`,
        [id],
      ),
      db.query(
        `SELECT
           r.id,
           r.source_dev_id AS "sourceDevId",
           r.target_dev_id AS "targetDevId",
           r.relation_type AS "relationType",
           CASE WHEN r.source_dev_id = $1::uuid THEN 'outgoing' ELSE 'incoming' END AS "direction",
           other_d.id AS "otherDevId",
           other_d.dev_code AS "otherDevCode",
           other_d.title AS "otherTitle",
           other_d.status AS "otherStatus",
           s.name AS "otherSystemName",
           other_d.assigned_to_name AS "otherAssignedToName"
         FROM development_relations r
         INNER JOIN developments other_d
           ON other_d.id = CASE WHEN r.source_dev_id = $1::uuid THEN r.target_dev_id ELSE r.source_dev_id END
         INNER JOIN systems s ON s.id = other_d.system_id
         WHERE r.source_dev_id = $1::uuid OR r.target_dev_id = $1::uuid
         ORDER BY r.created_at ASC`,
        [id],
      ),
      db.query<{
        id: string;
        developmentId: string;
        title: string;
        position: number;
        createdAt: Date;
      }>(
        `SELECT
           id,
           development_id AS "developmentId",
           title,
           position,
           created_at AS "createdAt"
         FROM dev_checklists
         WHERE development_id = $1::uuid
         ORDER BY position ASC, created_at ASC`,
        [id],
      ).catch(() => ({ rows: [] as Array<{ id: string; developmentId: string; title: string; position: number; createdAt: Date }> })),
      db.query<{
        id: string;
        developmentId: string;
        checklistId?: string | null;
        label: string;
        completed: boolean;
        position: number;
        completedByName?: string | null;
        completedAt?: Date | null;
      }>(
        `SELECT
           id,
           development_id AS "developmentId",
           checklist_id AS "checklistId",
           label,
           completed,
           position,
           completed_by_name AS "completedByName",
           completed_at AS "completedAt"
         FROM dev_checklist_items
         WHERE development_id = $1::uuid
         ORDER BY position ASC, created_at ASC`,
        [id],
      ),
      db.query(
        `SELECT
           dr.id,
           dr.request_code AS "requestCode",
           dr.title,
           dr.status,
           COALESCE(c.trade_name, c.name, dr.company_name) AS "companyName",
           dr.ticket_id AS "ticketId",
           t.code AS "ticketCode",
           cl.name AS "clientName",
           dr.created_at AS "createdAt"
         FROM dev_requests dr
         LEFT JOIN companies c ON c.id = dr.company_id
         LEFT JOIN tickets t ON t.id = dr.ticket_id
         LEFT JOIN clients cl ON cl.id = dr.client_id
         WHERE dr.development_id = $1::uuid
         ORDER BY dr.created_at DESC`,
        [id],
      ),
      workNotifications.listWatchers('development', id),
      workNotifications.listActivities('development', id, 40),
    ]);

    const itemsByGroup = new Map<string, typeof checklistRes.rows>();
    const ungroupedItems: typeof checklistRes.rows = [];
    for (const item of checklistRes.rows) {
      if (item.checklistId) {
        const listForGroup = itemsByGroup.get(item.checklistId) || [];
        listForGroup.push(item);
        itemsByGroup.set(item.checklistId, listForGroup);
      } else {
        ungroupedItems.push(item);
      }
    }

    const checklists = checklistGroupsRes.rows.map((g) => ({
      id: g.id,
      developmentId: g.developmentId,
      title: g.title,
      position: g.position,
      items: itemsByGroup.get(g.id) || [],
    }));
    if (ungroupedItems.length > 0) {
      if (checklists.length > 0) {
        checklists[0].items.push(...ungroupedItems);
      } else {
        checklists.push({
          id: 'default',
          developmentId: id,
          title: 'Checklist',
          position: 0,
          items: ungroupedItems,
        });
      }
    }

    return {
      ...base,
      subtasks: subtasksRes.rows,
      relations: relationsRes.rows,
      checklist: checklistRes.rows,
      checklists,
      linkedRequests: requestsRes.rows,
      watchers,
      activities,
      watchersCount: watchers.length,
      isWatching: viewerUserId ? watchers.some((w) => w.id === viewerUserId) : base.isWatching,
    };
  }

  async toggleWatch(id: string, userId: string, desiredState?: boolean) {
    const existing = await getRepository(Development).findById(id);
    if (!existing) throw httpError(404, 'Demanda não encontrada.', 'DEV_NOT_FOUND');
    const result = await workNotifications.toggleWatcher('development', id, userId, desiredState);
    socketEmitter.emitToTickets('dev:updated', { developmentId: id });
    return result;
  }

  async setMemberWatcher(id: string, targetUserId: string, watching: boolean) {
    if (!isUuid(targetUserId)) {
      throw httpError(400, 'Usuário inválido.', 'INVALID_USER_ID');
    }
    const existing = await getRepository(Development).findById(id);
    if (!existing) throw httpError(404, 'Demanda não encontrada.', 'DEV_NOT_FOUND');
    if (watching) {
      await workNotifications.addWatcher('development', id, targetUserId);
    } else {
      await workNotifications.removeWatcher('development', id, targetUserId);
    }
    const watchers = await workNotifications.listWatchers('development', id);
    socketEmitter.emitToTickets('dev:updated', { developmentId: id });
    return { watchersCount: watchers.length, watchers };
  }

  async create(
    input: {
      title: string;
      description?: string;
      type?: DevItemType;
      priority?: DevPriority;
      status?: DevelopmentStatus;
      systemId: string;
      moduleName?: string;
      parentId?: string | null;
      isBlockingParent?: boolean;
      assignedToId?: string | null;
      targetPackageId?: string | null;
      targetSystemVersionId?: string | null;
      branchName?: string;
      prUrl?: string;
      dueDate?: string | null;
      startedAt?: string | null;
      labels?: string[];
    },
    actor: DevActor,
  ) {
    const title = (input.title || '').trim();
    if (!title) throw httpError(400, 'Título da demanda é obrigatório.', 'TITLE_REQUIRED');
    if (!input.systemId || !isUuid(input.systemId)) {
      throw httpError(400, 'Selecione o sistema da demanda.', 'SYSTEM_REQUIRED');
    }

    const system = await getRepository(SystemEntity).findById(input.systemId);
    if (!system) throw httpError(404, 'Sistema não encontrado.', 'SYSTEM_NOT_FOUND');

    let parentDev: Development | null = null;
    if (input.parentId && isUuid(input.parentId)) {
      parentDev = await getRepository(Development).findById(input.parentId);
      if (!parentDev) throw httpError(404, 'Demanda pai não encontrada.', 'PARENT_DEV_NOT_FOUND');
    }

    const assignee =
      input.assignedToId && isUuid(input.assignedToId)
        ? await getRepository(User).findById(input.assignedToId)
        : null;

    const columnsMap = await this.columns.getMap();
    const defaultColId = await this.columns.getDefaultColumnId();
    const status: DevelopmentStatus =
      input.status && columnsMap.has(input.status) ? input.status : defaultColId;
    const targetCol = columnsMap.get(status);
    const statusTitle = targetCol?.title || DEV_STATUS_LABELS[status] || status;
    const isDone = targetCol?.isDone ?? DONE_DEV_STATUSES.has(status);

    const maxPosRes = await getPool().query<{ maxPos: number }>(
      `SELECT COALESCE(MAX(position), -1)::int AS "maxPos" FROM developments WHERE status = $1`,
      [status],
    );

    const threadId = await this.threads.createThread();
    const devCode = await nextDevCode();

    const effectivePriority: DevPriority = VALID_PRIORITIES.includes(input.priority as DevPriority)
      ? (input.priority as DevPriority)
      : 'medium';
    const effectiveStartedAt = input.startedAt
      ? new Date(input.startedAt)
      : status === 'em_progresso'
        ? new Date()
        : null;
    const effectiveDueDate =
      input.dueDate !== undefined
        ? input.dueDate || null
        : await this.priorityDeadlines.calculateDueDateIso(
            effectivePriority,
            effectiveStartedAt || new Date(),
          );

    const created = await getRepository(Development).insert({
      devCode,
      threadId,
      parentId: parentDev?.id ?? null,
      isBlockingParent: input.isBlockingParent !== undefined ? Boolean(input.isBlockingParent) : true,
      title,
      description: (input.description || '').trim(),
      type: VALID_TYPES.includes(input.type as DevItemType) ? (input.type as DevItemType) : 'improvement',
      priority: effectivePriority,
      status,
      position: (maxPosRes.rows[0]?.maxPos ?? -1) + 1,
      systemId: system.id,
      moduleName: (input.moduleName || '').trim(),
      targetPackageId:
        input.targetPackageId && isUuid(input.targetPackageId) ? input.targetPackageId : null,
      targetSystemVersionId:
        input.targetSystemVersionId && isUuid(input.targetSystemVersionId)
          ? input.targetSystemVersionId
          : null,
      assignedToId: assignee?.id ?? null,
      assignedToName: assignee?.username ?? '',
      createdById: actor.userId,
      createdByName: actor.username,
      branchName: (input.branchName || '').trim(),
      prUrl: (input.prUrl || '').trim(),
      dueDate: effectiveDueDate,
      startedAt: effectiveStartedAt,
      completedAt: isDone ? new Date() : null,
      labels: Array.isArray(input.labels) ? input.labels.filter(Boolean) : [],
    });

    await this.threads.addSystemEvent(
      threadId,
      parentDev
        ? `Subtarefa ${devCode} criada por ${actor.username} vinculada à demanda pai ${parentDev.devCode}.`
        : `Demanda ${devCode} criada por ${actor.username}.`,
      actor,
    );

    // Inscreve automaticamente criador e responsável como seguidores e marca o criador como visualizado
    await workNotifications.addWatcher('development', created.id, actor.userId);
    await workNotifications.recordView('development', created.id, actor.userId);
    if (assignee?.id) {
      await workNotifications.addWatcher('development', created.id, assignee.id);
    }

    await workNotifications.recordActivityAndNotify({
      entityType: 'development',
      entityId: created.id,
      actionType: 'created',
      actorId: actor.userId,
      actorName: actor.username,
      message: parentDev
        ? `Criou subtarefa dependente de ${parentDev.devCode} em "${statusTitle}"`
        : `Criou o cartão na lista ${statusTitle}`,
      cardCode: created.devCode,
      cardTitle: created.title,
      boardLabel: 'Desenvolvimento',
      listLabel: statusTitle,
      startedAt: created.startedAt || created.createdAt,
      extraRecipientIds: [assignee?.id],
    });

    if (parentDev) {
      const parentStatusTitle =
        columnsMap.get(parentDev.status)?.title ||
        DEV_STATUS_LABELS[parentDev.status] ||
        parentDev.status;
      await this.threads.addSystemEvent(
        parentDev.threadId,
        `${actor.username} abriu a subtarefa dependente ${devCode} ("${created.title}").`,
        actor,
      );
      await workNotifications.recordActivityAndNotify({
        entityType: 'development',
        entityId: parentDev.id,
        actionType: 'subtask_created',
        actorId: actor.userId,
        actorName: actor.username,
        message: `Abriu a subtarefa ${created.devCode}: "${created.title}"`,
        cardCode: parentDev.devCode,
        cardTitle: parentDev.title,
        boardLabel: 'Desenvolvimento',
        listLabel: parentStatusTitle,
        startedAt: parentDev.startedAt || parentDev.createdAt,
        extraRecipientIds: [parentDev.assignedToId, parentDev.createdById],
      });
    }

    socketEmitter.emitToTickets('dev:updated', { developmentId: created.id });
    return this.getById(created.id, actor.userId);
  }

  async update(
    id: string,
    input: Partial<{
      title: string;
      description: string;
      type: DevItemType;
      priority: DevPriority;
      status: DevelopmentStatus;
      systemId: string;
      moduleName: string;
      isBlockingParent: boolean;
      assignedToId: string | null;
      targetPackageId: string | null;
      targetSystemVersionId: string | null;
      branchName: string;
      prUrl: string;
      dueDate: string | null;
      startedAt: string | null;
      labels: string[];
    }>,
    actor: DevActor,
  ) {
    const repo = getRepository(Development);
    const existing = await repo.findById(id);
    if (!existing) throw httpError(404, 'Demanda não encontrada.', 'DEV_NOT_FOUND');

    const patch: Record<string, unknown> = {};
    if (input.title !== undefined && input.title.trim()) patch.title = input.title.trim();
    if (input.description !== undefined) patch.description = input.description.trim();
    if (input.type !== undefined && VALID_TYPES.includes(input.type)) patch.type = input.type;
    if (input.priority !== undefined && VALID_PRIORITIES.includes(input.priority)) {
      patch.priority = input.priority;
    }
    if (input.systemId !== undefined && isUuid(input.systemId)) patch.systemId = input.systemId;
    if (input.moduleName !== undefined) patch.moduleName = input.moduleName.trim();
    if (input.isBlockingParent !== undefined) patch.isBlockingParent = Boolean(input.isBlockingParent);
    if (input.branchName !== undefined) patch.branchName = input.branchName.trim();
    if (input.prUrl !== undefined) patch.prUrl = input.prUrl.trim();
    if (input.dueDate !== undefined) patch.dueDate = input.dueDate || null;
    if (input.startedAt !== undefined) {
      patch.startedAt = input.startedAt ? new Date(input.startedAt) : null;
    }
    if (input.labels !== undefined && Array.isArray(input.labels)) patch.labels = input.labels;
    if (input.targetPackageId !== undefined) {
      patch.targetPackageId =
        input.targetPackageId && isUuid(input.targetPackageId) ? input.targetPackageId : null;
    }
    if (input.targetSystemVersionId !== undefined) {
      patch.targetSystemVersionId =
        input.targetSystemVersionId && isUuid(input.targetSystemVersionId)
          ? input.targetSystemVersionId
          : null;
    }

    if (input.assignedToId !== undefined) {
      if (input.assignedToId && isUuid(input.assignedToId)) {
        const u = await getRepository(User).findById(input.assignedToId);
        patch.assignedToId = u?.id ?? null;
        patch.assignedToName = u?.username ?? '';
      } else {
        patch.assignedToId = null;
        patch.assignedToName = '';
      }
    }

    const columnsMap = await this.columns.getMap();
    const statusChanged =
      input.status !== undefined &&
      columnsMap.has(input.status) &&
      input.status !== existing.status;

    if (statusChanged && input.status) {
      patch.status = input.status;
      if (input.status === 'em_progresso' && !existing.startedAt) patch.startedAt = new Date();
      const targetIsDone = columnsMap.get(input.status)?.isDone ?? DONE_DEV_STATUSES.has(input.status);
      if (targetIsDone && !existing.completedAt) patch.completedAt = new Date();
    }

    if (Object.keys(patch).length > 0) {
      await repo.update({ id }, patch);
    }

    // Se a descrição HTML foi atualizada, limpa anexos da thread que não são mais referenciados na descrição
    if (typeof patch.description === 'string') {
      await cleanupOrphanDevThreadAttachments(
        this.threads,
        existing.threadId,
        patch.description,
      ).catch(() => undefined);
    }

    const effectiveStatus = (statusChanged && input.status ? input.status : existing.status) as DevelopmentStatus;
    const effectiveStatusTitle =
      columnsMap.get(effectiveStatus)?.title || DEV_STATUS_LABELS[effectiveStatus] || effectiveStatus;
    const effectiveTitle = typeof patch.title === 'string' ? patch.title : existing.title;
    const assigneeChanged =
      patch.assignedToId !== undefined && patch.assignedToId !== existing.assignedToId;

    if (assigneeChanged && typeof patch.assignedToId === 'string' && patch.assignedToId) {
      await workNotifications.addWatcher('development', existing.id, patch.assignedToId);
    }

    if (statusChanged && input.status) {
      await this.afterStatusChanged(existing, input.status, actor, columnsMap);
    } else if (assigneeChanged) {
      const nextName = String(patch.assignedToName || '').trim();
      await workNotifications.recordActivityAndNotify({
        entityType: 'development',
        entityId: existing.id,
        actionType: 'assigned',
        actorId: actor.userId,
        actorName: actor.username,
        message: nextName ? `Atribuiu o cartão a ${nextName}` : 'Removeu o responsável do cartão',
        cardCode: existing.devCode,
        cardTitle: effectiveTitle,
        boardLabel: 'Desenvolvimento',
        listLabel: effectiveStatusTitle,
        startedAt: existing.startedAt || existing.createdAt,
        extraRecipientIds: [
          existing.assignedToId,
          typeof patch.assignedToId === 'string' ? patch.assignedToId : null,
          existing.createdById,
        ],
      });
    } else if (patch.dueDate !== undefined || patch.targetPackageId !== undefined || patch.priority !== undefined) {
      const details: string[] = [];
      if (patch.priority !== undefined) details.push(`prioridade para ${String(patch.priority)}`);
      if (patch.dueDate !== undefined) details.push(patch.dueDate ? `prazo para ${String(patch.dueDate).slice(0, 10)}` : 'removeu o prazo');
      if (patch.targetPackageId !== undefined) details.push(patch.targetPackageId ? 'vinculou a um pacote de versão' : 'removeu o pacote destino');
      await workNotifications.recordActivityAndNotify({
        entityType: 'development',
        entityId: existing.id,
        actionType: 'updated',
        actorId: actor.userId,
        actorName: actor.username,
        message: `Atualizou ${details.join(', ')}`,
        cardCode: existing.devCode,
        cardTitle: effectiveTitle,
        boardLabel: 'Desenvolvimento',
        listLabel: effectiveStatusTitle,
        startedAt: existing.startedAt || existing.createdAt,
        extraRecipientIds: [existing.assignedToId, existing.createdById],
      });
    }

    socketEmitter.emitToTickets('dev:updated', { developmentId: id });
    return this.getById(id, actor.userId);
  }

  async move(
    id: string,
    toStatus: DevelopmentStatus,
    toPosition: number,
    actor: DevActor,
  ) {
    const columnsMap = await this.columns.getMap();
    if (!toStatus || !columnsMap.has(toStatus)) {
      throw httpError(400, 'Coluna de destino inválida.', 'INVALID_STATUS');
    }
    const repo = getRepository(Development);
    const existing = await repo.findById(id);
    if (!existing) throw httpError(404, 'Demanda não encontrada.', 'DEV_NOT_FOUND');

    const statusChanged = existing.status !== toStatus;
    const patch: Record<string, unknown> = {
      status: toStatus,
      position: Math.max(0, Math.floor(Number(toPosition) || 0)),
    };
    const targetIsDone = columnsMap.get(toStatus)?.isDone ?? DONE_DEV_STATUSES.has(toStatus);
    if (toStatus === 'em_progresso' && !existing.startedAt) patch.startedAt = new Date();
    if (targetIsDone && !existing.completedAt) patch.completedAt = new Date();

    await repo.update({ id }, patch);

    if (statusChanged) {
      await this.afterStatusChanged(existing, toStatus, actor, columnsMap);
    }

    socketEmitter.emitToTickets('dev:updated', { developmentId: id, status: toStatus });
    return this.getById(id, actor.userId);
  }

  private async afterStatusChanged(
    existing: Development,
    nextStatus: DevelopmentStatus,
    actor: DevActor,
    columnsMap?: Map<string, { title: string; isDone: boolean }>,
  ) {
    const map = columnsMap || (await this.columns.getMap());
    const fromLabel = map.get(existing.status)?.title || DEV_STATUS_LABELS[existing.status] || existing.status;
    const toLabel = map.get(nextStatus)?.title || DEV_STATUS_LABELS[nextStatus] || nextStatus;
    const nextIsDone = map.get(nextStatus)?.isDone ?? DONE_DEV_STATUSES.has(nextStatus);
    const prevIsDone = map.get(existing.status)?.isDone ?? DONE_DEV_STATUSES.has(existing.status);

    await this.threads.addSystemEvent(
      existing.threadId,
      `${actor.username} moveu ${existing.devCode} de "${fromLabel}" para "${toLabel}".`,
      actor,
    );

    await workNotifications.recordActivityAndNotify({
      entityType: 'development',
      entityId: existing.id,
      actionType: 'status_changed',
      actorId: actor.userId,
      actorName: actor.username,
      message: `Movido para a lista ${toLabel}`,
      cardCode: existing.devCode,
      cardTitle: existing.title,
      boardLabel: 'Desenvolvimento',
      listLabel: toLabel,
      startedAt: existing.startedAt || existing.createdAt,
      metadata: {
        fromStatus: existing.status,
        toStatus: nextStatus,
        fromLabel,
        toLabel,
      },
      extraRecipientIds: [existing.assignedToId, existing.createdById],
    });

    // Sincroniza solicitações vinculadas quando a demanda entra/sai de produção
    const db = getPool();
    if (nextIsDone) {
      await db.query(
        `UPDATE dev_requests SET status = 'concluida' WHERE development_id = $1::uuid AND status = 'aprovada'`,
        [existing.id],
      );
    } else if (prevIsDone) {
      await db.query(
        `UPDATE dev_requests SET status = 'aprovada' WHERE development_id = $1::uuid AND status = 'concluida'`,
        [existing.id],
      );
    }
    socketEmitter.emitToTickets('dev-request:updated', { developmentId: existing.id });
  }

  // ---------- Relações Jira (blocks / relates_to / duplicates) ----------

  async addRelation(
    devId: string,
    input: { targetDevId: string; relationType: DevRelationType; direction?: 'outgoing' | 'incoming' },
    actor: DevActor,
  ) {
    await addDevelopmentRelation(devId, input, actor);
    return this.getById(devId);
  }

  async removeRelation(devId: string, relationId: string) {
    await removeDevelopmentRelation(devId, relationId);
    return this.getById(devId);
  }

  // ---------- Checklists / Critérios de aceite ----------

  async createChecklist(devId: string, title?: string) {
    return createDevelopmentChecklist(devId, title);
  }

  async updateChecklist(
    devId: string,
    checklistId: string,
    patch: { title?: string; position?: number },
  ) {
    return updateDevelopmentChecklist(devId, checklistId, patch);
  }

  async deleteChecklist(devId: string, checklistId: string) {
    await deleteDevelopmentChecklist(devId, checklistId);
  }

  async addChecklistItem(devId: string, label: string, checklistId?: string | null) {
    return addDevelopmentChecklistItem(devId, label, checklistId);
  }

  async updateChecklistItem(
    devId: string,
    itemId: string,
    patch: { completed?: boolean; label?: string },
    actor: DevActor,
  ) {
    return updateDevelopmentChecklistItem(devId, itemId, patch, actor);
  }

  async deleteChecklistItem(devId: string, itemId: string) {
    await deleteDevelopmentChecklistItem(devId, itemId);
  }
}
