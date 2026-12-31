import { SocketClient } from '@sunnysoft/sdk/socket/node';
import { UserStatus } from '../../entities';
import { getRedis } from '../../infra/redis';
import {
  getSocketServer,
  ticketsRoom,
  departmentRoom,
  userRoom,
  roleRoom,
  sessionRoom,
} from '../../socket';

export interface SocketFocusState {
  focused: boolean;
  deviceType: 'desktop' | 'mobile';
  deviceInfo?: string;
  sessionId?: string;
  activeTicketId?: string | null;
  updatedAt: number;
}

export interface ActiveDevicePresence {
  clientId: string;
  sessionId?: string;
  deviceType: 'desktop' | 'mobile';
  deviceInfo?: string;
  focused: boolean;
  activeTicketId?: string | null;
  status: 'online' | 'away';
  updatedAt: number;
}

export interface PresenceTransition {
  userId: string;
  username?: string;
  previousStatus: UserStatus;
  status: UserStatus;
  isOnline: boolean;
  changed: boolean;
}

const FOCUS_TTL_MS = 45_000;
const REDIS_PRESENCE_TTL_SECONDS = 90;

const focusByClientId = new Map<string, { userId: string } & SocketFocusState>();
const socketClientById = new Map<string, SocketClient>();
const activeSocketsByUserId = new Map<string, Set<string>>();
const activeSocketsBySessionId = new Map<string, Set<string>>();
const usernameByUserId = new Map<string, string>();
const lastStatusByUserId = new Map<string, UserStatus>();

function presenceHashKey(userId: string): string {
  return `presence:u:${userId}`;
}

function syncDeviceToRedis(userId: string, clientId: string, state: SocketFocusState | null): void {
  const redis = getRedis();
  if (!redis) return;
  const key = presenceHashKey(userId);
  if (!state) {
    void redis.hdel(key, clientId).catch(() => undefined);
    return;
  }
  const payload = JSON.stringify({
    sessionId: state.sessionId || null,
    deviceType: state.deviceType,
    deviceInfo: state.deviceInfo || null,
    focused: state.focused,
    activeTicketId: state.activeTicketId || null,
    updatedAt: state.updatedAt,
  });
  void redis
    .pipeline()
    .hset(key, clientId, payload)
    .expire(key, REDIS_PRESENCE_TTL_SECONDS)
    .exec()
    .catch(() => undefined);
}

function computeUserStatus(userId: string, now = Date.now()): UserStatus {
  const sockets = activeSocketsByUserId.get(userId);
  if (!sockets || sockets.size === 0) return 'offline';

  for (const clientId of sockets) {
    const entry = focusByClientId.get(clientId);
    if (entry && entry.focused && now - entry.updatedAt <= FOCUS_TTL_MS) {
      return 'online';
    }
  }

  return 'away';
}

function recordTransition(userId: string, username?: string, now = Date.now()): PresenceTransition {
  if (username) {
    usernameByUserId.set(userId, username);
  }
  const resolvedUsername = username || usernameByUserId.get(userId);
  const previousStatus: UserStatus = lastStatusByUserId.get(userId) ?? 'offline';
  const status = computeUserStatus(userId, now);

  if (status === 'offline') {
    lastStatusByUserId.delete(userId);
    usernameByUserId.delete(userId);
  } else {
    lastStatusByUserId.set(userId, status);
  }

  return {
    userId,
    username: resolvedUsername,
    previousStatus,
    status,
    isOnline: status !== 'offline',
    changed: status !== previousStatus,
  };
}

export const presenceStore = {
  registerSocket(
    userId: string,
    clientId: string,
    username?: string,
    initialFocused = true,
    options?: { sessionId?: string; deviceInfo?: string; client?: SocketClient },
  ): PresenceTransition {
    let set = activeSocketsByUserId.get(userId);
    if (!set) {
      set = new Set<string>();
      activeSocketsByUserId.set(userId, set);
    }
    set.add(clientId);

    if (options?.sessionId) {
      let sessSet = activeSocketsBySessionId.get(options.sessionId);
      if (!sessSet) {
        sessSet = new Set<string>();
        activeSocketsBySessionId.set(options.sessionId, sessSet);
      }
      sessSet.add(clientId);
    }

    if (options?.client) {
      socketClientById.set(clientId, options.client);
    }

    const state: SocketFocusState = {
      focused: initialFocused,
      deviceType: 'desktop',
      deviceInfo: options?.deviceInfo,
      sessionId: options?.sessionId,
      activeTicketId: null,
      updatedAt: Date.now(),
    };
    focusByClientId.set(clientId, { userId, ...state });
    syncDeviceToRedis(userId, clientId, state);
    return recordTransition(userId, username);
  },

  unregisterSocket(userId: string, clientId: string, username?: string): PresenceTransition {
    const existing = focusByClientId.get(clientId);
    focusByClientId.delete(clientId);
    socketClientById.delete(clientId);

    if (existing?.sessionId) {
      const sessSet = activeSocketsBySessionId.get(existing.sessionId);
      if (sessSet) {
        sessSet.delete(clientId);
        if (sessSet.size === 0) {
          activeSocketsBySessionId.delete(existing.sessionId);
        }
      }
    }

    const set = activeSocketsByUserId.get(userId);
    if (set) {
      set.delete(clientId);
      if (set.size === 0) {
        activeSocketsByUserId.delete(userId);
      }
    }

    syncDeviceToRedis(userId, clientId, null);
    return recordTransition(userId, username);
  },

  setFocus(
    userId: string,
    clientId: string,
    focused: boolean,
    deviceType: 'desktop' | 'mobile' = 'desktop',
    username?: string,
    activeTicketId?: string | null,
  ): PresenceTransition {
    let set = activeSocketsByUserId.get(userId);
    if (!set) {
      set = new Set<string>();
      activeSocketsByUserId.set(userId, set);
    }
    set.add(clientId);

    const prev = focusByClientId.get(clientId);
    const state: SocketFocusState = {
      focused,
      deviceType,
      deviceInfo: prev?.deviceInfo,
      sessionId: prev?.sessionId,
      activeTicketId: activeTicketId !== undefined ? activeTicketId : (prev?.activeTicketId ?? null),
      updatedAt: Date.now(),
    };
    focusByClientId.set(clientId, { userId, ...state });
    syncDeviceToRedis(userId, clientId, state);
    return recordTransition(userId, username);
  },

  sweepExpiredFocus(now = Date.now()): PresenceTransition[] {
    const transitions: PresenceTransition[] = [];
    for (const userId of activeSocketsByUserId.keys()) {
      const transition = recordTransition(userId, undefined, now);
      if (transition.changed) {
        transitions.push(transition);
      }
    }
    return transitions;
  },

  getUserStatus(userId: string): UserStatus {
    return computeUserStatus(userId);
  },

  isUserFocused(userId: string, deviceType?: 'desktop' | 'mobile'): boolean {
    const now = Date.now();
    const sockets = activeSocketsByUserId.get(userId);
    if (!sockets) return false;
    for (const clientId of sockets) {
      const entry = focusByClientId.get(clientId);
      if (!entry) continue;
      if (deviceType && entry.deviceType !== deviceType) continue;
      if (entry.focused && now - entry.updatedAt <= FOCUS_TTL_MS) {
        return true;
      }
    }
    return false;
  },

  isUserViewingTicket(userId: string, ticketId: string): boolean {
    if (!userId || !ticketId) return false;
    const now = Date.now();
    const sockets = activeSocketsByUserId.get(userId);
    if (!sockets) return false;
    for (const clientId of sockets) {
      const entry = focusByClientId.get(clientId);
      if (
        entry &&
        entry.focused &&
        entry.activeTicketId === ticketId &&
        now - entry.updatedAt <= FOCUS_TTL_MS
      ) {
        return true;
      }
    }
    return false;
  },

  getUserActiveDevices(userId: string): ActiveDevicePresence[] {
    const now = Date.now();
    const sockets = activeSocketsByUserId.get(userId);
    if (!sockets) return [];
    const devices: ActiveDevicePresence[] = [];
    for (const clientId of sockets) {
      const entry = focusByClientId.get(clientId);
      if (!entry) continue;
      const isFocused = entry.focused && now - entry.updatedAt <= FOCUS_TTL_MS;
      devices.push({
        clientId,
        sessionId: entry.sessionId,
        deviceType: entry.deviceType,
        deviceInfo: entry.deviceInfo,
        focused: isFocused,
        activeTicketId: entry.activeTicketId ?? null,
        status: isFocused ? 'online' : 'away',
        updatedAt: entry.updatedAt,
      });
    }
    return devices;
  },

  getSessionClients(sessionId: string): SocketClient[] {
    const ids = activeSocketsBySessionId.get(sessionId);
    if (!ids) return [];
    const clients: SocketClient[] = [];
    for (const id of ids) {
      const c = socketClientById.get(id);
      if (c) clients.push(c);
    }
    return clients;
  },

  getOnlineUserIds(): string[] {
    return Array.from(activeSocketsByUserId.keys());
  },

  isUserConnected(userId: string): boolean {
    const set = activeSocketsByUserId.get(userId);
    return Boolean(set && set.size > 0);
  },

  reset(): void {
    focusByClientId.clear();
    socketClientById.clear();
    activeSocketsByUserId.clear();
    activeSocketsBySessionId.clear();
    usernameByUserId.clear();
    lastStatusByUserId.clear();
  },
};

export const socketEmitter = {
  emitToTickets<T = unknown>(event: string, data: T): number {
    const server = getSocketServer();
    if (!server) return 0;
    return server.to(ticketsRoom()).sendEvent(event, data);
  },

  emitToDepartment<T = unknown>(department: string, event: string, data: T): number {
    const server = getSocketServer();
    if (!server || !department) return 0;
    return server.to(departmentRoom(department)).sendEvent(event, data);
  },

  emitToUser<T = unknown>(userId: string, event: string, data: T): number {
    const server = getSocketServer();
    if (!server || !userId) return 0;
    return server.to(userRoom(userId)).sendEvent(event, data);
  },

  emitToSession<T = unknown>(sessionId: string, event: string, data: T): number {
    const server = getSocketServer();
    if (!server || !sessionId) return 0;
    return server.to(sessionRoom(sessionId)).sendEvent(event, data);
  },

  disconnectSession(sessionId: string, reason = 'SESSION_REVOKED'): number {
    if (!sessionId) return 0;
    const server = getSocketServer();
    if (server) {
      server.to(sessionRoom(sessionId)).sendEvent('session:revoked', {
        sessionId,
        reason,
        timestamp: new Date().toISOString(),
      });
    }
    const clients = presenceStore.getSessionClients(sessionId);
    let closed = 0;
    for (const client of clients) {
      try {
        const rawWs = (client as any).ws || (client as any).socket;
        if (rawWs && typeof rawWs.close === 'function') {
          rawWs.close(4001, reason);
          closed += 1;
        } else if (typeof (client as any).close === 'function') {
          (client as any).close(4001, reason);
          closed += 1;
        }
      } catch {
        // Ignora socket já fechado
      }
    }
    return closed;
  },

  emitToUsers<T = unknown>(userIds: Iterable<string>, event: string, data: T): number {
    const server = getSocketServer();
    if (!server) return 0;
    const uniqueIds = new Set<string>();
    for (const id of userIds) {
      if (id) uniqueIds.add(id);
    }
    let totalSent = 0;
    for (const uid of uniqueIds) {
      totalSent += server.to(userRoom(uid)).sendEvent(event, data);
    }
    return totalSent;
  },

  emitToRole<T = unknown>(role: string, event: string, data: T): number {
    const server = getSocketServer();
    if (!server || !role) return 0;
    return server.to(roleRoom(role)).sendEvent(event, data);
  },
};
