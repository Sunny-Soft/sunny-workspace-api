import * as Firebird from 'node-firebird';

export interface FirebirdConnectionConfig {
  host: string;
  port: number;
  database: string;
  user: string;
  password: string;
}

export function getFirebirdConfigFromEnv(): FirebirdConnectionConfig | null {
  const host = (process.env.FIREBIRD_HOST || '').trim();
  const database = (process.env.FIREBIRD_DATABASE || process.env.FIREBIRD_PATH || '').trim();
  const user = (process.env.FIREBIRD_USER || '').trim();
  const password = (process.env.FIREBIRD_PASSWORD || '').trim();
  const port = Number(process.env.FIREBIRD_PORT || 3050) || 3050;

  if (!host || !database || !user || !password) {
    return null;
  }

  return { host, port, database, user, password };
}

export function attachFirebird(config: FirebirdConnectionConfig): Promise<Firebird.Database> {
  const options = {
    host: config.host,
    port: config.port,
    database: config.database,
    user: config.user,
    password: config.password,
    lowercase_keys: false,
    authPlugins: ['Srp256', 'Srp', 'Legacy_Auth'],
  } as Firebird.Options;

  return new Promise((resolve, reject) => {
    Firebird.attach(options, (err, db) => {
      if (err) return reject(err);
      resolve(db);
    });
  });
}

export function queryFirebird<T = Record<string, any>>(
  db: Firebird.Database,
  sql: string,
  params: unknown[] = [],
): Promise<T[]> {
  return new Promise((resolve, reject) => {
    db.query(sql, params, (err, result) => {
      if (err) return reject(err);
      resolve((result || []) as T[]);
    });
  });
}

export function detachFirebird(db: Firebird.Database): Promise<void> {
  return new Promise((resolve) => {
    db.detach(() => resolve());
  });
}
