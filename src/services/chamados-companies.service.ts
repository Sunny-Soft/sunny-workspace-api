import { Pool } from 'pg';
import { getPool } from '@raymondfox/lite-orm';
import {
  attachFirebird,
  detachFirebird,
  getFirebirdConfigFromEnv,
  queryFirebird,
} from '../infra/firebird';

const DEFAULT_CHAMADOS_CLIENTS_URL = 'https://chamados.sunnysoft.com.br/methods/client/get';

export type ChamadosSyncSource = 'auto' | 'firebird' | 'api';

export interface ChamadosCompanyRecord {
  code: string;
  gecomCode: string | null;
  tradeName: string | null;
  address: string | null;
  name: string | null;
  cnpj: string | null;
  isActive: boolean;
  technicalSheet: string | null;
}

export interface SyncCompaniesFromChamadosResult {
  source: 'firebird' | 'api';
  fetchedFromChamados: number;
  uniqueChamados: number;
  totalInDatabase: number;
  matched: number;
  updated: number;
  cnpjFilled: number;
  technicalSheetFilled: number;
  technicalSheetOverwritten: number;
  imported: number;
  unmatchedExisting: number;
  dryRun: boolean;
}

function cleanString(value: unknown): string | null {
  if (value === null || value === undefined) return null;
  const text = String(value).replace(/\u00a0/g, ' ').trim();
  return text.length > 0 ? text : null;
}

function normalizeCnpj(value: unknown): string | null {
  const raw = cleanString(value);
  if (!raw) return null;
  const digits = raw.replace(/\D/g, '');
  if (digits.length === 14 || digits.length === 11) {
    return digits;
  }
  return raw.slice(0, 20);
}

function normalizeCodeKey(code: string | null | undefined): string | null {
  if (!code) return null;
  const trimmed = code.trim();
  if (!trimmed) return null;
  return trimmed;
}

function stripLeadingZeros(code: string): string {
  if (!/^\d+$/.test(code)) return code.toLowerCase();
  const stripped = code.replace(/^0+/, '');
  return stripped || '0';
}

function normalizeNameKey(name: string | null | undefined): string | null {
  if (!name) return null;
  const normalized = name
    .normalize('NFD')
    .replace(/[\u0300-\u036f]/g, '')
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, ' ')
    .trim();
  return normalized.length >= 3 ? normalized : null;
}

const NAMED_HTML_ENTITIES: Record<string, string> = {
  nbsp: ' ',
  amp: '&',
  lt: '<',
  gt: '>',
  quot: '"',
  apos: "'",
  aacute: 'á',
  Aacute: 'Á',
  agrave: 'à',
  Agrave: 'À',
  acirc: 'â',
  Acirc: 'Â',
  atilde: 'ã',
  Atilde: 'Ã',
  eacute: 'é',
  Eacute: 'É',
  ecirc: 'ê',
  Ecirc: 'Ê',
  iacute: 'í',
  Iacute: 'Í',
  oacute: 'ó',
  Oacute: 'Ó',
  ocirc: 'ô',
  Ocirc: 'Ô',
  otilde: 'õ',
  Otilde: 'Õ',
  uacute: 'ú',
  Uacute: 'Ú',
  ccedil: 'ç',
  Ccedil: 'Ç',
  ordm: 'º',
  ordf: 'ª',
  ndash: '–',
  mdash: '—',
  bull: '•',
};

function decodeHtmlEntities(input: string): string {
  return input
    .replace(/&#x([0-9a-f]+);/gi, (_, hex: string) => {
      const codePoint = Number.parseInt(hex, 16);
      return Number.isFinite(codePoint) ? String.fromCodePoint(codePoint) : '';
    })
    .replace(/&#(\d+);/g, (_, dec: string) => {
      const codePoint = Number.parseInt(dec, 10);
      return Number.isFinite(codePoint) ? String.fromCodePoint(codePoint) : '';
    })
    .replace(/&([a-z]+);/gi, (match, name: string) => NAMED_HTML_ENTITIES[name] ?? NAMED_HTML_ENTITIES[name.toLowerCase()] ?? match);
}

export function htmlToPlainText(html: unknown): string | null {
  const raw = cleanString(html);
  if (!raw) return null;
  const text = decodeHtmlEntities(
    raw
      .replace(/<br\s*\/?>/gi, '\n')
      .replace(/<\/(p|div|li|tr|h[1-6])>/gi, '\n')
      .replace(/<li[^>]*>/gi, '• ')
      .replace(/<[^>]+>/g, ''),
  )
    .replace(/[ \t]+\n/g, '\n')
    .replace(/\n{3,}/g, '\n\n')
    .trim();
  return text.length > 0 ? text : null;
}

export async function fetchChamadosCompanies(): Promise<{
  rawCount: number;
  records: ChamadosCompanyRecord[];
}> {
  const url = process.env.CHAMADOS_CLIENTS_API_URL || DEFAULT_CHAMADOS_CLIENTS_URL;
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), 20000);

  try {
    const response = await fetch(url, {
      method: 'GET',
      headers: { Accept: 'application/json' },
      signal: controller.signal,
    });

    if (!response.ok) {
      throw new Error(`Chamados API retornou status ${response.status}`);
    }

    const payload = (await response.json()) as {
      success?: string;
      response?: unknown[];
    };

    const rows = Array.isArray(payload?.response) ? payload.response : [];
    const byCode = new Map<string, ChamadosCompanyRecord>();

    for (const item of rows) {
      if (!Array.isArray(item)) continue;
      const code = normalizeCodeKey(cleanString(item[0]));
      if (!code) continue;

      const parsed: ChamadosCompanyRecord = {
        code,
        gecomCode: cleanString(item[1]),
        tradeName: cleanString(item[2]),
        address: cleanString(item[3]),
        name: cleanString(item[4]),
        cnpj: normalizeCnpj(item[5]),
        isActive: cleanString(item[6])?.toUpperCase() !== 'N',
        technicalSheet: htmlToPlainText(item[8]),
      };

      const existing = byCode.get(code);
      if (!existing) {
        byCode.set(code, parsed);
      } else {
        byCode.set(code, {
          code,
          gecomCode: existing.gecomCode || parsed.gecomCode,
          tradeName: existing.tradeName || parsed.tradeName,
          address: existing.address || parsed.address,
          name: existing.name || parsed.name,
          cnpj: existing.cnpj || parsed.cnpj,
          isActive: existing.isActive || parsed.isActive,
          technicalSheet: existing.technicalSheet || parsed.technicalSheet,
        });
      }
    }

    return {
      rawCount: rows.length,
      records: Array.from(byCode.values()),
    };
  } finally {
    clearTimeout(timeout);
  }
}

export async function fetchFirebirdCompanies(): Promise<{
  rawCount: number;
  records: ChamadosCompanyRecord[];
}> {
  const fbConfig = getFirebirdConfigFromEnv();
  if (!fbConfig) {
    throw new Error(
      'Credenciais Firebird não configuradas. Defina FIREBIRD_HOST, FIREBIRD_DATABASE, FIREBIRD_USER e FIREBIRD_PASSWORD.',
    );
  }

  const db = await attachFirebird(fbConfig);
  try {
    const rows = await queryFirebird<{
      CODPESSOA: number | string;
      CODEXTERNO: number | string | null;
      NOMERAZAO: string | null;
      APELIDOFANTASIA: string | null;
      CPFCNPJ: string | null;
      ATIVO: string | null;
      FICHATECNICA: string | null;
    }>(
      db,
      `SELECT
         CODPESSOA,
         CODEXTERNO,
         NOMERAZAO,
         APELIDOFANTASIA,
         CPFCNPJ,
         ATIVO,
         FICHATECNICA
       FROM PESSOAS
       WHERE CLIENTE = 'S'
       ORDER BY CODPESSOA`,
    );

    const byCode = new Map<string, ChamadosCompanyRecord>();

    for (const row of rows) {
      const code = normalizeCodeKey(cleanString(row.CODPESSOA));
      if (!code) continue;

      const parsed: ChamadosCompanyRecord = {
        code,
        gecomCode: cleanString(row.CODEXTERNO),
        tradeName: cleanString(row.APELIDOFANTASIA),
        address: null,
        name: cleanString(row.NOMERAZAO),
        cnpj: normalizeCnpj(row.CPFCNPJ),
        isActive: cleanString(row.ATIVO)?.toUpperCase() !== 'N',
        technicalSheet: htmlToPlainText(row.FICHATECNICA),
      };

      const existing = byCode.get(code);
      if (!existing) {
        byCode.set(code, parsed);
      } else {
        byCode.set(code, {
          code,
          gecomCode: existing.gecomCode || parsed.gecomCode,
          tradeName: existing.tradeName || parsed.tradeName,
          address: existing.address || parsed.address,
          name: existing.name || parsed.name,
          cnpj: existing.cnpj || parsed.cnpj,
          isActive: existing.isActive || parsed.isActive,
          technicalSheet: existing.technicalSheet || parsed.technicalSheet,
        });
      }
    }

    return {
      rawCount: rows.length,
      records: Array.from(byCode.values()),
    };
  } finally {
    await detachFirebird(db);
  }
}

export async function syncCompaniesFromChamados(options?: {
  importMissing?: boolean;
  overwriteTechnicalSheet?: boolean;
  dryRun?: boolean;
  source?: ChamadosSyncSource;
  pool?: Pool;
}): Promise<SyncCompaniesFromChamadosResult> {
  const pool = options?.pool || getPool();
  const importMissing = Boolean(options?.importMissing);
  const overwriteTechnicalSheet = Boolean(options?.overwriteTechnicalSheet);
  const dryRun = Boolean(options?.dryRun);
  const requestedSource = options?.source ?? 'auto';
  const resolvedSource: 'firebird' | 'api' =
    requestedSource === 'firebird'
      ? 'firebird'
      : requestedSource === 'api'
        ? 'api'
        : getFirebirdConfigFromEnv()
          ? 'firebird'
          : 'api';

  const { rawCount, records } =
    resolvedSource === 'firebird'
      ? await fetchFirebirdCompanies()
      : await fetchChamadosCompanies();

  const byExactCode = new Map<string, ChamadosCompanyRecord>();
  const byNumericCode = new Map<string, ChamadosCompanyRecord>();
  const byCnpjBuckets = new Map<string, ChamadosCompanyRecord[]>();
  const byNameBuckets = new Map<string, ChamadosCompanyRecord[]>();

  for (const rec of records) {
    byExactCode.set(rec.code, rec);
    const numKey = stripLeadingZeros(rec.code);
    if (!byNumericCode.has(numKey) || (!byNumericCode.get(numKey)!.cnpj && rec.cnpj)) {
      byNumericCode.set(numKey, rec);
    }

    const cnpjDigits = rec.cnpj ? rec.cnpj.replace(/\D/g, '') : '';
    if (cnpjDigits.length === 11 || cnpjDigits.length === 14) {
      const cnpjBucket = byCnpjBuckets.get(cnpjDigits) || [];
      cnpjBucket.push(rec);
      byCnpjBuckets.set(cnpjDigits, cnpjBucket);
    }

    const keys = new Set<string>();
    const tradeKey = normalizeNameKey(rec.tradeName);
    const nameKey = normalizeNameKey(rec.name);
    if (tradeKey) keys.add(tradeKey);
    if (nameKey) keys.add(nameKey);
    for (const key of keys) {
      const bucket = byNameBuckets.get(key) || [];
      bucket.push(rec);
      byNameBuckets.set(key, bucket);
    }
  }

  const existingRes = await pool.query<{
    id: string;
    code: string | null;
    name: string;
    trade_name: string | null;
    cnpj: string | null;
    address: string | null;
    technical_sheet: string | null;
    external_system_data: Record<string, unknown> | null;
  }>(
    `SELECT id, code, name, trade_name, cnpj, address, technical_sheet, external_system_data FROM companies`,
  );

  const usedCodes = new Set<string>();
  for (const row of existingRes.rows) {
    if (row.code) {
      usedCodes.add(row.code.trim());
      usedCodes.add(stripLeadingZeros(row.code.trim()));
    }
  }

  let matched = 0;
  let updated = 0;
  let cnpjFilled = 0;
  let technicalSheetFilled = 0;
  let technicalSheetOverwritten = 0;
  let unmatchedExisting = 0;
  const matchedChamadosCodes = new Set<string>();
  const syncedAt = new Date().toISOString();

  for (const row of existingRes.rows) {
    let record: ChamadosCompanyRecord | undefined;
    const rowCode = normalizeCodeKey(row.code);

    if (rowCode) {
      record = byExactCode.get(rowCode) || byNumericCode.get(stripLeadingZeros(rowCode));
    }

    if (!record && row.cnpj) {
      const rowCnpjDigits = row.cnpj.replace(/\D/g, '');
      if (rowCnpjDigits.length === 11 || rowCnpjDigits.length === 14) {
        const cnpjBucket = byCnpjBuckets.get(rowCnpjDigits);
        if (cnpjBucket && cnpjBucket.length === 1) {
          record = cnpjBucket[0];
        }
      }
    }

    if (!record) {
      const nameCandidates = [normalizeNameKey(row.trade_name), normalizeNameKey(row.name)].filter(
        (k): k is string => Boolean(k),
      );
      for (const key of nameCandidates) {
        const bucket = byNameBuckets.get(key);
        if (bucket && bucket.length === 1) {
          record = bucket[0];
          break;
        }
      }
    }

    if (!record) {
      unmatchedExisting += 1;
      continue;
    }

    matched += 1;
    matchedChamadosCodes.add(record.code);

    const nextCnpj = record.cnpj || row.cnpj || null;
    const nextTradeName = record.tradeName || row.trade_name || null;
    const nextName = record.name || row.name;
    const nextAddress = record.address || row.address || null;
    const currentSheet = cleanString(row.technical_sheet);
    const nextTechnicalSheet =
      overwriteTechnicalSheet && record.technicalSheet
        ? record.technicalSheet
        : currentSheet
          ? row.technical_sheet
          : record.technicalSheet || null;

    let nextCode = row.code;
    if (!nextCode && !usedCodes.has(record.code)) {
      nextCode = record.code;
      usedCodes.add(record.code);
      usedCodes.add(stripLeadingZeros(record.code));
    }

    const hadCnpj = Boolean(cleanString(row.cnpj));
    const hadSheet = Boolean(currentSheet);
    const sheetChanged = nextTechnicalSheet !== row.technical_sheet;

    const changed =
      nextCode !== row.code ||
      nextName !== row.name ||
      nextTradeName !== row.trade_name ||
      nextCnpj !== row.cnpj ||
      nextAddress !== row.address ||
      sheetChanged;

    const currentExt =
      row.external_system_data && typeof row.external_system_data === 'object'
        ? row.external_system_data
        : {};
    const nextExt = {
      ...currentExt,
      chamados: {
        code: record.code,
        gecomCode: record.gecomCode,
        active: record.isActive,
        syncedAt,
      },
    };

    if (changed || !currentExt['chamados']) {
      if (!dryRun) {
        await pool.query(
          `
          UPDATE companies
          SET
            code = $2,
            name = $3,
            trade_name = $4,
            cnpj = $5,
            address = $6,
            technical_sheet = $7,
            technical_sheet_updated_at = CASE WHEN $9::boolean THEN NOW() ELSE technical_sheet_updated_at END,
            external_system_data = $8::jsonb,
            updated_at = NOW()
          WHERE id = $1
          `,
          [
            row.id,
            nextCode,
            nextName,
            nextTradeName,
            nextCnpj,
            nextAddress,
            nextTechnicalSheet,
            JSON.stringify(nextExt),
            sheetChanged && Boolean(nextTechnicalSheet),
          ],
        );
      }

      if (changed) updated += 1;
      if (!hadCnpj && Boolean(nextCnpj)) cnpjFilled += 1;
      if (!hadSheet && Boolean(nextTechnicalSheet)) technicalSheetFilled += 1;
      if (hadSheet && sheetChanged && Boolean(nextTechnicalSheet)) technicalSheetOverwritten += 1;
    }
  }

  let imported = 0;
  if (importMissing) {
    for (const rec of records) {
      if (!rec.isActive) continue;
      if (matchedChamadosCodes.has(rec.code)) continue;
      if (usedCodes.has(rec.code) || usedCodes.has(stripLeadingZeros(rec.code))) continue;

      const resolvedName = rec.name || rec.tradeName || `Empresa ${rec.code}`;
      if (dryRun) {
        imported += 1;
        if (rec.technicalSheet) technicalSheetFilled += 1;
        usedCodes.add(rec.code);
        usedCodes.add(stripLeadingZeros(rec.code));
        continue;
      }

      const insertRes = await pool.query(
        `
        INSERT INTO companies (code, name, trade_name, cnpj, address, technical_sheet, technical_sheet_updated_at, external_system_data, is_active)
        VALUES ($1, $2, $3, $4, $5, $6::text, CASE WHEN $6::text IS NOT NULL THEN NOW() ELSE NULL END, $7::jsonb, TRUE)
        ON CONFLICT (code) DO NOTHING
        RETURNING id
        `,
        [
          rec.code,
          resolvedName,
          rec.tradeName,
          rec.cnpj,
          rec.address,
          rec.technicalSheet,
          JSON.stringify({
            chamados: {
              code: rec.code,
              gecomCode: rec.gecomCode,
              active: rec.isActive,
              syncedAt,
            },
          }),
        ],
      );

      if ((insertRes.rowCount ?? 0) > 0) {
        imported += 1;
        if (rec.technicalSheet) technicalSheetFilled += 1;
        usedCodes.add(rec.code);
        usedCodes.add(stripLeadingZeros(rec.code));
      }
    }
  }

  return {
    source: resolvedSource,
    fetchedFromChamados: rawCount,
    uniqueChamados: records.length,
    totalInDatabase: existingRes.rows.length + imported,
    matched,
    updated,
    cnpjFilled,
    technicalSheetFilled,
    technicalSheetOverwritten,
    imported,
    unmatchedExisting,
    dryRun,
  };
}
