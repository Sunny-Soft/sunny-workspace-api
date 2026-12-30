/**
 * Importa artigos da Base de Conhecimento antiga para o PostgreSQL + Object Storage (S3).
 *
 * Suporta duas origens:
 *   1. Firebird do Chamados legado (tabelas BC_CATEGORIAS, BC_ARTIGOS, BC_REVISOES,
 *      BC_PERMISSOES_EQUIPES, BC_PERMISSOES_PESSOAS + HTMLs em https://base.sunnysoft.com.br):
 *        npm run import-legacy-kb -- --from-firebird [--dry-run]
 *      (também selecionado automaticamente se FIREBIRD_HOST/PASSWORD estiverem definidos e
 *       nenhum arquivo JSON for passado como argumento)
 *   2. Arquivo JSON exportado (BC/api/data/base-antiga-completa.json ou legacy-articles.json):
 *        npm run import-legacy-kb -- [caminho-opcional.json] [--dry-run]
 *
 * Idempotente por `legacy_id` (não sobrescreve artigos já revisados ou revogados na base nova).
 */
import { readFile } from 'node:fs/promises';
import path from 'node:path';
import { randomUUID } from 'node:crypto';
import { getPool } from '@raymondfox/lite-orm';
import { connectDatabase, disconnectDatabase, executeMigrations } from '../infra/database';
import {
  attachFirebird,
  detachFirebird,
  getFirebirdConfigFromEnv,
  queryFirebird,
} from '../infra/firebird';
import { ensureStorageBucket } from '../infra/storage';
import {
  buildKbDocumentStorageKey,
  cleanKbHtml,
  extractAndUploadInlineImages,
  htmlToPlainText,
  linkMediaReferencesToDocument,
  makeKbSummary,
  saveKbDocumentHtml,
  slugifyKb,
  uniqueKbSlug,
} from '../utils/kb.util';

interface LegacyArticle {
  legacyId: number;
  categoryId: number;
  category: string;
  title: string;
  html: string;
  keywords?: string;
  author?: string;
  updatedAt?: string | Date;
  attachment?: string;
  visibility?: 'publico' | 'interno';
  views?: number;
  allowedTeamNames?: string[];
  allowedUserHints?: string[];
}

const DEFAULT_LEGACY_KB_BASE_URL = 'https://base.sunnysoft.com.br';

function getLegacyKbBaseUrl(): string {
  return (process.env.LEGACY_KB_BASE_URL || DEFAULT_LEGACY_KB_BASE_URL).trim().replace(/\/+$/, '');
}

function fixImages(html: string): string {
  const baseUrl = getLegacyKbBaseUrl();
  return (html || '').replace(/(<img[^>]*?\ssrc=")([^"]+)"/gi, (m, pre, src) => {
    if (src.startsWith('data:')) return m;
    if (/^https?:\/\//i.test(src)) return `${pre}${src.replace(/^http:\/\//i, 'https://')}"`;
    return `${pre}${baseUrl}/${src.replace(/^\.?\//, '')}"`;
  });
}

function parseDate(raw?: string | Date | null): Date {
  if (raw instanceof Date && !Number.isNaN(raw.getTime())) return raw;
  const str = String(raw || '').trim();
  const m = /^(\d{2})\/(\d{2})\/(\d{4})(?: (\d{2}):(\d{2}))?/.exec(str);
  if (m) return new Date(`${m[3]}-${m[2]}-${m[1]}T${m[4] || '00'}:${m[5] || '00'}:00-03:00`);
  const parsed = new Date(str);
  return Number.isNaN(parsed.getTime()) ? new Date() : parsed;
}

function dropTitleBlock(html: string, titles: string[]): string {
  const m = /^\s*<div[^>]*>[\s\S]*?<\/div>/i.exec(html);
  if (!m) return html;
  const text = htmlToPlainText(m[0]).toLowerCase();
  return titles.some((t) => t.toLowerCase() === text) ? html.slice(m[0].length) : html;
}

function normalizeLookup(value?: string | null): string {
  return String(value || '')
    .normalize('NFD')
    .replace(/[\u0300-\u036f]/g, '')
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, ' ')
    .trim();
}

async function fetchArticleHtml(rawContent: string | null | undefined): Promise<string> {
  const content = String(rawContent || '').trim();
  if (!content) return '';
  if (content.includes('<')) return content;

  const baseUrl = getLegacyKbBaseUrl();
  const url = /^https?:\/\//i.test(content) ? content : `${baseUrl}/${content.replace(/^\/+/, '')}`;
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), 15_000);
  try {
    const res = await fetch(url, { signal: controller.signal });
    if (!res.ok) return '';
    return await res.text();
  } catch {
    return '';
  } finally {
    clearTimeout(timeout);
  }
}

async function loadArticlesFromFirebird(): Promise<LegacyArticle[]> {
  const fbConfig = getFirebirdConfigFromEnv();
  if (!fbConfig) {
    throw new Error(
      'Credenciais Firebird não configuradas. Defina FIREBIRD_HOST, FIREBIRD_DATABASE, FIREBIRD_USER e FIREBIRD_PASSWORD.',
    );
  }

  console.log(`Conectando ao Firebird (${fbConfig.host}:${fbConfig.port} ${fbConfig.database})...`);
  const fb = await attachFirebird(fbConfig);
  try {
    const [categories, revisions, teams, teamPerms, userPerms, people] = await Promise.all([
      queryFirebird<{ CODCATEGORIA: number; CATEGORIA: string }>(
        fb,
        `SELECT CODCATEGORIA, CATEGORIA FROM BC_CATEGORIAS ORDER BY CODCATEGORIA`,
      ),
      queryFirebird<{
        CODREVISAO: number;
        CODARTIGO: number;
        TITULO: string;
        AUTOR: number | null;
        DHATUALIZACAO: Date | null;
        DHPUBLICACAO: Date | null;
        REVISAO: number;
        CONTEUDO: string | null;
        STATUS: string | null;
        TAGS: string | null;
        PRIVACIDADE: number | null;
        CODCATEGORIA: number | null;
        ANEXO: string | null;
        VIEWS: number | null;
      }>(
        fb,
        `SELECT
           r.CODREVISAO,
           r.CODARTIGO,
           r.TITULO,
           r.AUTOR,
           r.DHATUALIZACAO,
           r.DHPUBLICACAO,
           r.REVISAO,
           r.CONTEUDO,
           r.STATUS,
           r.TAGS,
           r.PRIVACIDADE,
           r.CODCATEGORIA,
           r.ANEXO,
           r.VIEWS
         FROM BC_REVISOES r
         INNER JOIN BC_ARTIGOS a ON a.CODARTIGO = r.CODARTIGO
         WHERE TRIM(COALESCE(r.STATUS, '')) = 'P'
         ORDER BY r.CODARTIGO ASC, r.REVISAO DESC, r.CODREVISAO DESC`,
      ),
      queryFirebird<{ CODEQUIPE: number; DESCRICAO: string }>(
        fb,
        `SELECT CODEQUIPE, DESCRICAO FROM EQUIPE`,
      ),
      queryFirebird<{ IDARTIGO: number; IDEQUIPE: number }>(
        fb,
        `SELECT IDARTIGO, IDEQUIPE FROM BC_PERMISSOES_EQUIPES`,
      ),
      queryFirebird<{ IDARTIGO: number; IDPESSOA: number }>(
        fb,
        `SELECT IDARTIGO, IDPESSOA FROM BC_PERMISSOES_PESSOAS`,
      ),
      queryFirebird<{
        CODPESSOA: number;
        NOMERAZAO: string | null;
        APELIDOFANTASIA: string | null;
        USUARIO: string | null;
      }>(
        fb,
        `SELECT CODPESSOA, NOMERAZAO, APELIDOFANTASIA, USUARIO FROM PESSOAS WHERE AGENTE = 'S' OR USUARIO IS NOT NULL`,
      ),
    ]);

    const categoryNameById = new Map<number, string>();
    for (const c of categories) {
      categoryNameById.set(Number(c.CODCATEGORIA), String(c.CATEGORIA || '').trim() || `Categoria ${c.CODCATEGORIA}`);
    }

    const teamNameById = new Map<number, string>();
    for (const t of teams) {
      teamNameById.set(Number(t.CODEQUIPE), String(t.DESCRICAO || '').trim());
    }

    const personById = new Map<number, { name: string; username: string }>();
    for (const p of people) {
      const name = String(p.APELIDOFANTASIA || p.NOMERAZAO || p.USUARIO || '').trim();
      const username = String(p.USUARIO || '').trim();
      personById.set(Number(p.CODPESSOA), { name, username });
    }

    const teamNamesByArticle = new Map<number, string[]>();
    for (const tp of teamPerms) {
      const name = teamNameById.get(Number(tp.IDEQUIPE));
      if (!name) continue;
      const list = teamNamesByArticle.get(Number(tp.IDARTIGO)) || [];
      list.push(name);
      teamNamesByArticle.set(Number(tp.IDARTIGO), list);
    }

    const userHintsByArticle = new Map<number, string[]>();
    for (const up of userPerms) {
      const p = personById.get(Number(up.IDPESSOA));
      if (!p) continue;
      const list = userHintsByArticle.get(Number(up.IDARTIGO)) || [];
      if (p.username) list.push(p.username);
      if (p.name) list.push(p.name);
      userHintsByArticle.set(Number(up.IDARTIGO), list);
    }

    // Mantém apenas a revisão publicada mais recente de cada artigo
    const latestByArticle = new Map<number, (typeof revisions)[number]>();
    for (const rev of revisions) {
      const articleId = Number(rev.CODARTIGO);
      if (!latestByArticle.has(articleId)) {
        latestByArticle.set(articleId, rev);
      }
    }

    const selected = Array.from(latestByArticle.values());
    console.log(
      `Encontrados ${selected.length} artigos publicados no Firebird (${categories.length} categorias). Baixando HTMLs de ${getLegacyKbBaseUrl()}...`,
    );

    const out: LegacyArticle[] = [];
    let htmlFailed = 0;

    for (let i = 0; i < selected.length; i++) {
      const rev = selected[i];
      const articleId = Number(rev.CODARTIGO);
      const html = await fetchArticleHtml(rev.CONTEUDO);
      if (!html) htmlFailed += 1;

      const authorInfo = rev.AUTOR ? personById.get(Number(rev.AUTOR)) : undefined;
      const categoryId = Number(rev.CODCATEGORIA || 1);
      const category = categoryNameById.get(categoryId) || `Categoria ${categoryId}`;

      out.push({
        legacyId: articleId,
        categoryId,
        category,
        title: String(rev.TITULO || `Artigo #${articleId}`).trim(),
        html,
        keywords: String(rev.TAGS || '').replace(/;/g, ','),
        author: authorInfo?.name || authorInfo?.username || '',
        updatedAt: rev.DHPUBLICACAO || rev.DHATUALIZACAO || new Date(),
        attachment: String(rev.ANEXO || '').trim(),
        visibility: Number(rev.PRIVACIDADE) === 0 ? 'publico' : 'interno',
        views: Math.max(0, Number(rev.VIEWS || 0)),
        allowedTeamNames: teamNamesByArticle.get(articleId) || [],
        allowedUserHints: userHintsByArticle.get(articleId) || [],
      });

      if ((i + 1) % 25 === 0 || i + 1 === selected.length) {
        console.log(`  Progresso download HTML: ${i + 1}/${selected.length}`);
      }
    }

    if (htmlFailed > 0) {
      console.warn(`Aviso: ${htmlFailed} artigo(s) vieram com HTML vazio ou indisponível em ${getLegacyKbBaseUrl()}.`);
    }

    return out;
  } finally {
    await detachFirebird(fb);
  }
}

async function loadArticlesFromJson(explicitPath?: string): Promise<{
  articles: LegacyArticle[];
  publicIds: Set<number>;
}> {
  const bcDataDir = path.resolve(process.cwd(), '..', 'BC', 'api', 'data');
  const publicFile = path.join(bcDataDir, 'legacy-articles.json');
  const defaultSource = path.join(bcDataDir, 'base-antiga-completa.json');
  const sourceFile = explicitPath ? path.resolve(explicitPath) : defaultSource;

  let legacy: LegacyArticle[];
  try {
    legacy = JSON.parse(await readFile(sourceFile, 'utf8'));
  } catch {
    legacy = JSON.parse(await readFile(publicFile, 'utf8'));
  }

  let publicIds = new Set<number>();
  try {
    const pubList: LegacyArticle[] = JSON.parse(await readFile(publicFile, 'utf8'));
    publicIds = new Set(pubList.map((a) => Number(a.legacyId)));
  } catch {
    publicIds = new Set(legacy.map((a) => Number(a.legacyId)));
  }

  return { articles: legacy, publicIds };
}

async function main() {
  const args = process.argv.slice(2);
  const dryRun = args.includes('--dry-run');
  const forceFirebird = args.includes('--from-firebird') || args.includes('--firebird');
  const positionalPath = args.find((a) => !a.startsWith('--'));
  const useFirebird = forceFirebird || (!positionalPath && Boolean(getFirebirdConfigFromEnv()));

  let legacy: LegacyArticle[];
  let publicIds: Set<number> | null = null;

  if (useFirebird) {
    legacy = await loadArticlesFromFirebird();
  } else {
    const loaded = await loadArticlesFromJson(positionalPath);
    legacy = loaded.articles;
    publicIds = loaded.publicIds;
  }

  await connectDatabase();
  if (!dryRun) {
    await executeMigrations();
    await ensureStorageBucket();
  }

  const db = getPool();

  // Mapas para resolver permissões de equipes/usuários quando importado do Firebird
  const [pgDepts, pgUsers] = await Promise.all([
    db.query<{ id: string; name: string; slug: string }>(`SELECT id, name, slug FROM departments`),
    db.query<{ id: string; username: string; email: string | null }>(`SELECT id, username, email FROM users`),
  ]);

  const deptIdByKey = new Map<string, string>();
  for (const d of pgDepts.rows) {
    const k1 = normalizeLookup(d.name);
    const k2 = normalizeLookup(d.slug);
    if (k1) deptIdByKey.set(k1, d.id);
    if (k2) deptIdByKey.set(k2, d.id);
  }

  const userIdByKey = new Map<string, string>();
  for (const u of pgUsers.rows) {
    const k1 = normalizeLookup(u.username);
    const k2 = normalizeLookup(u.email);
    if (k1) userIdByKey.set(k1, u.id);
    if (k2) userIdByKey.set(k2, u.id);
  }

  const resolveDepartmentIds = (names?: string[]): string[] => {
    if (!names?.length) return [];
    const matched = new Set<string>();
    for (const raw of names) {
      const key = normalizeLookup(raw);
      if (!key) continue;
      const exact = deptIdByKey.get(key);
      if (exact) {
        matched.add(exact);
        continue;
      }
      for (const [k, id] of deptIdByKey.entries()) {
        if (k.includes(key) || key.includes(k)) {
          matched.add(id);
          break;
        }
      }
    }
    return Array.from(matched);
  };

  const resolveUserIds = (hints?: string[]): string[] => {
    if (!hints?.length) return [];
    const matched = new Set<string>();
    for (const raw of hints) {
      const key = normalizeLookup(raw);
      if (!key) continue;
      const id = userIdByKey.get(key);
      if (id) matched.add(id);
    }
    return Array.from(matched);
  };

  // Verifica se tabelas KB já existem (relevante apenas em --dry-run contra banco local sem migrations)
  const kbTablesCheck = await db.query<{ exists: boolean }>(
    `SELECT to_regclass('public.kb_categories') IS NOT NULL AS exists`,
  );
  const hasKbTables = Boolean(kbTablesCheck.rows[0]?.exists);

  // 1. Categorias
  const catIds = new Map<number, string>();
  for (const a of legacy) {
    if (catIds.has(a.categoryId)) continue;
    const baseSlug = slugifyKb(a.category, `categoria-${a.categoryId}`);
    if (!hasKbTables && dryRun) {
      catIds.set(a.categoryId, `dry-cat-${a.categoryId}`);
      continue;
    }
    const existingCat = await db.query<{ id: string }>(
      `SELECT id FROM kb_categories WHERE legacy_id = $1 OR slug = $2 LIMIT 1`,
      [a.categoryId, baseSlug],
    );
    if (existingCat.rows[0]) {
      catIds.set(a.categoryId, existingCat.rows[0].id);
      continue;
    }
    if (dryRun) {
      catIds.set(a.categoryId, `dry-cat-${a.categoryId}`);
      continue;
    }
    const inserted = await db.query<{ id: string }>(
      `INSERT INTO kb_categories (name, slug, description, sort_order, legacy_id)
       VALUES ($1, $2, '', 0, $3)
       RETURNING id`,
      [a.category.trim(), baseSlug, a.categoryId],
    );
    catIds.set(a.categoryId, inserted.rows[0].id);
  }

  // 2. Artigos (HTML no S3 + metadados/FTS no PostgreSQL)
  let created = 0;
  let updated = 0;
  let skipped = 0;

  const baseUrl = getLegacyKbBaseUrl();

  for (const a of legacy) {
    const title = a.title.replace(/^\[Manual\]\s*/i, '').trim();
    const rawClean = cleanKbHtml(dropTitleBlock(fixImages(a.html), [a.title.trim(), title]));
    const date = parseDate(a.updatedAt);
    const tags = [
      ...new Set(
        (a.keywords || '')
          .split(/[,;]+/)
          .map((t) => t.trim().toLowerCase())
          .filter((t) => t.length > 2 && !['como', 'fazer', 'para', 'com'].includes(t)),
      ),
    ];
    const visibility =
      a.visibility || (publicIds && publicIds.has(Number(a.legacyId)) ? 'publico' : 'interno');
    const categoryId = catIds.get(a.categoryId)!;
    const attachmentUrl = a.attachment
      ? /^https?:\/\//i.test(a.attachment)
        ? a.attachment
        : `${baseUrl}/${a.attachment.replace(/^\/+/, '')}`
      : '';
    const allowedDepartmentIds = resolveDepartmentIds(a.allowedTeamNames);
    const allowedUserIds = resolveUserIds(a.allowedUserHints);

    const existing =
      !hasKbTables && dryRun
        ? undefined
        : (
            await db.query<{
              id: string;
              documentId: string;
              status: string;
              contentStorageKey: string | null;
            }>(
              `SELECT id, document_id AS "documentId", status, content_storage_key AS "contentStorageKey"
               FROM kb_articles
               WHERE legacy_id = $1 AND revision = 1
               LIMIT 1`,
              [a.legacyId],
            )
          ).rows[0];
    if (existing) {
      const revCountRes = await db.query<{ total: number }>(
        `SELECT COUNT(*)::int AS total FROM kb_articles WHERE document_id = $1::uuid`,
        [existing.documentId],
      );
      if ((revCountRes.rows[0]?.total ?? 0) > 1 || existing.status !== 'publicado') {
        skipped++;
        continue;
      }

      if (!dryRun) {
        const processedHtml = await extractAndUploadInlineImages(rawClean, existing.documentId, null);
        const contentText = htmlToPlainText(processedHtml);
        const summary = makeKbSummary(contentText);
        const storageKey =
          existing.contentStorageKey || buildKbDocumentStorageKey(existing.documentId, 1, existing.id);
        await saveKbDocumentHtml(storageKey, processedHtml);

        await db.query(
          `UPDATE kb_articles
           SET title = $2, summary = $3, content_storage_key = $4, content_text = $5,
               tags = $6::text[], category_id = $7::uuid, visibility = $8,
               allowed_department_ids = CASE WHEN array_length($12::uuid[], 1) > 0 THEN $12::uuid[] ELSE allowed_department_ids END,
               allowed_user_ids = CASE WHEN array_length($13::uuid[], 1) > 0 THEN $13::uuid[] ELSE allowed_user_ids END,
               author = $9, attachment_url = $10, published_at = $11, updated_at = $11
           WHERE id = $1::uuid`,
          [
            existing.id,
            title,
            summary,
            storageKey,
            contentText,
            tags,
            categoryId,
            visibility,
            a.author || '',
            attachmentUrl,
            date,
            allowedDepartmentIds,
            allowedUserIds,
          ],
        );
        await linkMediaReferencesToDocument(processedHtml, existing.documentId);
      }
      updated++;
    } else {
      if (!dryRun) {
        const id = randomUUID();
        const documentId = id;
        const slug = await uniqueKbSlug(title, documentId);
        const processedHtml = await extractAndUploadInlineImages(rawClean, documentId, null);
        const contentText = htmlToPlainText(processedHtml);
        const summary = makeKbSummary(contentText);
        const storageKey = buildKbDocumentStorageKey(documentId, 1, id);
        await saveKbDocumentHtml(storageKey, processedHtml);

        await db.query(
          `INSERT INTO kb_articles (
              id, document_id, revision, title, slug, summary,
              content_storage_key, content_text, tags, category_id,
              visibility, allowed_department_ids, allowed_user_ids,
              status, author, created_by, published_at, published_by,
              attachment_url, views, legacy_id, created_at, updated_at
           ) VALUES (
              $1::uuid, $2::uuid, 1, $3, $4, $5,
              $6, $7, $8::text[], $9::uuid,
              $10, $15::uuid[], $16::uuid[],
              'publicado', $11, $11, $12, 'Importação da base antiga',
              $13, $17, $14, $12, $12
           )`,
          [
            id,
            documentId,
            title,
            slug,
            summary,
            storageKey,
            contentText,
            tags,
            categoryId,
            visibility,
            a.author || '',
            date,
            attachmentUrl,
            a.legacyId,
            allowedDepartmentIds,
            allowedUserIds,
            a.views ?? 0,
          ],
        );
        await linkMediaReferencesToDocument(processedHtml, documentId);
      }
      created++;
    }
  }

  const internos = legacy.filter(
    (a) => (a.visibility || (publicIds && publicIds.has(Number(a.legacyId)) ? 'publico' : 'interno')) === 'interno',
  ).length;
  const publicos = legacy.length - internos;

  console.log(
    `Importação (${useFirebird ? 'Firebird' : 'JSON'}${dryRun ? ' · DRY-RUN' : ''}) concluída: ${created} criados, ${updated} atualizados, ${skipped} ignorados, ${catIds.size} categorias (${publicos} públicos, ${internos} internos).`,
  );
  await disconnectDatabase();
}

main().catch(async (err) => {
  console.error('Erro na importação da Base de Conhecimento:', err);
  await disconnectDatabase().catch(() => undefined);
  process.exit(1);
});
