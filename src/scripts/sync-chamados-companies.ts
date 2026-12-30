import { connectDatabase, disconnectDatabase, executeMigrations } from '../infra/database';
import logger from '../logger';
import { ChamadosSyncSource, syncCompaniesFromChamados } from '../services/chamados-companies.service';

const log = logger.scope('ChamadosSync');

function parseSourceFlag(args: string[]): ChamadosSyncSource {
  const raw = args.find((a) => a.startsWith('--source='))?.split('=')[1]?.trim().toLowerCase();
  if (raw === 'firebird' || raw === 'api') return raw;
  if (args.includes('--firebird')) return 'firebird';
  if (args.includes('--api')) return 'api';
  return 'auto';
}

async function main() {
  const args = process.argv.slice(2);
  const importMissing = args.includes('--import-missing');
  const overwriteTechnicalSheet = args.includes('--overwrite-sheets');
  const dryRun = args.includes('--dry-run');
  const source = parseSourceFlag(args);

  log.info(
    `Iniciando sincronização de empresas e fichas técnicas do Chamados (source=${source}, importMissing=${importMissing}, overwriteSheets=${overwriteTechnicalSheet}, dryRun=${dryRun})...`,
  );

  await connectDatabase();
  if (!dryRun) {
    await executeMigrations();
  }

  try {
    const summary = await syncCompaniesFromChamados({
      importMissing,
      overwriteTechnicalSheet,
      dryRun,
      source,
    });

    log.success(`Sincronização com Chamados finalizada (origem: ${summary.source.toUpperCase()}):`);
    log.info(`  Registros recebidos do Chamados:     ${summary.fetchedFromChamados} (únicos: ${summary.uniqueChamados})`);
    log.info(`  Empresas no Workspace:               ${summary.totalInDatabase}`);
    log.info(`  Empresas correspondidas:             ${summary.matched} (sem correspondência: ${summary.unmatchedExisting})`);
    log.info(`  Empresas atualizadas:                ${summary.updated}`);
    log.info(`  CNPJs preenchidos:                   ${summary.cnpjFilled}`);
    log.info(`  Fichas técnicas importadas:          ${summary.technicalSheetFilled}`);
    log.info(`  Fichas técnicas sobrescritas:        ${summary.technicalSheetOverwritten}`);
    log.info(`  Novas empresas importadas:           ${summary.imported}`);
    if (summary.dryRun) {
      log.warn('Modo --dry-run ativo: nenhuma alteração foi gravada no banco de dados.');
    }
  } finally {
    await disconnectDatabase();
  }
}

main().catch((err) => {
  log.fatal(`Falha na sincronização com o Chamados: ${err?.message || String(err)}`);
  process.exit(1);
});
