import { connectDatabase, disconnectDatabase, executeMigrations } from '../infra/database';
import logger from '../logger';
import { syncCompaniesFromChamados } from '../services/chamados-companies.service';

const log = logger.scope('ChamadosSync');

async function main() {
  const args = process.argv.slice(2);
  const importMissing = args.includes('--import-missing');
  const overwriteTechnicalSheet = args.includes('--overwrite-sheets');
  const dryRun = args.includes('--dry-run');

  log.info(
    `Iniciando sincronização de empresas e fichas técnicas do Chamados (importMissing=${importMissing}, overwriteSheets=${overwriteTechnicalSheet}, dryRun=${dryRun})...`,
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
    });

    log.success('Sincronização com Chamados finalizada:');
    log.info(`  Registros recebidos da API Chamados: ${summary.fetchedFromChamados} (únicos: ${summary.uniqueChamados})`);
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
