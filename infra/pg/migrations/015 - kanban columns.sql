-- @up
-- =============================================================================
-- 015 - Colunas dinâmicas do Kanban de Desenvolvimento (criar, renomear, excluir)
-- =============================================================================

CREATE TABLE IF NOT EXISTS dev_kanban_columns (
    id VARCHAR(64) PRIMARY KEY,
    title VARCHAR(120) NOT NULL,
    short_title VARCHAR(60) NOT NULL DEFAULT '',
    accent VARCHAR(24) NOT NULL DEFAULT '#64748b',
    wip_limit INTEGER CHECK (wip_limit IS NULL OR wip_limit > 0),
    is_done BOOLEAN NOT NULL DEFAULT FALSE,
    is_final_hidden BOOLEAN NOT NULL DEFAULT FALSE,
    position INTEGER NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_dev_kanban_columns_position
    ON dev_kanban_columns (position ASC, created_at ASC);

DROP TRIGGER IF EXISTS trg_dev_kanban_columns_updated_at ON dev_kanban_columns;
CREATE TRIGGER trg_dev_kanban_columns_updated_at
    BEFORE UPDATE ON dev_kanban_columns
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

INSERT INTO dev_kanban_columns (id, title, short_title, accent, wip_limit, is_done, is_final_hidden, position)
VALUES
    ('backlog', 'Backlog', 'Backlog', '#64748b', NULL, FALSE, FALSE, 0),
    ('backlog_refinado', 'Backlog Refinado', 'Refinado', '#f59e0b', NULL, FALSE, FALSE, 1),
    ('em_progresso', 'Em progresso - Ongoing', 'Em progresso', '#3b82f6', 10, FALSE, FALSE, 2),
    ('pausado', 'Pausado', 'Pausado', '#94a3b8', NULL, FALSE, FALSE, 3),
    ('a_testar', 'A Testar', 'A Testar', '#eab308', 15, FALSE, FALSE, 4),
    ('em_teste', 'Em teste - In test', 'Em teste', '#f97316', NULL, FALSE, FALSE, 5),
    ('a_liberar', 'A liberar - Deploy / Revisar Manuais', 'A liberar', '#a855f7', NULL, FALSE, FALSE, 6),
    ('em_producao', 'Em Produção - Done', 'Em Produção', '#10b981', NULL, TRUE, FALSE, 7),
    ('conferido', 'Conferido', 'Conferido', '#14b8a6', NULL, TRUE, TRUE, 8),
    ('entregas_versoes', 'Entregas / Versões', 'Entregas', '#06b6d4', NULL, TRUE, TRUE, 9)
ON CONFLICT (id) DO NOTHING;

-- Remove constraint CHECK fixa de developments.status e vincula à tabela dev_kanban_columns
ALTER TABLE developments
    ALTER COLUMN status TYPE VARCHAR(64);

ALTER TABLE developments
    DROP CONSTRAINT IF EXISTS developments_status_check;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'fk_developments_kanban_column'
    ) THEN
        ALTER TABLE developments
            ADD CONSTRAINT fk_developments_kanban_column
            FOREIGN KEY (status) REFERENCES dev_kanban_columns(id)
            ON UPDATE CASCADE
            ON DELETE RESTRICT;
    END IF;
END $$;

-- @down
ALTER TABLE developments DROP CONSTRAINT IF EXISTS fk_developments_kanban_column;
DROP TRIGGER IF EXISTS trg_dev_kanban_columns_updated_at ON dev_kanban_columns;
DROP TABLE IF EXISTS dev_kanban_columns;
