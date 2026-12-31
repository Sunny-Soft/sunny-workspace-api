-- @up
-- =============================================================================
-- 018 - Múltiplas checklists por demanda (Trello) + Tabela de Prazo por Prioridade
-- =============================================================================

-- 1. Grupos de Checklist por Demanda (permite adicionar várias checklists nomeadas estilo Trello)
CREATE TABLE IF NOT EXISTS dev_checklists (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    development_id UUID NOT NULL REFERENCES developments(id) ON DELETE CASCADE,
    title VARCHAR(160) NOT NULL DEFAULT 'Checklist',
    position INTEGER NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_dev_checklists_dev
    ON dev_checklists (development_id, position ASC, created_at ASC);

DROP TRIGGER IF EXISTS trg_dev_checklists_updated_at ON dev_checklists;
CREATE TRIGGER trg_dev_checklists_updated_at
    BEFORE UPDATE ON dev_checklists
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

ALTER TABLE dev_checklist_items
    ADD COLUMN IF NOT EXISTS checklist_id UUID REFERENCES dev_checklists(id) ON DELETE CASCADE;

CREATE INDEX IF NOT EXISTS idx_dev_checklist_items_group
    ON dev_checklist_items (checklist_id, position ASC, created_at ASC);

-- Backfill: cria uma checklist padrão para demandas que já possuíam itens sem grupo
INSERT INTO dev_checklists (development_id, title, position)
SELECT DISTINCT ci.development_id, 'Checklist', 0
FROM dev_checklist_items ci
WHERE ci.checklist_id IS NULL
  AND NOT EXISTS (
    SELECT 1 FROM dev_checklists c WHERE c.development_id = ci.development_id
  );

UPDATE dev_checklist_items ci
SET checklist_id = (
    SELECT c.id
    FROM dev_checklists c
    WHERE c.development_id = ci.development_id
    ORDER BY c.position ASC, c.created_at ASC
    LIMIT 1
)
WHERE ci.checklist_id IS NULL;

-- 2. Tabela de Prazo (SLA em dias) por Prioridade
CREATE TABLE IF NOT EXISTS dev_priority_deadlines (
    priority VARCHAR(20) PRIMARY KEY CHECK (priority IN ('urgent', 'high', 'medium', 'low')),
    label VARCHAR(60) NOT NULL,
    days INTEGER NOT NULL CHECK (days > 0 AND days <= 3650),
    color VARCHAR(24) NOT NULL DEFAULT '#6366f1',
    description VARCHAR(255) NOT NULL DEFAULT '',
    sort_order INTEGER NOT NULL DEFAULT 0,
    updated_by VARCHAR(120) NOT NULL DEFAULT '',
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

DROP TRIGGER IF EXISTS trg_dev_priority_deadlines_updated_at ON dev_priority_deadlines;
CREATE TRIGGER trg_dev_priority_deadlines_updated_at
    BEFORE UPDATE ON dev_priority_deadlines
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

INSERT INTO dev_priority_deadlines (priority, label, days, color, description, sort_order)
VALUES
    ('urgent', 'Urgente', 2, '#ef4444', 'Correções críticas ou bloqueios em produção', 0),
    ('high', 'Alta', 4, '#f97316', 'Demandas prioritárias com impacto relevante', 1),
    ('medium', 'Média', 15, '#3b82f6', 'Melhorias e correções de fluxo normal', 2),
    ('low', 'Baixa', 30, '#64748b', 'Ajustes cosméticos e melhorias de longo prazo', 3)
ON CONFLICT (priority) DO NOTHING;

-- @down
DROP TRIGGER IF EXISTS trg_dev_priority_deadlines_updated_at ON dev_priority_deadlines;
DROP TABLE IF EXISTS dev_priority_deadlines;
DROP INDEX IF EXISTS idx_dev_checklist_items_group;
ALTER TABLE dev_checklist_items DROP COLUMN IF EXISTS checklist_id;
DROP TRIGGER IF EXISTS trg_dev_checklists_updated_at ON dev_checklists;
DROP TABLE IF EXISTS dev_checklists;
