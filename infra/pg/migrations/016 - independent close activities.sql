-- @up
-- =============================================================================
-- 016 - Atividades de encerramento independentes dos motivos (relação N:N)
-- =============================================================================

CREATE TABLE IF NOT EXISTS close_activities (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    activity VARCHAR(255) NOT NULL UNIQUE,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

DROP TRIGGER IF EXISTS trg_close_activities_updated_at ON close_activities;
CREATE TRIGGER trg_close_activities_updated_at
    BEFORE UPDATE ON close_activities
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

-- Migra todas as atividades distintas já cadastradas na tabela vinculada legada
INSERT INTO close_activities (activity, is_active)
SELECT DISTINCT TRIM(activity), TRUE
FROM close_reason_activities
WHERE TRIM(activity) <> ''
ON CONFLICT (activity) DO NOTHING;

-- @down
DROP TRIGGER IF EXISTS trg_close_activities_updated_at ON close_activities;
DROP TABLE IF EXISTS close_activities;
