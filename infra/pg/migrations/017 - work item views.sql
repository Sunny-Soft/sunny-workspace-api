-- @up
-- =============================================================================
-- 017 - Registro de visualizações de cards (quem já abriu o cartão ao menos uma vez)
-- =============================================================================

CREATE TABLE IF NOT EXISTS work_item_views (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  entity_type VARCHAR(32) NOT NULL CHECK (
    entity_type IN ('development', 'task', 'dev_request', 'ticket', 'internal_channel')
  ),
  entity_id UUID NOT NULL,
  user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
  first_viewed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  last_viewed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  view_count INTEGER NOT NULL DEFAULT 1,
  UNIQUE (entity_type, entity_id, user_id)
);

CREATE INDEX IF NOT EXISTS idx_work_item_views_entity
  ON work_item_views (entity_type, entity_id);

CREATE INDEX IF NOT EXISTS idx_work_item_views_user
  ON work_item_views (user_id, entity_type);

-- Backfill: considera visualizado pelo criador da demanda e por quem já comentou nela
INSERT INTO work_item_views (entity_type, entity_id, user_id, first_viewed_at, last_viewed_at)
SELECT 'development', d.id, d.created_by_id, d.created_at, d.created_at
FROM developments d
INNER JOIN users u ON u.id = d.created_by_id
WHERE d.created_by_id IS NOT NULL
ON CONFLICT (entity_type, entity_id, user_id) DO NOTHING;

INSERT INTO work_item_views (entity_type, entity_id, user_id, first_viewed_at, last_viewed_at)
SELECT 'development', d.id, dc.created_by_id, MIN(dc.created_at), MAX(dc.created_at)
FROM dev_comments dc
INNER JOIN developments d ON d.thread_id = dc.thread_id
INNER JOIN users u ON u.id = dc.created_by_id
WHERE dc.type = 'comment' AND dc.created_by_id IS NOT NULL
GROUP BY d.id, dc.created_by_id
ON CONFLICT (entity_type, entity_id, user_id) DO NOTHING;

-- @down
DROP TABLE IF EXISTS work_item_views;
