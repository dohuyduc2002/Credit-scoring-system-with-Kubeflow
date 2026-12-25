CREATE SCHEMA IF NOT EXISTS ops;
CREATE SCHEMA IF NOT EXISTS serving;
-- rag tables are owned by ai_platform/agents/rag.
CREATE SCHEMA IF NOT EXISTS rag;
-- Feast's SQL registry creates its own tables here (ai_platform/features).
CREATE SCHEMA IF NOT EXISTS feast;
