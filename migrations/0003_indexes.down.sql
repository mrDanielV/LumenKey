-- Откат 0003_indexes.up.sql: индексы удаляются в обратном порядке.

DROP INDEX IF EXISTS idx_messages_dialog_created;
DROP INDEX IF EXISTS idx_dialogs_user_created;
