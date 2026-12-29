-- Этап 4 (подготовка к этапу 5): индексы под тяжёлые запросы data-service.
-- idx_dialogs_user_created — выборка диалогов пользователя (свежие сверху).
-- idx_messages_dialog_created — лента сообщений диалога (по порядку).
-- models(user_id) отдельно не индексируем: он уже покрыт префиксом user_id
-- из UNIQUE (user_id, model_code).

CREATE INDEX IF NOT EXISTS idx_dialogs_user_created
    ON dialogs (user_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_messages_dialog_created
    ON messages (dialog_id, created_at ASC);
