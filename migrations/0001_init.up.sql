-- Этап 4: начальная схема data-service (PostgreSQL 16).
-- Применяется golang-migrate при старте data-service (шаг 6).
-- Справочник моделей (имя/endpoint) живёт в config.json — модели в БД не seed'им.

CREATE EXTENSION IF NOT EXISTS citext;

-- users — учётные записи. password_hash — bcrypt (cost 12), никогда не логируется.
-- email_verified: верификация email появится позже (мини-этап 5x / этап 5),
-- вход разрешён с false.
CREATE TABLE users (
    id             UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    email          CITEXT UNIQUE NOT NULL,
    password_hash  TEXT NOT NULL,
    name           TEXT NOT NULL DEFAULT '',
    about          TEXT NOT NULL DEFAULT '',
    email_verified BOOLEAN NOT NULL DEFAULT false,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- styles — справочник стилей ответа (текстовый PK: neutral / formal / friendly).
CREATE TABLE styles (
    id        TEXT PRIMARY KEY,
    name      TEXT NOT NULL,
    directive TEXT NOT NULL
);

-- models — пользовательские связки «пользователь + модель» (справочник — в config.json).
-- key — API-ключ пользователя, шифрованный AES-GCM: в открытом виде не хранить
-- (реализация шифрования — этап 5; поле nullable).
CREATE TABLE models (
    id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id    UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    key        TEXT,
    model_code TEXT NOT NULL,
    ai_name    TEXT NOT NULL DEFAULT '',
    style_id   TEXT REFERENCES styles(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (user_id, model_code)
);

-- config — настройки пользователя (стиль по умолчанию).
CREATE TABLE config (
    user_id          UUID PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE,
    default_style_id TEXT REFERENCES styles(id)
);

-- dialogs — диалоги пользователя. model_code — строка из config.json (models.model).
CREATE TABLE dialogs (
    id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id    UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    title      TEXT NOT NULL DEFAULT '',
    model_code TEXT NOT NULL,
    style_id   TEXT REFERENCES styles(id),
    tokens     INTEGER NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- messages — сообщения диалога. author — роль автора (user / assistant / system).
CREATE TABLE messages (
    id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    dialog_id  UUID NOT NULL REFERENCES dialogs(id) ON DELETE CASCADE,
    author     TEXT NOT NULL,
    text       TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
