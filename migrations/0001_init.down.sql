-- Откат 0001_init.up.sql: таблицы удаляются в обратном порядке (с учётом FK).

DROP TABLE IF EXISTS messages;
DROP TABLE IF EXISTS dialogs;
DROP TABLE IF EXISTS config;
DROP TABLE IF EXISTS models;
DROP TABLE IF EXISTS styles;
DROP TABLE IF EXISTS users;

-- Расширение citext больше не используется (в схеме оно было только в users.email).
DROP EXTENSION IF EXISTS citext;
