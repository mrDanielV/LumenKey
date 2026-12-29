-- Этап 4: сид справочника стилей (идемпотентно — повторный запуск безопасен).
-- Модели в БД не seed'им: справочник моделей — в config.json.

INSERT INTO styles (id, name, directive) VALUES
    ('neutral',  'Neutral',  'Отвечай нейтрально и по делу.'),
    ('formal',   'Formal',   'Отвечай формально, деловым тоном.'),
    ('friendly', 'Friendly', 'Отвечай дружелюбно и неформально.')
ON CONFLICT (id) DO NOTHING;
