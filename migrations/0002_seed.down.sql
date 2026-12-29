-- Откат 0002_seed.up.sql: удаляем только засеянные стили.

DELETE FROM styles WHERE id IN ('neutral', 'formal', 'friendly');
