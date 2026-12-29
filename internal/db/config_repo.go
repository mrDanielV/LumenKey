package db

import (
	"context"
	"fmt"

	"github.com/google/uuid"
)

// SQL-запросы таблицы config (настройки пользователя).
const (
	queryConfigGetByUser = `SELECT user_id, default_style_id FROM config WHERE user_id = $1`
	queryConfigUpsert    = `INSERT INTO config (user_id, default_style_id) VALUES ($1, $2) ON CONFLICT (user_id) DO UPDATE SET default_style_id = EXCLUDED.default_style_id`
)

// UserConfig — настройки пользователя (таблица config).
// DefaultStyleID — стиль по умолчанию, nullable.
type UserConfig struct {
	UserID         uuid.UUID
	DefaultStyleID *string
}

// ConfigRepository — доступ к таблице config.
type ConfigRepository interface {
	// GetByUser возвращает настройки пользователя; нет записи → ErrNotFound.
	GetByUser(ctx context.Context, userID uuid.UUID) (*UserConfig, error)
	// Upsert создаёт настройки или обновляет default_style_id.
	Upsert(ctx context.Context, userID uuid.UUID, defaultStyleID *string) error
}

// configRepo — реализация ConfigRepository поверх pgxpool (в тестах — pgxmock).
type configRepo struct {
	db Querier
}

// NewConfigRepository создаёт репозиторий настроек пользователя.
func NewConfigRepository(pool Querier) ConfigRepository {
	return &configRepo{db: pool}
}

// GetByUser возвращает настройки пользователя.
func (r *configRepo) GetByUser(ctx context.Context, userID uuid.UUID) (*UserConfig, error) {
	var cfg UserConfig
	err := r.db.QueryRow(ctx, queryConfigGetByUser, userID).Scan(&cfg.UserID, &cfg.DefaultStyleID)
	if err != nil {
		return nil, fmt.Errorf("get user config: %w", wrapNotFound(err))
	}
	return &cfg, nil
}

// Upsert вставляет настройки или обновляет default_style_id.
func (r *configRepo) Upsert(ctx context.Context, userID uuid.UUID, defaultStyleID *string) error {
	if _, err := r.db.Exec(ctx, queryConfigUpsert, userID, defaultStyleID); err != nil {
		return fmt.Errorf("upsert user config: %w", err)
	}
	return nil
}
