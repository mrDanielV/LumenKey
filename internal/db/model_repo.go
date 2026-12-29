package db

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// SQL-запросы таблицы models (пользовательские связки «пользователь + модель»).
const (
	queryModelSelect       = `SELECT id, user_id, key, model_code, ai_name, style_id, created_at FROM models`
	queryModelGetByUserAnd = queryModelSelect + ` WHERE user_id = $1 AND model_code = $2`
	queryModelListByUser   = queryModelSelect + ` WHERE user_id = $1 ORDER BY created_at`
	queryModelUpsert       = `INSERT INTO models (user_id, model_code, ai_name, style_id) VALUES ($1, $2, $3, $4) ON CONFLICT (user_id, model_code) DO UPDATE SET ai_name = EXCLUDED.ai_name, style_id = EXCLUDED.style_id`
)

// UserModel — связка «пользователь + модель» (таблица models).
// Key — API-ключ пользователя (шифрованный AES-GCM, этап 5), nullable.
// StyleID — предпочитаемый стиль для этой модели, nullable.
type UserModel struct {
	ID        uuid.UUID
	UserID    uuid.UUID
	Key       *string
	ModelCode string
	AIName    string
	StyleID   *string
	CreatedAt time.Time
}

// ModelRepository — доступ к таблице models.
type ModelRepository interface {
	// GetByUserAndCode возвращает связку по пользователю и коду модели; нет записи → ErrNotFound.
	GetByUserAndCode(ctx context.Context, userID uuid.UUID, modelCode string) (*UserModel, error)
	// Upsert создаёт связку или обновляет ai_name/style_id существующей.
	Upsert(ctx context.Context, userID uuid.UUID, modelCode, aiName string, styleID *string) error
	// ListByUser возвращает все связки пользователя (пустой срез, если их нет).
	ListByUser(ctx context.Context, userID uuid.UUID) ([]UserModel, error)
}

// modelRepo — реализация ModelRepository поверх pgxpool (в тестах — pgxmock).
type modelRepo struct {
	db Querier
}

// NewModelRepository создаёт репозиторий пользовательских моделей.
func NewModelRepository(pool Querier) ModelRepository {
	return &modelRepo{db: pool}
}

// GetByUserAndCode возвращает связку «пользователь + модель».
func (r *modelRepo) GetByUserAndCode(ctx context.Context, userID uuid.UUID, modelCode string) (*UserModel, error) {
	m, err := scanUserModel(r.db.QueryRow(ctx, queryModelGetByUserAnd, userID, modelCode))
	if err != nil {
		return nil, fmt.Errorf("get user model: %w", err)
	}
	return m, nil
}

// Upsert вставляет связку или обновляет ai_name и style_id у существующей.
func (r *modelRepo) Upsert(ctx context.Context, userID uuid.UUID, modelCode, aiName string, styleID *string) error {
	if _, err := r.db.Exec(ctx, queryModelUpsert, userID, modelCode, aiName, styleID); err != nil {
		return fmt.Errorf("upsert user model: %w", err)
	}
	return nil
}

// ListByUser возвращает все связки пользователя.
func (r *modelRepo) ListByUser(ctx context.Context, userID uuid.UUID) ([]UserModel, error) {
	rows, err := r.db.Query(ctx, queryModelListByUser, userID)
	if err != nil {
		return nil, fmt.Errorf("list user models: %w", err)
	}
	defer rows.Close()

	models := make([]UserModel, 0)
	for rows.Next() {
		var m UserModel
		err := rows.Scan(&m.ID, &m.UserID, &m.Key, &m.ModelCode, &m.AIName, &m.StyleID, &m.CreatedAt)
		if err != nil {
			return nil, fmt.Errorf("scan user model: %w", err)
		}
		models = append(models, m)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate user models: %w", err)
	}

	return models, nil
}

// scanUserModel читает одну строку models; pgx.ErrNoRows → ErrNotFound.
func scanUserModel(row pgx.Row) (*UserModel, error) {
	var m UserModel
	err := row.Scan(&m.ID, &m.UserID, &m.Key, &m.ModelCode, &m.AIName, &m.StyleID, &m.CreatedAt)
	if err != nil {
		return nil, wrapNotFound(err)
	}
	return &m, nil
}
