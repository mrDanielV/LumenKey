package db_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/pashagolub/pgxmock/v4"

	"lumenkey/internal/db"
)

// modelColumns — колонки SELECT из models в порядке, который читает репозиторий.
var modelColumns = []string{"id", "user_id", "key", "model_code", "ai_name", "style_id", "created_at"}

// Ожидаемые SQL-запросы репозитория моделей (regexp для pgxmock).
const (
	reModelByUserAndCode = `SELECT id, user_id, key, model_code, ai_name, style_id, created_at FROM models WHERE user_id = \$1 AND model_code = \$2`
	reModelList          = `SELECT id, user_id, key, model_code, ai_name, style_id, created_at FROM models WHERE user_id = \$1 ORDER BY created_at`
	reModelUpsert        = `INSERT INTO models \(user_id, model_code, ai_name, style_id\) VALUES \(\$1, \$2, \$3, \$4\)` +
		` ON CONFLICT \(user_id, model_code\) DO UPDATE SET ai_name = EXCLUDED.ai_name, style_id = EXCLUDED.style_id`
)

// TestModelRepository_GetByUserAndCode — связка «пользователь + модель» маппится в UserModel.
func TestModelRepository_GetByUserAndCode(t *testing.T) {
	userID := uuid.New()
	modelID := uuid.New()
	createdAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	key := "encrypted-key"
	styleID := "neutral"

	t.Run("найдено", func(t *testing.T) {
		mock := newMockPool(t)
		mock.ExpectQuery(reModelByUserAndCode).
			WithArgs(userID, "deepseek").
			WillReturnRows(mock.NewRows(modelColumns).AddRow(
				modelID, userID, &key, "deepseek", "DeepSeek", &styleID, createdAt,
			))

		repo := db.NewModelRepository(mock)
		got, err := repo.GetByUserAndCode(context.Background(), userID, "deepseek")

		if err != nil {
			t.Fatalf("ожидали отсутствие ошибки, получили %v", err)
		}
		if got.ID != modelID || got.UserID != userID || got.ModelCode != "deepseek" || got.AIName != "DeepSeek" {
			t.Errorf("неожиданные поля связки: %+v", got)
		}
		if got.Key == nil || *got.Key != key {
			t.Errorf("ожидали key=%q, получили %v", key, got.Key)
		}
		if got.StyleID == nil || *got.StyleID != styleID {
			t.Errorf("ожидали style_id=%q, получили %v", styleID, got.StyleID)
		}
		if !got.CreatedAt.Equal(createdAt) {
			t.Errorf("ожидали created_at=%s, получили %s", createdAt, got.CreatedAt)
		}
		assertExpectations(t, mock)
	})

	t.Run("nullable-поля NULL", func(t *testing.T) {
		mock := newMockPool(t)
		mock.ExpectQuery(reModelByUserAndCode).
			WithArgs(userID, "deepseek").
			WillReturnRows(mock.NewRows(modelColumns).AddRow(
				modelID, userID, nil, "deepseek", "", nil, createdAt,
			))

		repo := db.NewModelRepository(mock)
		got, err := repo.GetByUserAndCode(context.Background(), userID, "deepseek")

		if err != nil {
			t.Fatalf("ожидали отсутствие ошибки, получили %v", err)
		}
		if got.Key != nil || got.StyleID != nil {
			t.Errorf("ожидали nil в key/style_id, получили %v / %v", got.Key, got.StyleID)
		}
		assertExpectations(t, mock)
	})

	t.Run("не найдено", func(t *testing.T) {
		mock := newMockPool(t)
		mock.ExpectQuery(reModelByUserAndCode).
			WithArgs(userID, "deepseek").
			WillReturnRows(mock.NewRows(modelColumns))

		repo := db.NewModelRepository(mock)
		got, err := repo.GetByUserAndCode(context.Background(), userID, "deepseek")

		if !errors.Is(err, db.ErrNotFound) {
			t.Fatalf("ожидали db.ErrNotFound, получили %v", err)
		}
		if got != nil {
			t.Errorf("ожидали nil, получили %+v", got)
		}
		assertExpectations(t, mock)
	})

	t.Run("ошибка БД", func(t *testing.T) {
		mock := newMockPool(t)
		dbErr := errors.New("connection lost")
		mock.ExpectQuery(reModelByUserAndCode).
			WithArgs(userID, "deepseek").
			WillReturnError(dbErr)

		repo := db.NewModelRepository(mock)
		got, err := repo.GetByUserAndCode(context.Background(), userID, "deepseek")

		if !errors.Is(err, dbErr) {
			t.Fatalf("ожидали ошибку БД, получили %v", err)
		}
		if got != nil {
			t.Errorf("ожидали nil, получили %+v", got)
		}
		assertExpectations(t, mock)
	})
}

// TestModelRepository_Upsert — INSERT ... ON CONFLICT (user_id, model_code); style_id может быть NULL.
func TestModelRepository_Upsert(t *testing.T) {
	userID := uuid.New()
	styleID := "formal"

	t.Run("со стилем", func(t *testing.T) {
		mock := newMockPool(t)
		mock.ExpectExec(reModelUpsert).
			WithArgs(userID, "deepseek", "DeepSeek", &styleID).
			WillReturnResult(pgxmock.NewResult("INSERT", 1))

		repo := db.NewModelRepository(mock)
		err := repo.Upsert(context.Background(), userID, "deepseek", "DeepSeek", &styleID)

		if err != nil {
			t.Fatalf("ожидали отсутствие ошибки, получили %v", err)
		}
		assertExpectations(t, mock)
	})

	t.Run("без стиля", func(t *testing.T) {
		mock := newMockPool(t)
		mock.ExpectExec(reModelUpsert).
			WithArgs(userID, "deepseek", "DeepSeek", (*string)(nil)).
			WillReturnResult(pgxmock.NewResult("INSERT", 1))

		repo := db.NewModelRepository(mock)
		err := repo.Upsert(context.Background(), userID, "deepseek", "DeepSeek", nil)

		if err != nil {
			t.Fatalf("ожидали отсутствие ошибки, получили %v", err)
		}
		assertExpectations(t, mock)
	})

	t.Run("ошибка БД", func(t *testing.T) {
		mock := newMockPool(t)
		dbErr := errors.New("foreign key violation")
		mock.ExpectExec(reModelUpsert).
			WithArgs(userID, "deepseek", "DeepSeek", (*string)(nil)).
			WillReturnError(dbErr)

		repo := db.NewModelRepository(mock)
		err := repo.Upsert(context.Background(), userID, "deepseek", "DeepSeek", nil)

		if !errors.Is(err, dbErr) {
			t.Fatalf("ожидали ошибку БД, получили %v", err)
		}
		assertExpectations(t, mock)
	})
}

// TestModelRepository_ListByUser — список связок пользователя и ошибки чтения.
func TestModelRepository_ListByUser(t *testing.T) {
	userID := uuid.New()
	createdAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	key := "encrypted-key"

	t.Run("две связки", func(t *testing.T) {
		mock := newMockPool(t)
		mock.ExpectQuery(reModelList).
			WithArgs(userID).
			WillReturnRows(mock.NewRows(modelColumns).
				AddRow(uuid.New(), userID, &key, "deepseek", "DeepSeek", nil, createdAt).
				AddRow(uuid.New(), userID, nil, "gpt", "GPT", nil, createdAt.Add(time.Minute)))

		repo := db.NewModelRepository(mock)
		got, err := repo.ListByUser(context.Background(), userID)

		if err != nil {
			t.Fatalf("ожидали отсутствие ошибки, получили %v", err)
		}
		if len(got) != 2 {
			t.Fatalf("ожидали 2 связки, получили %d", len(got))
		}
		if got[0].ModelCode != "deepseek" || got[1].ModelCode != "gpt" {
			t.Errorf("неожиданные коды моделей: %+v", got)
		}
		if got[0].Key == nil || *got[0].Key != key {
			t.Errorf("ожидали key=%q у первой связки, получили %v", key, got[0].Key)
		}
		if got[1].Key != nil {
			t.Errorf("ожидали nil в key у второй связки, получили %v", got[1].Key)
		}
		assertExpectations(t, mock)
	})

	t.Run("пустой список", func(t *testing.T) {
		mock := newMockPool(t)
		mock.ExpectQuery(reModelList).
			WithArgs(userID).
			WillReturnRows(mock.NewRows(modelColumns))

		repo := db.NewModelRepository(mock)
		got, err := repo.ListByUser(context.Background(), userID)

		if err != nil {
			t.Fatalf("ожидали отсутствие ошибки, получили %v", err)
		}
		if got == nil {
			t.Fatalf("ожидали пустой не-nil срез, получили nil")
		}
		if len(got) != 0 {
			t.Errorf("ожидали 0 связок, получили %d", len(got))
		}
		assertExpectations(t, mock)
	})

	t.Run("ошибка запроса", func(t *testing.T) {
		mock := newMockPool(t)
		dbErr := errors.New("connection lost")
		mock.ExpectQuery(reModelList).
			WithArgs(userID).
			WillReturnError(dbErr)

		repo := db.NewModelRepository(mock)
		got, err := repo.ListByUser(context.Background(), userID)

		if !errors.Is(err, dbErr) {
			t.Fatalf("ожидали ошибку БД, получили %v", err)
		}
		if got != nil {
			t.Errorf("ожидали nil, получили %+v", got)
		}
		assertExpectations(t, mock)
	})
}
