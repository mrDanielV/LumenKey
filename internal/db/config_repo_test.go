package db_test

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/pashagolub/pgxmock/v4"

	"lumenkey/internal/db"
)

// Ожидаемые SQL-запросы репозитория настроек пользователя (regexp для pgxmock).
const (
	reConfigByUser = `SELECT user_id, default_style_id FROM config WHERE user_id = \$1`
	reConfigUpsert = `INSERT INTO config \(user_id, default_style_id\) VALUES \(\$1, \$2\)` +
		` ON CONFLICT \(user_id\) DO UPDATE SET default_style_id = EXCLUDED.default_style_id`
)

// TestConfigRepository_GetByUser — настройки читаются по user_id; нет строки → db.ErrNotFound.
func TestConfigRepository_GetByUser(t *testing.T) {
	userID := uuid.New()
	styleID := "formal"

	t.Run("найдено", func(t *testing.T) {
		mock := newMockPool(t)
		mock.ExpectQuery(reConfigByUser).
			WithArgs(userID).
			WillReturnRows(mock.NewRows([]string{"user_id", "default_style_id"}).AddRow(userID, &styleID))

		repo := db.NewConfigRepository(mock)
		got, err := repo.GetByUser(context.Background(), userID)

		if err != nil {
			t.Fatalf("ожидали отсутствие ошибки, получили %v", err)
		}
		if got.UserID != userID {
			t.Errorf("ожидали user_id=%s, получили %s", userID, got.UserID)
		}
		if got.DefaultStyleID == nil || *got.DefaultStyleID != styleID {
			t.Errorf("ожидали default_style_id=%q, получили %v", styleID, got.DefaultStyleID)
		}
		assertExpectations(t, mock)
	})

	t.Run("default_style_id NULL", func(t *testing.T) {
		mock := newMockPool(t)
		mock.ExpectQuery(reConfigByUser).
			WithArgs(userID).
			WillReturnRows(mock.NewRows([]string{"user_id", "default_style_id"}).AddRow(userID, nil))

		repo := db.NewConfigRepository(mock)
		got, err := repo.GetByUser(context.Background(), userID)

		if err != nil {
			t.Fatalf("ожидали отсутствие ошибки, получили %v", err)
		}
		if got.DefaultStyleID != nil {
			t.Errorf("ожидали nil в default_style_id, получили %v", got.DefaultStyleID)
		}
		assertExpectations(t, mock)
	})

	t.Run("не найдено", func(t *testing.T) {
		mock := newMockPool(t)
		mock.ExpectQuery(reConfigByUser).
			WithArgs(userID).
			WillReturnRows(mock.NewRows([]string{"user_id", "default_style_id"}))

		repo := db.NewConfigRepository(mock)
		got, err := repo.GetByUser(context.Background(), userID)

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
		mock.ExpectQuery(reConfigByUser).
			WithArgs(userID).
			WillReturnError(dbErr)

		repo := db.NewConfigRepository(mock)
		got, err := repo.GetByUser(context.Background(), userID)

		if !errors.Is(err, dbErr) {
			t.Fatalf("ожидали ошибку БД, получили %v", err)
		}
		if got != nil {
			t.Errorf("ожидали nil, получили %+v", got)
		}
		assertExpectations(t, mock)
	})
}

// TestConfigRepository_Upsert — INSERT ... ON CONFLICT по user_id; style_id может быть NULL.
func TestConfigRepository_Upsert(t *testing.T) {
	userID := uuid.New()
	styleID := "friendly"

	t.Run("со стилем", func(t *testing.T) {
		mock := newMockPool(t)
		mock.ExpectExec(reConfigUpsert).
			WithArgs(userID, &styleID).
			WillReturnResult(pgxmock.NewResult("INSERT", 1))

		repo := db.NewConfigRepository(mock)
		if err := repo.Upsert(context.Background(), userID, &styleID); err != nil {
			t.Fatalf("ожидали отсутствие ошибки, получили %v", err)
		}
		assertExpectations(t, mock)
	})

	t.Run("без стиля", func(t *testing.T) {
		mock := newMockPool(t)
		mock.ExpectExec(reConfigUpsert).
			WithArgs(userID, (*string)(nil)).
			WillReturnResult(pgxmock.NewResult("INSERT", 1))

		repo := db.NewConfigRepository(mock)
		if err := repo.Upsert(context.Background(), userID, nil); err != nil {
			t.Fatalf("ожидали отсутствие ошибки, получили %v", err)
		}
		assertExpectations(t, mock)
	})

	t.Run("ошибка БД", func(t *testing.T) {
		mock := newMockPool(t)
		dbErr := errors.New("foreign key violation")
		mock.ExpectExec(reConfigUpsert).
			WithArgs(userID, &styleID).
			WillReturnError(dbErr)

		repo := db.NewConfigRepository(mock)
		err := repo.Upsert(context.Background(), userID, &styleID)

		if !errors.Is(err, dbErr) {
			t.Fatalf("ожидали ошибку БД, получили %v", err)
		}
		assertExpectations(t, mock)
	})
}
