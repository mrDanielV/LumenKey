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

// userColumns — колонки SELECT из users в порядке, который читает репозиторий.
var userColumns = []string{
	"id", "email", "password_hash", "name", "about", "email_verified", "created_at", "updated_at",
}

// Ожидаемые SQL-запросы репозитория пользователей (regexp для pgxmock).
const (
	reUserInsert  = `INSERT INTO users \(email, password_hash, name\) VALUES \(\$1, \$2, \$3\) RETURNING id`
	reUserByEmail = `SELECT id, email, password_hash, name, about, email_verified, created_at, updated_at FROM users WHERE email = \$1`
	reUserByID    = `SELECT id, email, password_hash, name, about, email_verified, created_at, updated_at FROM users WHERE id = \$1`
	reUserUpdate  = `UPDATE users SET name = \$2, about = \$3, updated_at = now\(\) WHERE id = \$1`
)

// TestUserRepository_Create — INSERT возвращает id нового пользователя.
func TestUserRepository_Create(t *testing.T) {
	// Arrange: мок вернёт сгенерированный id.
	mock := newMockPool(t)
	id := uuid.New()
	mock.ExpectQuery(reUserInsert).
		WithArgs("ivan@example.com", "bcrypt-hash", "Иван").
		WillReturnRows(mock.NewRows([]string{"id"}).AddRow(id))

	repo := db.NewUserRepository(mock)

	// Act: создаём пользователя.
	got, err := repo.Create(context.Background(), "ivan@example.com", "bcrypt-hash", "Иван")

	// Assert: id совпал, лишних запросов нет.
	if err != nil {
		t.Fatalf("ожидали отсутствие ошибки, получили %v", err)
	}
	if got != id {
		t.Errorf("ожидали id=%s, получили %s", id, got)
	}
	assertExpectations(t, mock)
}

// TestUserRepository_CreateError — ошибка БД (например, дубликат email) возвращается вызывающему.
func TestUserRepository_CreateError(t *testing.T) {
	mock := newMockPool(t)
	dbErr := errors.New("duplicate key value violates unique constraint")
	mock.ExpectQuery(reUserInsert).
		WithArgs("ivan@example.com", "bcrypt-hash", "Иван").
		WillReturnError(dbErr)

	repo := db.NewUserRepository(mock)
	got, err := repo.Create(context.Background(), "ivan@example.com", "bcrypt-hash", "Иван")

	if err == nil {
		t.Fatalf("ожидали ошибку, получили id=%s", got)
	}
	if !errors.Is(err, dbErr) {
		t.Errorf("ожидали обёрнутую ошибку БД, получили %v", err)
	}
	if got != uuid.Nil {
		t.Errorf("ожидали uuid.Nil при ошибке, получили %s", got)
	}
	assertExpectations(t, mock)
}

// TestUserRepository_GetByEmail — строка users маппится в структуру User.
func TestUserRepository_GetByEmail(t *testing.T) {
	mock := newMockPool(t)
	id := uuid.New()
	createdAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	updatedAt := createdAt.Add(time.Hour)

	mock.ExpectQuery(reUserByEmail).
		WithArgs("ivan@example.com").
		WillReturnRows(mock.NewRows(userColumns).AddRow(
			id, "ivan@example.com", "bcrypt-hash", "Иван", "немного о себе", true, createdAt, updatedAt,
		))

	repo := db.NewUserRepository(mock)
	got, err := repo.GetByEmail(context.Background(), "ivan@example.com")

	if err != nil {
		t.Fatalf("ожидали отсутствие ошибки, получили %v", err)
	}
	if got.ID != id || got.Email != "ivan@example.com" || got.PasswordHash != "bcrypt-hash" {
		t.Errorf("неожиданные id/email/hash: %+v", got)
	}
	if got.Name != "Иван" || got.About != "немного о себе" || !got.EmailVerified {
		t.Errorf("неожиданные name/about/email_verified: %+v", got)
	}
	if !got.CreatedAt.Equal(createdAt) || !got.UpdatedAt.Equal(updatedAt) {
		t.Errorf("неожиданные created_at/updated_at: %+v", got)
	}
	assertExpectations(t, mock)
}

// TestUserRepository_GetByEmailNotFound — нет строки → db.ErrNotFound.
func TestUserRepository_GetByEmailNotFound(t *testing.T) {
	mock := newMockPool(t)
	mock.ExpectQuery(reUserByEmail).
		WithArgs("nobody@example.com").
		WillReturnRows(mock.NewRows(userColumns)) // ноль строк → pgx.ErrNoRows

	repo := db.NewUserRepository(mock)
	got, err := repo.GetByEmail(context.Background(), "nobody@example.com")

	if !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("ожидали db.ErrNotFound, получили %v", err)
	}
	if got != nil {
		t.Errorf("ожидали nil, получили %+v", got)
	}
	assertExpectations(t, mock)
}

// TestUserRepository_GetByID — поиск по id: найдено, не найдено, ошибка БД.
func TestUserRepository_GetByID(t *testing.T) {
	id := uuid.New()

	t.Run("найдено", func(t *testing.T) {
		mock := newMockPool(t)
		createdAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
		mock.ExpectQuery(reUserByID).
			WithArgs(id).
			WillReturnRows(mock.NewRows(userColumns).AddRow(
				id, "ivan@example.com", "bcrypt-hash", "Иван", "", false, createdAt, createdAt,
			))

		repo := db.NewUserRepository(mock)
		got, err := repo.GetByID(context.Background(), id)

		if err != nil {
			t.Fatalf("ожидали отсутствие ошибки, получили %v", err)
		}
		if got.ID != id {
			t.Errorf("ожидали id=%s, получили %s", id, got.ID)
		}
		if got.EmailVerified {
			t.Errorf("ожидали email_verified=false, получили true")
		}
		assertExpectations(t, mock)
	})

	t.Run("не найдено", func(t *testing.T) {
		mock := newMockPool(t)
		mock.ExpectQuery(reUserByID).
			WithArgs(id).
			WillReturnRows(mock.NewRows(userColumns))

		repo := db.NewUserRepository(mock)
		got, err := repo.GetByID(context.Background(), id)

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
		mock.ExpectQuery(reUserByID).
			WithArgs(id).
			WillReturnError(dbErr)

		repo := db.NewUserRepository(mock)
		got, err := repo.GetByID(context.Background(), id)

		if !errors.Is(err, dbErr) {
			t.Fatalf("ожидали ошибку БД, получили %v", err)
		}
		if errors.Is(err, db.ErrNotFound) {
			t.Errorf("ошибка БД не должна превращаться в db.ErrNotFound: %v", err)
		}
		if got != nil {
			t.Errorf("ожидали nil, получили %+v", got)
		}
		assertExpectations(t, mock)
	})
}

// TestUserRepository_Update — UPDATE меняет name/about; 0 строк → db.ErrNotFound.
func TestUserRepository_Update(t *testing.T) {
	id := uuid.New()

	t.Run("обновлено", func(t *testing.T) {
		mock := newMockPool(t)
		mock.ExpectExec(reUserUpdate).
			WithArgs(id, "Новое имя", "новое описание").
			WillReturnResult(pgxmock.NewResult("UPDATE", 1))

		repo := db.NewUserRepository(mock)
		if err := repo.Update(context.Background(), id, "Новое имя", "новое описание"); err != nil {
			t.Fatalf("ожидали отсутствие ошибки, получили %v", err)
		}
		assertExpectations(t, mock)
	})

	t.Run("не найдено", func(t *testing.T) {
		mock := newMockPool(t)
		mock.ExpectExec(reUserUpdate).
			WithArgs(id, "Новое имя", "новое описание").
			WillReturnResult(pgxmock.NewResult("UPDATE", 0))

		repo := db.NewUserRepository(mock)
		err := repo.Update(context.Background(), id, "Новое имя", "новое описание")

		if !errors.Is(err, db.ErrNotFound) {
			t.Fatalf("ожидали db.ErrNotFound, получили %v", err)
		}
		assertExpectations(t, mock)
	})

	t.Run("ошибка БД", func(t *testing.T) {
		mock := newMockPool(t)
		dbErr := errors.New("deadlock detected")
		mock.ExpectExec(reUserUpdate).
			WithArgs(id, "Новое имя", "новое описание").
			WillReturnError(dbErr)

		repo := db.NewUserRepository(mock)
		err := repo.Update(context.Background(), id, "Новое имя", "новое описание")

		if !errors.Is(err, dbErr) {
			t.Fatalf("ожидали ошибку БД, получили %v", err)
		}
		assertExpectations(t, mock)
	})
}
