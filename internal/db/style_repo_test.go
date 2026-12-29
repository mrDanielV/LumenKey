package db_test

import (
	"context"
	"errors"
	"testing"

	"lumenkey/internal/db"
)

// Ожидаемые SQL-запросы репозитория стилей (regexp для pgxmock).
const (
	reStyleByID = `SELECT id, name, directive FROM styles WHERE id = \$1`
	reStyleList = `SELECT id, name, directive FROM styles ORDER BY id`
)

// TestStyleRepository_GetByID — стиль читается по id; нет строки → db.ErrNotFound.
func TestStyleRepository_GetByID(t *testing.T) {
	t.Run("найдено", func(t *testing.T) {
		mock := newMockPool(t)
		mock.ExpectQuery(reStyleByID).
			WithArgs("neutral").
			WillReturnRows(mock.NewRows([]string{"id", "name", "directive"}).
				AddRow("neutral", "Нейтральный", "отвечай нейтрально"))

		repo := db.NewStyleRepository(mock)
		got, err := repo.GetByID(context.Background(), "neutral")

		if err != nil {
			t.Fatalf("ожидали отсутствие ошибки, получили %v", err)
		}
		if got.ID != "neutral" || got.Name != "Нейтральный" || got.Directive != "отвечай нейтрально" {
			t.Errorf("неожиданный стиль: %+v", got)
		}
		assertExpectations(t, mock)
	})

	t.Run("не найдено", func(t *testing.T) {
		mock := newMockPool(t)
		mock.ExpectQuery(reStyleByID).
			WithArgs("unknown").
			WillReturnRows(mock.NewRows([]string{"id", "name", "directive"}))

		repo := db.NewStyleRepository(mock)
		got, err := repo.GetByID(context.Background(), "unknown")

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
		mock.ExpectQuery(reStyleByID).
			WithArgs("neutral").
			WillReturnError(dbErr)

		repo := db.NewStyleRepository(mock)
		got, err := repo.GetByID(context.Background(), "neutral")

		if !errors.Is(err, dbErr) {
			t.Fatalf("ожидали ошибку БД, получили %v", err)
		}
		if got != nil {
			t.Errorf("ожидали nil, получили %+v", got)
		}
		assertExpectations(t, mock)
	})
}

// TestStyleRepository_List — список стилей, пустой список и ошибки чтения.
func TestStyleRepository_List(t *testing.T) {
	t.Run("два стиля", func(t *testing.T) {
		mock := newMockPool(t)
		mock.ExpectQuery(reStyleList).
			WillReturnRows(mock.NewRows([]string{"id", "name", "directive"}).
				AddRow("formal", "Формальный", "отвечай формально").
				AddRow("neutral", "Нейтральный", "отвечай нейтрально"))

		repo := db.NewStyleRepository(mock)
		got, err := repo.List(context.Background())

		if err != nil {
			t.Fatalf("ожидали отсутствие ошибки, получили %v", err)
		}
		if len(got) != 2 {
			t.Fatalf("ожидали 2 стиля, получили %d", len(got))
		}
		if got[0].ID != "formal" || got[1].ID != "neutral" {
			t.Errorf("неожиданный порядок стилей: %+v", got)
		}
		assertExpectations(t, mock)
	})

	t.Run("пустой список", func(t *testing.T) {
		mock := newMockPool(t)
		mock.ExpectQuery(reStyleList).
			WillReturnRows(mock.NewRows([]string{"id", "name", "directive"}))

		repo := db.NewStyleRepository(mock)
		got, err := repo.List(context.Background())

		if err != nil {
			t.Fatalf("ожидали отсутствие ошибки, получили %v", err)
		}
		if got == nil {
			t.Fatalf("ожидали пустой не-nil срез, получили nil")
		}
		if len(got) != 0 {
			t.Errorf("ожидали 0 стилей, получили %d", len(got))
		}
		assertExpectations(t, mock)
	})

	t.Run("ошибка запроса", func(t *testing.T) {
		mock := newMockPool(t)
		dbErr := errors.New("relation styles does not exist")
		mock.ExpectQuery(reStyleList).WillReturnError(dbErr)

		repo := db.NewStyleRepository(mock)
		got, err := repo.List(context.Background())

		if !errors.Is(err, dbErr) {
			t.Fatalf("ожидали ошибку БД, получили %v", err)
		}
		if got != nil {
			t.Errorf("ожидали nil, получили %+v", got)
		}
		assertExpectations(t, mock)
	})

	t.Run("ошибка при итерации", func(t *testing.T) {
		mock := newMockPool(t)
		iterErr := errors.New("unexpected EOF")
		mock.ExpectQuery(reStyleList).
			WillReturnRows(mock.NewRows([]string{"id", "name", "directive"}).
				AddRow("neutral", "Нейтральный", "отвечай нейтрально").
				CloseError(iterErr))

		repo := db.NewStyleRepository(mock)
		got, err := repo.List(context.Background())

		if !errors.Is(err, iterErr) {
			t.Fatalf("ожидали ошибку итерации, получили %v", err)
		}
		if got != nil {
			t.Errorf("ожидали nil, получили %+v", got)
		}
		assertExpectations(t, mock)
	})
}
