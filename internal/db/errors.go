package db

import (
	"errors"

	"github.com/jackc/pgx/v5"
)

// ErrNotFound — сентинел: запись в PostgreSQL не найдена.
// Сравнивать через errors.Is(err, db.ErrNotFound).
var ErrNotFound = errors.New("not found")

// wrapNotFound переводит pgx.ErrNoRows в ErrNotFound; прочие ошибки возвращает как есть.
func wrapNotFound(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	return err
}
