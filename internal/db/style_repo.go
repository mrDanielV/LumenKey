package db

import (
	"context"
	"fmt"
)

// SQL-запросы таблицы styles.
const (
	queryStyleGetByID = `SELECT id, name, directive FROM styles WHERE id = $1`
	queryStyleList    = `SELECT id, name, directive FROM styles ORDER BY id`
)

// Style — стиль ответа из справочника styles (id: neutral / formal / friendly).
type Style struct {
	ID        string
	Name      string
	Directive string
}

// StyleRepository — доступ к справочнику стилей (только чтение).
type StyleRepository interface {
	// GetByID возвращает стиль по id; нет записи → ErrNotFound.
	GetByID(ctx context.Context, id string) (*Style, error)
	// List возвращает все стили (пустой срез, если стилей нет).
	List(ctx context.Context) ([]Style, error)
}

// styleRepo — реализация StyleRepository поверх pgxpool (в тестах — pgxmock).
type styleRepo struct {
	db Querier
}

// NewStyleRepository создаёт репозиторий стилей.
func NewStyleRepository(pool Querier) StyleRepository {
	return &styleRepo{db: pool}
}

// GetByID возвращает стиль по id.
func (r *styleRepo) GetByID(ctx context.Context, id string) (*Style, error) {
	var s Style
	err := r.db.QueryRow(ctx, queryStyleGetByID, id).Scan(&s.ID, &s.Name, &s.Directive)
	if err != nil {
		return nil, fmt.Errorf("get style by id: %w", wrapNotFound(err))
	}
	return &s, nil
}

// List возвращает все стили.
func (r *styleRepo) List(ctx context.Context) ([]Style, error) {
	rows, err := r.db.Query(ctx, queryStyleList)
	if err != nil {
		return nil, fmt.Errorf("list styles: %w", err)
	}
	defer rows.Close()

	styles := make([]Style, 0)
	for rows.Next() {
		var s Style
		if err := rows.Scan(&s.ID, &s.Name, &s.Directive); err != nil {
			return nil, fmt.Errorf("scan style: %w", err)
		}
		styles = append(styles, s)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate styles: %w", err)
	}

	return styles, nil
}
