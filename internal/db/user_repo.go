package db

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// SQL-запросы таблицы users (одной строкой — проще матчить в тестах).
const (
	queryUserCreate     = `INSERT INTO users (email, password_hash, name) VALUES ($1, $2, $3) RETURNING id`
	queryUserSelect     = `SELECT id, email, password_hash, name, about, email_verified, created_at, updated_at FROM users`
	queryUserGetByEmail = queryUserSelect + ` WHERE email = $1`
	queryUserGetByID    = queryUserSelect + ` WHERE id = $1`
	queryUserUpdate     = `UPDATE users SET name = $2, about = $3, updated_at = now() WHERE id = $1`
)

// User — доменная модель учётной записи (таблица users).
type User struct {
	ID            uuid.UUID
	Email         string
	PasswordHash  string
	Name          string
	About         string
	EmailVerified bool
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

// UserRepository — доступ к таблице users.
// Интерфейс объявлен для моков в пакетах-потребителях (internal/users, шаг 4).
type UserRepository interface {
	// Create создаёт пользователя и возвращает сгенерированный БД id.
	Create(ctx context.Context, email, passwordHash, name string) (uuid.UUID, error)
	// GetByEmail находит пользователя по email (citext, регистр не важен); нет записи → ErrNotFound.
	GetByEmail(ctx context.Context, email string) (*User, error)
	// GetByID находит пользователя по id; нет записи → ErrNotFound.
	GetByID(ctx context.Context, id uuid.UUID) (*User, error)
	// Update меняет name/about; нет записи → ErrNotFound.
	Update(ctx context.Context, id uuid.UUID, name, about string) error
}

// userRepo — реализация UserRepository поверх pgxpool (в тестах — pgxmock).
type userRepo struct {
	db Querier
}

// NewUserRepository создаёт репозиторий пользователей.
// Принимает *pgxpool.Pool (а в тестах — pgxmock.PgxPoolIface: оба удовлетворяют Querier).
func NewUserRepository(pool Querier) UserRepository {
	return &userRepo{db: pool}
}

// Create вставляет пользователя и возвращает его id.
// Конфликт уникальности email приходит как ошибка PostgreSQL (её разбирает вызывающий код).
func (r *userRepo) Create(ctx context.Context, email, passwordHash, name string) (uuid.UUID, error) {
	var id uuid.UUID
	if err := r.db.QueryRow(ctx, queryUserCreate, email, passwordHash, name).Scan(&id); err != nil {
		return uuid.Nil, fmt.Errorf("create user: %w", err)
	}
	return id, nil
}

// GetByEmail возвращает пользователя по email.
func (r *userRepo) GetByEmail(ctx context.Context, email string) (*User, error) {
	user, err := scanUser(r.db.QueryRow(ctx, queryUserGetByEmail, email))
	if err != nil {
		return nil, fmt.Errorf("get user by email: %w", err)
	}
	return user, nil
}

// GetByID возвращает пользователя по id.
func (r *userRepo) GetByID(ctx context.Context, id uuid.UUID) (*User, error) {
	user, err := scanUser(r.db.QueryRow(ctx, queryUserGetByID, id))
	if err != nil {
		return nil, fmt.Errorf("get user by id: %w", err)
	}
	return user, nil
}

// Update обновляет name/about и поднимает updated_at.
func (r *userRepo) Update(ctx context.Context, id uuid.UUID, name, about string) error {
	tag, err := r.db.Exec(ctx, queryUserUpdate, id, name, about)
	if err != nil {
		return fmt.Errorf("update user: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("update user: %w", ErrNotFound)
	}
	return nil
}

// scanUser читает одну строку users; pgx.ErrNoRows → ErrNotFound.
func scanUser(row pgx.Row) (*User, error) {
	var u User
	err := row.Scan(
		&u.ID, &u.Email, &u.PasswordHash, &u.Name, &u.About,
		&u.EmailVerified, &u.CreatedAt, &u.UpdatedAt,
	)
	if err != nil {
		return nil, wrapNotFound(err)
	}
	return &u, nil
}
