package users

import (
	"context"
	"errors"
	"fmt"
	"net/mail"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"

	"lumenkey/internal/db"
)

// Ограничения валидации.
const (
	// minPasswordLen — минимальная длина пароля в байтах.
	minPasswordLen = 8
	// maxEmailLen — практический предел длины email (RFC 5321: 254).
	maxEmailLen = 254
)

// SQLSTATE-коды PostgreSQL, которые мапятся в доменные ошибки.
const (
	// pgCodeUniqueViolation — unique_violation (дубль email в users).
	pgCodeUniqueViolation = "23505"
	// pgCodeForeignKeyViolation — foreign_key_violation (нет такого default_style_id в styles).
	pgCodeForeignKeyViolation = "23503"
)

// UserService — доменные операции над пользователями.
// Хранилище — репозитории internal/db; сессии и gRPC — вне пакета.
// ModelRepository в UserService не передаётся: пользовательские связки моделей — этап 5.
type UserService struct {
	users   db.UserRepository
	styles  db.StyleRepository
	configs db.ConfigRepository
}

// NewUserService создаёт сервис пользователей поверх репозиториев internal/db.
func NewUserService(users db.UserRepository, styles db.StyleRepository, configs db.ConfigRepository) *UserService {
	return &UserService{users: users, styles: styles, configs: configs}
}

// Register регистрирует пользователя: валидирует email и пароль, хэширует пароль (bcrypt, cost 12)
// и создаёт запись в users. name опционален: пустая строка допустима.
// Предварительной проверки дубля email нет — источник истины unique-ограничение БД (23505 → ErrEmailTaken).
func (s *UserService) Register(ctx context.Context, email, password, name string) (uuid.UUID, error) {
	normalizedEmail, ok := normalizeEmail(email)
	if !ok {
		return uuid.Nil, ErrInvalidEmail
	}
	if err := validatePassword(password); err != nil {
		return uuid.Nil, err
	}

	hash, err := hashPassword(password)
	if err != nil {
		return uuid.Nil, fmt.Errorf("register: %w", err)
	}

	id, err := s.users.Create(ctx, normalizedEmail, hash, name)
	if err != nil {
		if pgErrorCode(err) == pgCodeUniqueViolation {
			return uuid.Nil, ErrEmailTaken
		}
		return uuid.Nil, fmt.Errorf("register: %w", err)
	}

	return id, nil
}

// Authenticate проверяет email и пароль и возвращает пользователя.
// Отсутствие пользователя и несовпадение пароля дают одну и ту же ошибку ErrInvalidCredentials.
func (s *UserService) Authenticate(ctx context.Context, email, password string) (*db.User, error) {
	user, err := s.users.GetByEmail(ctx, email)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			return nil, ErrInvalidCredentials
		}
		return nil, fmt.Errorf("authenticate: %w", err)
	}

	if !checkPassword(user.PasswordHash, password) {
		return nil, ErrInvalidCredentials
	}

	return user, nil
}

// GetProfile возвращает профиль пользователя по id.
func (s *UserService) GetProfile(ctx context.Context, userID uuid.UUID) (*db.User, error) {
	user, err := s.users.GetByID(ctx, userID)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("get profile: %w", err)
	}
	return user, nil
}

// UpdateSettings обновляет name/about пользователя и (если задан) стиль по умолчанию.
// defaultStyleID == nil — стиль не меняется, configs.Upsert не вызывается.
// Транзакции нет: name/about и style пишутся двумя вызовами репозиториев,
// ошибка второго возвращается вызывающему (частичное обновление возможно).
func (s *UserService) UpdateSettings(ctx context.Context, userID uuid.UUID, name, about string, defaultStyleID *string) error {
	if defaultStyleID != nil {
		if _, err := s.styles.GetByID(ctx, *defaultStyleID); err != nil {
			if errors.Is(err, db.ErrNotFound) {
				return ErrInvalidStyle
			}
			return fmt.Errorf("update settings: %w", err)
		}
	}

	if err := s.users.Update(ctx, userID, name, about); err != nil {
		if errors.Is(err, db.ErrNotFound) {
			return ErrNotFound
		}
		return fmt.Errorf("update settings: %w", err)
	}

	if defaultStyleID != nil {
		if err := s.configs.Upsert(ctx, userID, defaultStyleID); err != nil {
			// 23503 — стиль удалили между проверкой и записью (FK config.default_style_id → styles).
			if pgErrorCode(err) == pgCodeForeignKeyViolation {
				return ErrInvalidStyle
			}
			return fmt.Errorf("update settings: %w", err)
		}
	}

	return nil
}

// normalizeEmail обрезает пробелы по краям и проверяет формат email.
// Второй результат false — email невалиден.
func normalizeEmail(email string) (string, bool) {
	e := strings.TrimSpace(email)
	if e == "" || len(e) > maxEmailLen {
		return "", false
	}

	addr, err := mail.ParseAddress(e)
	if err != nil || addr.Address != e {
		return "", false
	}

	domain := e[strings.LastIndex(e, "@")+1:]
	if !strings.Contains(domain, ".") || strings.HasPrefix(domain, ".") || strings.HasSuffix(domain, ".") {
		return "", false
	}

	return e, true
}

// validatePassword проверяет длину пароля.
func validatePassword(password string) error {
	if len(password) < minPasswordLen {
		return ErrInvalidPassword
	}
	return nil
}

// pgErrorCode возвращает SQLSTATE ошибки PostgreSQL (в том числе обёрнутой) или пустую строку.
func pgErrorCode(err error) string {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return ""
	}
	return pgErr.Code
}
