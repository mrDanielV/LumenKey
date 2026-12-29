package users

import (
	"context"
	"errors"

	"github.com/google/uuid"

	"lumenkey/internal/db"
)

// errUnexpectedCall — вызов метода fake-репозитория, которого тест не ожидал.
var errUnexpectedCall = errors.New("unexpected repository call")

// fakeUserRepo — ручная fake-реализация db.UserRepository (без внешних зависимостей).
type fakeUserRepo struct {
	createFn     func(ctx context.Context, email, passwordHash, name string) (uuid.UUID, error)
	getByEmailFn func(ctx context.Context, email string) (*db.User, error)
	getByIDFn    func(ctx context.Context, id uuid.UUID) (*db.User, error)
	updateFn     func(ctx context.Context, id uuid.UUID, name, about string) error

	// Зафиксированные вызовы (для проверок в тестах).
	createCalls  int
	createEmail  string
	createHash   string
	createName   string
	updateCalls  int
	updateID     uuid.UUID
	updateName   string
	updateAbout  string
	getByIDCalls int
}

// Create записывает аргументы вызова и делегирует в createFn.
func (f *fakeUserRepo) Create(ctx context.Context, email, passwordHash, name string) (uuid.UUID, error) {
	f.createCalls++
	f.createEmail, f.createHash, f.createName = email, passwordHash, name
	if f.createFn == nil {
		return uuid.Nil, errUnexpectedCall
	}
	return f.createFn(ctx, email, passwordHash, name)
}

// GetByEmail делегирует в getByEmailFn.
func (f *fakeUserRepo) GetByEmail(ctx context.Context, email string) (*db.User, error) {
	if f.getByEmailFn == nil {
		return nil, errUnexpectedCall
	}
	return f.getByEmailFn(ctx, email)
}

// GetByID записывает факт вызова и делегирует в getByIDFn.
func (f *fakeUserRepo) GetByID(ctx context.Context, id uuid.UUID) (*db.User, error) {
	f.getByIDCalls++
	if f.getByIDFn == nil {
		return nil, errUnexpectedCall
	}
	return f.getByIDFn(ctx, id)
}

// Update записывает аргументы вызова и делегирует в updateFn.
// Если updateFn не задан, считается, что пользователь обновлён без ошибки.
func (f *fakeUserRepo) Update(ctx context.Context, id uuid.UUID, name, about string) error {
	f.updateCalls++
	f.updateID, f.updateName, f.updateAbout = id, name, about
	if f.updateFn == nil {
		return nil
	}
	return f.updateFn(ctx, id, name, about)
}

// fakeStyleRepo — ручная fake-реализация db.StyleRepository.
type fakeStyleRepo struct {
	// styles — существующие стили; отсутствующий id даёт db.ErrNotFound.
	styles  map[string]db.Style
	getByID func(ctx context.Context, id string) (*db.Style, error)

	getCalls int
	lastID   string
}

// GetByID возвращает стиль из карты styles либо делегирует в getByID (если задан).
func (f *fakeStyleRepo) GetByID(ctx context.Context, id string) (*db.Style, error) {
	f.getCalls++
	f.lastID = id
	if f.getByID != nil {
		return f.getByID(ctx, id)
	}
	style, ok := f.styles[id]
	if !ok {
		return nil, db.ErrNotFound
	}
	return &style, nil
}

// List не используется UserService.
func (f *fakeStyleRepo) List(ctx context.Context) ([]db.Style, error) {
	return nil, errUnexpectedCall
}

// fakeConfigRepo — ручная fake-реализация db.ConfigRepository.
type fakeConfigRepo struct {
	upsertFn func(ctx context.Context, userID uuid.UUID, defaultStyleID *string) error

	upsertCalls   int
	upsertUserID  uuid.UUID
	upsertStyleID *string
}

// GetByUser не используется UserService.
func (f *fakeConfigRepo) GetByUser(ctx context.Context, userID uuid.UUID) (*db.UserConfig, error) {
	return nil, errUnexpectedCall
}

// Upsert записывает аргументы вызова и делегирует в upsertFn.
func (f *fakeConfigRepo) Upsert(ctx context.Context, userID uuid.UUID, defaultStyleID *string) error {
	f.upsertCalls++
	f.upsertUserID = userID
	f.upsertStyleID = defaultStyleID
	if f.upsertFn == nil {
		return nil
	}
	return f.upsertFn(ctx, userID, defaultStyleID)
}
