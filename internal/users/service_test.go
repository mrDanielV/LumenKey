package users

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"golang.org/x/crypto/bcrypt"

	"lumenkey/internal/db"
)

// validPassword — пароль, проходящий валидацию (>= 8 символов).
const validPassword = "correct-horse-battery"

// newService собирает UserService на ручных fake-репозиториях.
func newService(users *fakeUserRepo, styles *fakeStyleRepo, configs *fakeConfigRepo) *UserService {
	return NewUserService(users, styles, configs)
}

// TestUserService_Register_Success — успешная регистрация: пароль захэширован bcrypt cost 12,
// Create вызван с нормализованным email и хэшем, возвращён id.
func TestUserService_Register_Success(t *testing.T) {
	ctx := context.Background()
	id := uuid.New()
	users := &fakeUserRepo{
		createFn: func(ctx context.Context, email, passwordHash, name string) (uuid.UUID, error) {
			return id, nil
		},
	}

	got, err := newService(users, &fakeStyleRepo{}, &fakeConfigRepo{}).
		Register(ctx, "  ivan@example.com ", validPassword, "Иван")

	if err != nil {
		t.Fatalf("ожидали отсутствие ошибки, получили %v", err)
	}
	if got != id {
		t.Errorf("ожидали id=%s, получили %s", id, got)
	}
	if users.createCalls != 1 {
		t.Fatalf("ожидали 1 вызов Create, получили %d", users.createCalls)
	}
	if users.createEmail != "ivan@example.com" {
		t.Errorf("ожидали email без пробелов по краям, получили %q", users.createEmail)
	}
	if users.createName != "Иван" {
		t.Errorf("ожидали name=Иван, получили %q", users.createName)
	}
	if users.createHash == validPassword {
		t.Fatalf("пароль сохранён в открытом виде")
	}
	if cost, err := bcrypt.Cost([]byte(users.createHash)); err != nil || cost != 12 {
		t.Fatalf("ожидали bcrypt cost 12, получили cost=%d err=%v", cost, err)
	}
	if !checkPassword(users.createHash, validPassword) {
		t.Errorf("хэш не соответствует паролю")
	}
}

// TestUserService_Register_EmptyName — name опционален: пустая строка допустима.
func TestUserService_Register_EmptyName(t *testing.T) {
	ctx := context.Background()
	id := uuid.New()
	users := &fakeUserRepo{
		createFn: func(ctx context.Context, email, passwordHash, name string) (uuid.UUID, error) {
			return id, nil
		},
	}

	got, err := newService(users, &fakeStyleRepo{}, &fakeConfigRepo{}).
		Register(ctx, "ivan@example.com", validPassword, "")

	if err != nil {
		t.Fatalf("ожидали отсутствие ошибки при пустом name, получили %v", err)
	}
	if got != id {
		t.Errorf("ожидали id=%s, получили %s", id, got)
	}
	if users.createCalls != 1 || users.createName != "" {
		t.Errorf("ожидали Create с пустым name, получили вызовов=%d name=%q", users.createCalls, users.createName)
	}
}

// TestUserService_Register_InvalidEmail — невалидные email отклоняются до обращения к БД.
func TestUserService_Register_InvalidEmail(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name  string
		email string
	}{
		{"пустой", ""},
		{"только пробелы", "   "},
		{"без собаки", "ivan.example.com"},
		{"без домена", "ivan@"},
		{"без локальной части", "@example.com"},
		{"домен без точки", "ivan@example"},
		{"домен с точкой в конце", "ivan@example."},
		{"домен с точкой в начале", "ivan@.example.com"},
		{"с именем в адресе", "Ivan <ivan@example.com>"},
		{"пробел внутри", "ivan @example.com"},
		{"слишком длинный", strings.Repeat("a", 250) + "@example.com"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			users := &fakeUserRepo{}
			_, err := newService(users, &fakeStyleRepo{}, &fakeConfigRepo{}).
				Register(ctx, tc.email, validPassword, "Иван")

			if !errors.Is(err, ErrInvalidEmail) {
				t.Fatalf("ожидали ErrInvalidEmail, получили %v", err)
			}
			if users.createCalls != 0 {
				t.Errorf("ожидали отсутствие вызовов Create, получили %d", users.createCalls)
			}
		})
	}
}

// TestUserService_Register_ShortPassword — пароль короче 8 символов → ErrInvalidPassword.
func TestUserService_Register_ShortPassword(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name     string
		password string
	}{
		{"пустой", ""},
		{"7 символов", "1234567"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			users := &fakeUserRepo{}
			_, err := newService(users, &fakeStyleRepo{}, &fakeConfigRepo{}).
				Register(ctx, "ivan@example.com", tc.password, "Иван")

			if !errors.Is(err, ErrInvalidPassword) {
				t.Fatalf("ожидали ErrInvalidPassword, получили %v", err)
			}
			if users.createCalls != 0 {
				t.Errorf("ожидали отсутствие вызовов Create, получили %d", users.createCalls)
			}
		})
	}
}

// TestUserService_Register_MinPasswordLen — ровно 8 символов — пароль допустим.
func TestUserService_Register_MinPasswordLen(t *testing.T) {
	ctx := context.Background()
	id := uuid.New()
	users := &fakeUserRepo{
		createFn: func(ctx context.Context, email, passwordHash, name string) (uuid.UUID, error) {
			return id, nil
		},
	}

	if _, err := newService(users, &fakeStyleRepo{}, &fakeConfigRepo{}).
		Register(ctx, "ivan@example.com", "12345678", "Иван"); err != nil {
		t.Fatalf("ожидали отсутствие ошибки для пароля из 8 символов, получили %v", err)
	}
}

// TestUserService_Register_EmailTaken — unique-ограничение (23505) мапится в ErrEmailTaken.
func TestUserService_Register_EmailTaken(t *testing.T) {
	ctx := context.Background()
	pgErr := &pgconn.PgError{Code: pgCodeUniqueViolation, Message: "duplicate key value violates unique constraint"}
	users := &fakeUserRepo{
		createFn: func(ctx context.Context, email, passwordHash, name string) (uuid.UUID, error) {
			// Репозиторий оборачивает ошибку БД через %w.
			return uuid.Nil, fmt.Errorf("create user: %w", pgErr)
		},
	}

	got, err := newService(users, &fakeStyleRepo{}, &fakeConfigRepo{}).
		Register(ctx, "ivan@example.com", validPassword, "Иван")

	if !errors.Is(err, ErrEmailTaken) {
		t.Fatalf("ожидали ErrEmailTaken, получили %v", err)
	}
	if got != uuid.Nil {
		t.Errorf("ожидали uuid.Nil при ошибке, получили %s", got)
	}
}

// TestUserService_Register_DBError — прочие ошибки БД возвращаются обёрнутыми.
func TestUserService_Register_DBError(t *testing.T) {
	ctx := context.Background()
	dbErr := errors.New("connection refused")
	users := &fakeUserRepo{
		createFn: func(ctx context.Context, email, passwordHash, name string) (uuid.UUID, error) {
			return uuid.Nil, dbErr
		},
	}

	got, err := newService(users, &fakeStyleRepo{}, &fakeConfigRepo{}).
		Register(ctx, "ivan@example.com", validPassword, "Иван")

	if err == nil {
		t.Fatalf("ожидали ошибку, получили id=%s", got)
	}
	if !errors.Is(err, dbErr) {
		t.Errorf("ожидали обёрнутую ошибку БД, получили %v", err)
	}
	if errors.Is(err, ErrEmailTaken) || errors.Is(err, ErrInvalidEmail) || errors.Is(err, ErrInvalidPassword) {
		t.Errorf("ошибка БД не должна мапиться в доменную: %v", err)
	}
	if got != uuid.Nil {
		t.Errorf("ожидали uuid.Nil при ошибке, получили %s", got)
	}
}

// TestUserService_Register_TooLongPassword — bcrypt не хэширует пароли длиннее 72 байт:
// ошибка возвращается обёрнутой, пользователь не создаётся.
func TestUserService_Register_TooLongPassword(t *testing.T) {
	ctx := context.Background()
	users := &fakeUserRepo{}

	_, err := newService(users, &fakeStyleRepo{}, &fakeConfigRepo{}).
		Register(ctx, "ivan@example.com", strings.Repeat("x", 73), "Иван")

	if err == nil {
		t.Fatalf("ожидали ошибку bcrypt для пароля длиннее 72 байт")
	}
	if !errors.Is(err, bcrypt.ErrPasswordTooLong) {
		t.Errorf("ожидали обёрнутую bcrypt.ErrPasswordTooLong, получили %v", err)
	}
	if users.createCalls != 0 {
		t.Errorf("ожидали отсутствие вызовов Create, получили %d", users.createCalls)
	}
}

// TestUserService_Authenticate_Success — верный пароль возвращает пользователя.
func TestUserService_Authenticate_Success(t *testing.T) {
	ctx := context.Background()
	hash, err := hashPassword(validPassword)
	if err != nil {
		t.Fatalf("подготовка хэша: %v", err)
	}
	user := &db.User{ID: uuid.New(), Email: "ivan@example.com", PasswordHash: hash, Name: "Иван"}
	users := &fakeUserRepo{
		getByEmailFn: func(ctx context.Context, email string) (*db.User, error) {
			if email != user.Email {
				t.Fatalf("ожидали email=%q, получили %q", user.Email, email)
			}
			return user, nil
		},
	}

	got, err := newService(users, &fakeStyleRepo{}, &fakeConfigRepo{}).
		Authenticate(ctx, "ivan@example.com", validPassword)

	if err != nil {
		t.Fatalf("ожидали отсутствие ошибки, получили %v", err)
	}
	if got != user {
		t.Errorf("ожидали пользователя %s, получили %+v", user.ID, got)
	}
}

// TestUserService_Authenticate_UserNotFound — нет пользователя → ErrInvalidCredentials.
func TestUserService_Authenticate_UserNotFound(t *testing.T) {
	ctx := context.Background()
	users := &fakeUserRepo{
		getByEmailFn: func(ctx context.Context, email string) (*db.User, error) {
			return nil, fmt.Errorf("get user by email: %w", db.ErrNotFound)
		},
	}

	got, err := newService(users, &fakeStyleRepo{}, &fakeConfigRepo{}).
		Authenticate(ctx, "nobody@example.com", validPassword)

	if !errors.Is(err, ErrInvalidCredentials) {
		t.Fatalf("ожидали ErrInvalidCredentials, получили %v", err)
	}
	if got != nil {
		t.Errorf("ожидали nil, получили %+v", got)
	}
}

// TestUserService_Authenticate_WrongPassword — неверный пароль → ErrInvalidCredentials
// (та же ошибка, что и для несуществующего пользователя).
func TestUserService_Authenticate_WrongPassword(t *testing.T) {
	ctx := context.Background()
	hash, err := hashPassword(validPassword)
	if err != nil {
		t.Fatalf("подготовка хэша: %v", err)
	}
	users := &fakeUserRepo{
		getByEmailFn: func(ctx context.Context, email string) (*db.User, error) {
			return &db.User{ID: uuid.New(), Email: email, PasswordHash: hash}, nil
		},
	}

	got, err := newService(users, &fakeStyleRepo{}, &fakeConfigRepo{}).
		Authenticate(ctx, "ivan@example.com", "wrong-password")

	if !errors.Is(err, ErrInvalidCredentials) {
		t.Fatalf("ожидали ErrInvalidCredentials, получили %v", err)
	}
	if got != nil {
		t.Errorf("ожидали nil, получили %+v", got)
	}
}

// TestUserService_Authenticate_DBError — сбой БД (не ErrNotFound) возвращается обёрнутым.
func TestUserService_Authenticate_DBError(t *testing.T) {
	ctx := context.Background()
	dbErr := errors.New("connection refused")
	users := &fakeUserRepo{
		getByEmailFn: func(ctx context.Context, email string) (*db.User, error) {
			return nil, dbErr
		},
	}

	_, err := newService(users, &fakeStyleRepo{}, &fakeConfigRepo{}).
		Authenticate(ctx, "ivan@example.com", validPassword)

	if !errors.Is(err, dbErr) {
		t.Fatalf("ожидали обёрнутую ошибку БД, получили %v", err)
	}
	if errors.Is(err, ErrInvalidCredentials) {
		t.Errorf("ошибка БД не должна мапиться в ErrInvalidCredentials: %v", err)
	}
}

// TestUserService_GetProfile_Success — профиль возвращается по id.
func TestUserService_GetProfile_Success(t *testing.T) {
	ctx := context.Background()
	user := &db.User{ID: uuid.New(), Email: "ivan@example.com", Name: "Иван", About: "о себе"}
	users := &fakeUserRepo{
		getByIDFn: func(ctx context.Context, id uuid.UUID) (*db.User, error) {
			if id != user.ID {
				t.Fatalf("ожидали id=%s, получили %s", user.ID, id)
			}
			return user, nil
		},
	}

	got, err := newService(users, &fakeStyleRepo{}, &fakeConfigRepo{}).GetProfile(ctx, user.ID)

	if err != nil {
		t.Fatalf("ожидали отсутствие ошибки, получили %v", err)
	}
	if got != user {
		t.Errorf("ожидали пользователя %s, получили %+v", user.ID, got)
	}
	if users.getByIDCalls != 1 {
		t.Errorf("ожидали 1 вызов GetByID, получили %d", users.getByIDCalls)
	}
}

// TestUserService_GetProfile_NotFound — нет пользователя → ErrNotFound.
func TestUserService_GetProfile_NotFound(t *testing.T) {
	ctx := context.Background()
	users := &fakeUserRepo{
		getByIDFn: func(ctx context.Context, id uuid.UUID) (*db.User, error) {
			return nil, fmt.Errorf("get user by id: %w", db.ErrNotFound)
		},
	}

	got, err := newService(users, &fakeStyleRepo{}, &fakeConfigRepo{}).GetProfile(ctx, uuid.New())

	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("ожидали ErrNotFound, получили %v", err)
	}
	if got != nil {
		t.Errorf("ожидали nil, получили %+v", got)
	}
}

// TestUserService_GetProfile_DBError — сбой БД возвращается обёрнутым.
func TestUserService_GetProfile_DBError(t *testing.T) {
	ctx := context.Background()
	dbErr := errors.New("connection refused")
	users := &fakeUserRepo{
		getByIDFn: func(ctx context.Context, id uuid.UUID) (*db.User, error) {
			return nil, dbErr
		},
	}

	_, err := newService(users, &fakeStyleRepo{}, &fakeConfigRepo{}).GetProfile(ctx, uuid.New())

	if !errors.Is(err, dbErr) {
		t.Fatalf("ожидали обёрнутую ошибку БД, получили %v", err)
	}
	if errors.Is(err, ErrNotFound) {
		t.Errorf("ошибка БД не должна мапиться в ErrNotFound: %v", err)
	}
}

// TestUserService_UpdateSettings_Success — name/about обновлены, стиль проверен и сохранён в config.
func TestUserService_UpdateSettings_Success(t *testing.T) {
	ctx := context.Background()
	userID := uuid.New()
	styleID := "formal"
	users := &fakeUserRepo{}
	styles := &fakeStyleRepo{styles: map[string]db.Style{
		styleID: {ID: styleID, Name: "Формальный", Directive: "отвечай формально"},
	}}
	configs := &fakeConfigRepo{}

	err := newService(users, styles, configs).
		UpdateSettings(ctx, userID, "Пётр", "новое описание", &styleID)

	if err != nil {
		t.Fatalf("ожидали отсутствие ошибки, получили %v", err)
	}
	if users.updateCalls != 1 {
		t.Fatalf("ожидали 1 вызов Update, получили %d", users.updateCalls)
	}
	if users.updateID != userID || users.updateName != "Пётр" || users.updateAbout != "новое описание" {
		t.Errorf("ожидали Update(%s, Пётр, новое описание), получили (%s, %q, %q)",
			userID, users.updateID, users.updateName, users.updateAbout)
	}
	if styles.getCalls != 1 || styles.lastID != styleID {
		t.Errorf("ожидали 1 вызов styles.GetByID(%q), получили вызовов=%d id=%q", styleID, styles.getCalls, styles.lastID)
	}
	if configs.upsertCalls != 1 {
		t.Fatalf("ожидали 1 вызов configs.Upsert, получили %d", configs.upsertCalls)
	}
	if configs.upsertUserID != userID {
		t.Errorf("ожидали user_id=%s, получили %s", userID, configs.upsertUserID)
	}
	if configs.upsertStyleID == nil || *configs.upsertStyleID != styleID {
		t.Errorf("ожидали default_style_id=%q, получили %v", styleID, configs.upsertStyleID)
	}
}

// TestUserService_UpdateSettings_NilStyle — defaultStyleID == nil: стиль не проверяется,
// configs.Upsert не вызывается.
func TestUserService_UpdateSettings_NilStyle(t *testing.T) {
	ctx := context.Background()
	userID := uuid.New()
	users := &fakeUserRepo{}
	styles := &fakeStyleRepo{styles: map[string]db.Style{"neutral": {ID: "neutral"}}}
	configs := &fakeConfigRepo{}

	err := newService(users, styles, configs).
		UpdateSettings(ctx, userID, "Пётр", "новое описание", nil)

	if err != nil {
		t.Fatalf("ожидали отсутствие ошибки, получили %v", err)
	}
	if users.updateCalls != 1 {
		t.Errorf("ожидали 1 вызов Update, получили %d", users.updateCalls)
	}
	if styles.getCalls != 0 {
		t.Errorf("ожидали отсутствие вызовов styles.GetByID, получили %d", styles.getCalls)
	}
	if configs.upsertCalls != 0 {
		t.Errorf("ожидали отсутствие вызовов configs.Upsert, получили %d", configs.upsertCalls)
	}
}

// TestUserService_UpdateSettings_InvalidStyle — стиля нет в справочнике → ErrInvalidStyle,
// пользователь и config не меняются.
func TestUserService_UpdateSettings_InvalidStyle(t *testing.T) {
	ctx := context.Background()
	styleID := "unknown"
	users := &fakeUserRepo{}
	styles := &fakeStyleRepo{styles: map[string]db.Style{"neutral": {ID: "neutral"}}}
	configs := &fakeConfigRepo{}

	err := newService(users, styles, configs).
		UpdateSettings(ctx, uuid.New(), "Пётр", "о себе", &styleID)

	if !errors.Is(err, ErrInvalidStyle) {
		t.Fatalf("ожидали ErrInvalidStyle, получили %v", err)
	}
	if users.updateCalls != 0 {
		t.Errorf("ожидали отсутствие вызовов Update, получили %d", users.updateCalls)
	}
	if configs.upsertCalls != 0 {
		t.Errorf("ожидали отсутствие вызовов configs.Upsert, получили %d", configs.upsertCalls)
	}
}

// TestUserService_UpdateSettings_UserNotFound — пользователя нет → ErrNotFound, config не трогаем.
func TestUserService_UpdateSettings_UserNotFound(t *testing.T) {
	ctx := context.Background()
	styleID := "formal"
	users := &fakeUserRepo{
		updateFn: func(ctx context.Context, id uuid.UUID, name, about string) error {
			return fmt.Errorf("update user: %w", db.ErrNotFound)
		},
	}
	styles := &fakeStyleRepo{styles: map[string]db.Style{styleID: {ID: styleID}}}
	configs := &fakeConfigRepo{}

	err := newService(users, styles, configs).
		UpdateSettings(ctx, uuid.New(), "Пётр", "о себе", &styleID)

	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("ожидали ErrNotFound, получили %v", err)
	}
	if configs.upsertCalls != 0 {
		t.Errorf("ожидали отсутствие вызовов configs.Upsert, получили %d", configs.upsertCalls)
	}
}

// TestUserService_UpdateSettings_StyleLookupError — сбой чтения стиля (не ErrNotFound) — обёрнутая ошибка.
func TestUserService_UpdateSettings_StyleLookupError(t *testing.T) {
	ctx := context.Background()
	styleID := "formal"
	dbErr := errors.New("connection refused")
	users := &fakeUserRepo{}
	styles := &fakeStyleRepo{
		getByID: func(ctx context.Context, id string) (*db.Style, error) {
			return nil, dbErr
		},
	}

	err := newService(users, styles, &fakeConfigRepo{}).
		UpdateSettings(ctx, uuid.New(), "Пётр", "о себе", &styleID)

	if !errors.Is(err, dbErr) {
		t.Fatalf("ожидали обёрнутую ошибку БД, получили %v", err)
	}
	if errors.Is(err, ErrInvalidStyle) {
		t.Errorf("ошибка БД не должна мапиться в ErrInvalidStyle: %v", err)
	}
	if users.updateCalls != 0 {
		t.Errorf("ожидали отсутствие вызовов Update, получили %d", users.updateCalls)
	}
}

// TestUserService_UpdateSettings_UpdateError — сбой users.Update (не ErrNotFound) — обёрнутая ошибка.
func TestUserService_UpdateSettings_UpdateError(t *testing.T) {
	ctx := context.Background()
	dbErr := errors.New("connection refused")
	users := &fakeUserRepo{
		updateFn: func(ctx context.Context, id uuid.UUID, name, about string) error {
			return dbErr
		},
	}
	configs := &fakeConfigRepo{}

	err := newService(users, &fakeStyleRepo{}, configs).
		UpdateSettings(ctx, uuid.New(), "Пётр", "о себе", nil)

	if !errors.Is(err, dbErr) {
		t.Fatalf("ожидали обёрнутую ошибку БД, получили %v", err)
	}
	if errors.Is(err, ErrNotFound) {
		t.Errorf("ошибка БД не должна мапиться в ErrNotFound: %v", err)
	}
	if configs.upsertCalls != 0 {
		t.Errorf("ожидали отсутствие вызовов configs.Upsert, получили %d", configs.upsertCalls)
	}
}

// TestUserService_UpdateSettings_UpsertError — ошибка configs.Upsert возвращается вызывающему
// (транзакции нет: name/about к этому моменту уже обновлены).
func TestUserService_UpdateSettings_UpsertError(t *testing.T) {
	ctx := context.Background()
	styleID := "formal"
	dbErr := errors.New("connection refused")
	users := &fakeUserRepo{}
	styles := &fakeStyleRepo{styles: map[string]db.Style{styleID: {ID: styleID}}}
	configs := &fakeConfigRepo{
		upsertFn: func(ctx context.Context, userID uuid.UUID, defaultStyleID *string) error {
			return dbErr
		},
	}

	err := newService(users, styles, configs).
		UpdateSettings(ctx, uuid.New(), "Пётр", "о себе", &styleID)

	if !errors.Is(err, dbErr) {
		t.Fatalf("ожидали обёрнутую ошибку БД, получили %v", err)
	}
	if users.updateCalls != 1 {
		t.Errorf("ожидали 1 вызов Update до Upsert, получили %d", users.updateCalls)
	}
}

// TestUserService_UpdateSettings_UpsertForeignKeyViolation — 23503 от configs.Upsert
// (стиль удалили между проверкой и записью) мапится в ErrInvalidStyle.
func TestUserService_UpdateSettings_UpsertForeignKeyViolation(t *testing.T) {
	ctx := context.Background()
	styleID := "formal"
	pgErr := &pgconn.PgError{
		Code:    pgCodeForeignKeyViolation,
		Message: "insert or update on table config violates foreign key constraint",
	}
	users := &fakeUserRepo{}
	styles := &fakeStyleRepo{styles: map[string]db.Style{styleID: {ID: styleID}}}
	configs := &fakeConfigRepo{
		upsertFn: func(ctx context.Context, userID uuid.UUID, defaultStyleID *string) error {
			return fmt.Errorf("upsert user config: %w", pgErr)
		},
	}

	err := newService(users, styles, configs).
		UpdateSettings(ctx, uuid.New(), "Пётр", "о себе", &styleID)

	if !errors.Is(err, ErrInvalidStyle) {
		t.Fatalf("ожидали ErrInvalidStyle, получили %v", err)
	}
}
