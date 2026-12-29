package users

import (
	"errors"
	"strings"
	"testing"

	"golang.org/x/crypto/bcrypt"
)

// TestHashPassword — хэш bcrypt cost 12, не совпадает с паролем и проверяется checkPassword.
func TestHashPassword(t *testing.T) {
	hash, err := hashPassword(validPassword)
	if err != nil {
		t.Fatalf("ожидали отсутствие ошибки, получили %v", err)
	}
	if hash == validPassword {
		t.Fatalf("хэш совпал с паролем — пароль не захэширован")
	}
	if strings.Contains(hash, validPassword) {
		t.Fatalf("хэш содержит пароль в открытом виде")
	}

	cost, err := bcrypt.Cost([]byte(hash))
	if err != nil {
		t.Fatalf("не удалось определить cost хэша: %v", err)
	}
	if cost != bcryptCost {
		t.Errorf("ожидали cost=%d, получили %d", bcryptCost, cost)
	}
	if bcryptCost != 12 {
		t.Errorf("зафиксированный cost должен быть 12, получили %d", bcryptCost)
	}

	if !checkPassword(hash, validPassword) {
		t.Errorf("checkPassword отклонил верный пароль")
	}
}

// TestHashPassword_Salt — два хэша одного пароля различаются (случайная соль).
func TestHashPassword_Salt(t *testing.T) {
	first, err := hashPassword(validPassword)
	if err != nil {
		t.Fatalf("первый хэш: %v", err)
	}
	second, err := hashPassword(validPassword)
	if err != nil {
		t.Fatalf("второй хэш: %v", err)
	}
	if first == second {
		t.Errorf("хэши одного пароля совпали — соль не используется")
	}
}

// TestHashPassword_TooLong — bcrypt не хэширует пароли длиннее 72 байт.
func TestHashPassword_TooLong(t *testing.T) {
	_, err := hashPassword(strings.Repeat("x", 73))
	if !errors.Is(err, bcrypt.ErrPasswordTooLong) {
		t.Fatalf("ожидали bcrypt.ErrPasswordTooLong, получили %v", err)
	}
}

// TestCheckPassword_Mismatch — неверный пароль и мусорный хэш дают false.
func TestCheckPassword_Mismatch(t *testing.T) {
	hash, err := hashPassword(validPassword)
	if err != nil {
		t.Fatalf("подготовка хэша: %v", err)
	}

	cases := []struct {
		name     string
		hash     string
		password string
	}{
		{"другой пароль", hash, "wrong-password"},
		{"пустой пароль", hash, ""},
		{"пустой хэш", "", validPassword},
		{"мусорный хэш", "not-a-bcrypt-hash", validPassword},
		{"хэш в открытом виде", validPassword, validPassword},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if checkPassword(tc.hash, tc.password) {
				t.Errorf("ожидали false для пары (%q, %q)", tc.hash, tc.password)
			}
		})
	}
}
