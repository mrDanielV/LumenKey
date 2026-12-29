// Package users содержит доменную логику пользователей data-service:
// регистрацию, аутентификацию, профиль и настройки.
// Транспорт (gRPC), сессии и HTTP в пакет не входят.
package users

import "errors"

// Доменные ошибки UserService. Сравнивать через errors.Is.
var (
	// ErrInvalidEmail — email пустой или неверного формата.
	ErrInvalidEmail = errors.New("invalid email")
	// ErrInvalidPassword — пароль короче минимальной длины (8 символов).
	ErrInvalidPassword = errors.New("invalid password")
	// ErrEmailTaken — email уже занят другим пользователем (unique-ограничение БД).
	ErrEmailTaken = errors.New("email taken")
	// ErrInvalidCredentials — неверный email или пароль.
	// Причина намеренно не раскрывается, чтобы не давать перечислять пользователей.
	ErrInvalidCredentials = errors.New("invalid credentials")
	// ErrNotFound — пользователь не найден.
	ErrNotFound = errors.New("user not found")
	// ErrInvalidStyle — стиль default_style_id не существует в справочнике styles.
	ErrInvalidStyle = errors.New("invalid style")
)
