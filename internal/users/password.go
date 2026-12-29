package users

import (
	"fmt"

	"golang.org/x/crypto/bcrypt"
)

// bcryptCost — стоимость bcrypt (зафиксировано решением этапа 4: cost 12).
const bcryptCost = 12

// hashPassword считает bcrypt-хэш пароля.
// Пароль, хэш и ошибки bcrypt не логируются; текст ошибки не содержит ни пароля, ни хэша.
func hashPassword(password string) (string, error) {
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcryptCost)
	if err != nil {
		return "", fmt.Errorf("hash password: %w", err)
	}
	return string(hash), nil
}

// checkPassword сообщает, совпадает ли пароль с bcrypt-хэшем.
// Любая ошибка сравнения трактуется как «не совпало».
func checkPassword(hash, password string) bool {
	return bcrypt.CompareHashAndPassword([]byte(hash), []byte(password)) == nil
}
