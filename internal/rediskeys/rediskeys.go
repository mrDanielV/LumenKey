// Package rediskeys содержит константы и конструкторы ключей Redis,
// общие для api и data-service (этап 4).
package rediskeys

// SessionPrefix — префикс ключа сессии пользователя в Redis.
// Значение ключа — user_id; создаёт/удаляет data-service (Login/Logout),
// читает api (middleware сессии).
const SessionPrefix = "session:"

// Session возвращает ключ сессии для токена token: session:{token}.
func Session(token string) string {
	return SessionPrefix + token
}
