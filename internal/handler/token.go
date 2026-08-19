package handler

import (
	"crypto/rand"
	"encoding/hex"
)

// generateOwnerToken создаёт криптографически случайный токен-секрет,
// который выдаётся загрузившему файл один раз и используется
// для управляющих операций (сброс попыток пароля, ручное удаление в будущем).
func generateOwnerToken() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}
