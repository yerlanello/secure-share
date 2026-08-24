package models

import (
	"time"

	"github.com/google/uuid"
)

// File описывает метаданные загруженного файла.
// Соответствует таблице `files` в Postgres.
type File struct {
	ID          uuid.UUID `db:"id"`
	Filename    string    `db:"filename"`
	StorageKey  string    `db:"storage_key"`
	SizeBytes   int64     `db:"size_bytes"`
	ContentType string    `db:"content_type"`

	PasswordHash     *string `db:"password_hash"` // nil, если пароль не задан
	PasswordAttempts int     `db:"password_attempts"`

	MaxDownloads  int `db:"max_downloads"`
	DownloadCount int `db:"download_count"`

	CreatedAt time.Time `db:"created_at"`
	ExpiresAt time.Time `db:"expires_at"`

	Deleted bool `db:"deleted"`

	OwnerTokenHash string `db:"owner_token_hash"`

	EncryptionKey []byte `db:"encryption_key"`
}

// IsExpired проверяет, истекло ли время жизни файла.
func (f *File) IsExpired() bool {
	return time.Now().After(f.ExpiresAt)
}

// IsExhausted проверяет, исчерпан ли лимит скачиваний.
func (f *File) IsExhausted() bool {
	return f.DownloadCount >= f.MaxDownloads
}

// IsAccessible — можно ли ещё скачать файл (не истёк, не исчерпан, не удалён).
func (f *File) IsAccessible() bool {
	return !f.Deleted && !f.IsExpired() && !f.IsExhausted()
}

const maxPasswordAttempts = 5

// HasPassword — установлен ли пароль на этот файл.
func (f *File) HasPassword() bool {
	return f.PasswordHash != nil
}

// PasswordAttemptsExceeded — исчерпан ли лимит попыток ввода пароля.
func (f *File) PasswordAttemptsExceeded() bool {
	return f.PasswordAttempts >= maxPasswordAttempts
}
