package storage

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"secure-share/internal/models"
)

var ErrNotFound = errors.New("file not found")

// PostgresStorage — слой доступа к метаданным файлов.
type PostgresStorage struct {
	pool *pgxpool.Pool
}

func NewPostgresStorage(ctx context.Context, dsn string) (*PostgresStorage, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("create pgx pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	return &PostgresStorage{pool: pool}, nil
}

func (s *PostgresStorage) Close() {
	s.pool.Close()
}

// CreateFile вставляет новую запись о файле и возвращает сгенерированный id.
func (s *PostgresStorage) CreateFile(ctx context.Context, f *models.File) (uuid.UUID, error) {
	var id uuid.UUID
	query := `
		INSERT INTO files (
			filename, storage_key, size_bytes, content_type,
			password_hash, owner_token_hash, encryption_key, max_downloads, expires_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		RETURNING id
	`
	err := s.pool.QueryRow(ctx, query,
		f.Filename, f.StorageKey, f.SizeBytes, f.ContentType,
		f.PasswordHash, f.OwnerTokenHash, f.EncryptionKey, f.MaxDownloads, f.ExpiresAt,
	).Scan(&id)
	if err != nil {
		return uuid.Nil, fmt.Errorf("insert file: %w", err)
	}
	return id, nil
}

// GetFile достаёт метаданные файла по id.
func (s *PostgresStorage) GetFile(ctx context.Context, id uuid.UUID) (*models.File, error) {
	var f models.File
	query := `
		SELECT id, filename, storage_key, size_bytes, content_type,
		       password_hash, password_attempts, owner_token_hash, encryption_key, max_downloads, download_count,
		       created_at, expires_at, deleted
		FROM files
		WHERE id = $1
	`
	err := s.pool.QueryRow(ctx, query, id).Scan(
		&f.ID, &f.Filename, &f.StorageKey, &f.SizeBytes, &f.ContentType,
		&f.PasswordHash, &f.PasswordAttempts, &f.OwnerTokenHash, &f.EncryptionKey, &f.MaxDownloads, &f.DownloadCount,
		&f.CreatedAt, &f.ExpiresAt, &f.Deleted,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("select file: %w", err)
	}
	return &f, nil
}

// IncrementDownloadCount атомарно увеличивает счётчик скачиваний на 1.
// Используем UPDATE ... RETURNING, чтобы не было гонки между "прочитать -> проверить -> записать".
func (s *PostgresStorage) IncrementDownloadCount(ctx context.Context, id uuid.UUID) (int, error) {
	var count int
	query := `
		UPDATE files
		SET download_count = download_count + 1
		WHERE id = $1
		RETURNING download_count
	`
	err := s.pool.QueryRow(ctx, query, id).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("increment download count: %w", err)
	}
	return count, nil
}

// MarkDeleted помечает файл как удалённый (soft-delete).
func (s *PostgresStorage) MarkDeleted(ctx context.Context, id uuid.UUID) error {
	query := `UPDATE files SET deleted = true WHERE id = $1`
	_, err := s.pool.Exec(ctx, query, id)
	if err != nil {
		return fmt.Errorf("mark deleted: %w", err)
	}
	return nil
}

// IncrementPasswordAttempts атомарно увеличивает счётчик неудачных попыток ввода пароля.
func (s *PostgresStorage) IncrementPasswordAttempts(ctx context.Context, id uuid.UUID) (int, error) {
	var attempts int
	query := `
		UPDATE files
		SET password_attempts = password_attempts + 1
		WHERE id = $1
		RETURNING password_attempts
	`
	err := s.pool.QueryRow(ctx, query, id).Scan(&attempts)
	if err != nil {
		return 0, fmt.Errorf("increment password attempts: %w", err)
	}
	return attempts, nil
}

// ResetPasswordAttempts обнуляет счётчик неудачных попыток ввода пароля.
// Используется владельцем файла (через owner token) для разблокировки после rate limit.
func (s *PostgresStorage) ResetPasswordAttempts(ctx context.Context, id uuid.UUID) error {
	query := `UPDATE files SET password_attempts = 0 WHERE id = $1`
	_, err := s.pool.Exec(ctx, query, id)
	if err != nil {
		return fmt.Errorf("reset password attempts: %w", err)
	}
	return nil
}
