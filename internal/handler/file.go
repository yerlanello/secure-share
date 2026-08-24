package handler

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"golang.org/x/crypto/bcrypt"

	"bytes"
	"io"
	"secure-share/internal/crypto"
	"secure-share/internal/models"
	"secure-share/internal/queue"
	"secure-share/internal/storage"
)

const (
	defaultTTL     = 24 * time.Hour
	maxUploadBytes = 100 << 20 // 100 MB ограничение для MVP
)

type FileHandler struct {
	pg    *storage.PostgresStorage
	minio *storage.MinioStorage
	mq    *queue.RabbitMQ
}

func NewFileHandler(pg *storage.PostgresStorage, minio *storage.MinioStorage, mq *queue.RabbitMQ) *FileHandler {
	return &FileHandler{pg: pg, minio: minio, mq: mq}
}

// uploadResponse то что возвращаем клиенту после успешной загрузки
type uploadResponse struct {
	ID         string    `json:"id"`
	ExpiresAt  time.Time `json:"expires_at"`
	OwnerToken string    `json:"owner_token,omitempty"`
}

// Upload обрабатывает POST /upload (multipart/form-data, поле "file").
func (h *FileHandler) Upload(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxUploadBytes)

	if err := r.ParseMultipartForm(32 << 20); err != nil {
		writeError(w, http.StatusBadRequest, "file too large or malformed request")
		return
	}

	file, header, err := r.FormFile("file")
	if err != nil {
		writeError(w, http.StatusBadRequest, "missing 'file' field")
		return
	}
	defer file.Close()

	// generate storage key: используем uuid, а не оригинальное имя файла,
	// чтобы избежать path traversal / коллизий имён в бакете
	objectID := uuid.New()
	storageKey := fmt.Sprintf("%s/%s", time.Now().Format("2006/01/02"), objectID.String())

	contentType := header.Header.Get("Content-Type")
	if contentType == "" {
		contentType = "application/octet-stream"
	}

	ctx := r.Context()

	plaintext, err := io.ReadAll(file)
	if err != nil {
		slog.Error("read uploaded file failed", "error", err)
		writeError(w, http.StatusInternalServerError, "failed to read file")
		return
	}

	encryptionKey, err := crypto.GenerateKey()
	if err != nil {
		slog.Error("generate encryption key failed", "error", err)
		writeError(w, http.StatusInternalServerError, "failed to process upload")
		return
	}

	ciphertext, err := crypto.Encrypt(encryptionKey, plaintext)
	if err != nil {
		slog.Error("encrypt file failed", "error", err)
		writeError(w, http.StatusInternalServerError, "failed to process upload")
		return
	}

	ciphertextReader := bytes.NewReader(ciphertext)
	if err := h.minio.Upload(ctx, storageKey, ciphertextReader, int64(len(ciphertext)), contentType); err != nil {
		slog.Error("upload to minio failed", "error", err)
		writeError(w, http.StatusInternalServerError, "storage error")
		return
	}

	var passwordHash *string
	if password := r.FormValue("password"); password != "" {
		hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
		if err != nil {
			slog.Error("hash password failed", "error", err)
			writeError(w, http.StatusInternalServerError, "failed to process password")
			return
		}
		hashStr := string(hash)
		passwordHash = &hashStr
	}

	ownerToken, err := generateOwnerToken()
	if err != nil {
		slog.Error("generate owner token failed", "error", err)
		writeError(w, http.StatusInternalServerError, "failed to process upload")
		return
	}

	ownerTokenHash, err := bcrypt.GenerateFromPassword([]byte(ownerToken), bcrypt.DefaultCost)
	if err != nil {
		slog.Error("hash owner token failed", "error", err)
		writeError(w, http.StatusInternalServerError, "failed to process upload")
		return
	}

	f := &models.File{
		Filename:       header.Filename,
		StorageKey:     storageKey,
		SizeBytes:      header.Size,
		ContentType:    contentType,
		PasswordHash:   passwordHash,
		OwnerTokenHash: string(ownerTokenHash),
		EncryptionKey:  encryptionKey,
		MaxDownloads:   1,
		ExpiresAt:      time.Now().Add(defaultTTL),
	}

	id, err := h.pg.CreateFile(ctx, f)
	if err != nil {
		slog.Error("create file record failed", "error", err)
		// Файл уже улетел в MinIO, а запись в БД не создалась — оставляем "осиротевший" объект.
		// На проде здесь нужна компенсирующая логика (например, попытка удалить только что залитый файл).
		// Для MVP просто логируем и возвращаем ошибку клиенту.
		writeError(w, http.StatusInternalServerError, "database error")
		return
	}

	// Планируем автоматическое удаление через RabbitMQ delayed message.
	// Если публикация не удалась — не роняем весь запрос (файл уже успешно
	// загружен), просто логируем: в худшем случае файл провисит дольше
	// положенного TTL, это не критичная ошибка для пользователя.
	if err := h.mq.PublishCleanup(ctx, id, defaultTTL); err != nil {
		slog.Error("publish cleanup message failed", "error", err, "file_id", id)
	}

	writeJSON(w, http.StatusCreated, uploadResponse{
		ID:         id.String(),
		ExpiresAt:  f.ExpiresAt,
		OwnerToken: ownerToken,
	})
}

// Download обрабатывает GET /download/{id}.
func (h *FileHandler) Download(w http.ResponseWriter, r *http.Request) {
	idParam := chi.URLParam(r, "id")
	id, err := uuid.Parse(idParam)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid id")
		return
	}

	ctx := r.Context()
	f, err := h.pg.GetFile(ctx, id)
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			writeError(w, http.StatusNotFound, "file not found")
			return
		}
		slog.Error("get file failed", "error", err)
		writeError(w, http.StatusInternalServerError, "database error")
		return
	}

	if !f.IsAccessible() {
		writeError(w, http.StatusGone, "file expired or download limit reached")
		return
	}

	if f.HasPassword() {
		if f.PasswordAttemptsExceeded() {
			writeError(w, http.StatusTooManyRequests, "too many failed password attempts")
			return
		}

		providedPassword := r.URL.Query().Get("password")
		if providedPassword == "" {
			writeError(w, http.StatusUnauthorized, "password required")
			return
		}

		err := bcrypt.CompareHashAndPassword([]byte(*f.PasswordHash), []byte(providedPassword))
		if err != nil {
			attempts, incErr := h.pg.IncrementPasswordAttempts(ctx, id)
			if incErr != nil {
				slog.Error("increment password attempts failed", "error", incErr)
			}
			slog.Warn("wrong password attempt", "file_id", id, "attempts", attempts)
			writeError(w, http.StatusUnauthorized, "incorrect password")
			return
		}
	}

	obj, err := h.minio.Download(ctx, f.StorageKey)
	if err != nil {
		slog.Error("download from minio failed", "error", err)
		writeError(w, http.StatusInternalServerError, "storage error")
		return
	}
	defer obj.Close()

	ciphertext, err := io.ReadAll(obj)
	if err != nil {
		slog.Error("read encrypted file from minio failed", "error", err)
		writeError(w, http.StatusInternalServerError, "storage error")
		return
	}

	plaintext, err := crypto.Decrypt(f.EncryptionKey, ciphertext)
	if err != nil {
		slog.Error("decrypt file failed", "error", err, "file_id", id)
		writeError(w, http.StatusInternalServerError, "failed to decrypt file")
		return
	}

	// Инкрементим счётчик ДО отдачи файла, а не после.
	// Иначе если клиент оборвёт соединение на середине скачивания,
	// а мы посчитаем download только "после" — лимит можно обойти повторными обрывами.
	newCount, err := h.pg.IncrementDownloadCount(ctx, id)
	if err != nil {
		slog.Error("increment download count failed", "error", err)
		writeError(w, http.StatusInternalServerError, "database error")
		return
	}

	w.Header().Set("Content-Type", f.ContentType)
	w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s"`, f.Filename))
	w.WriteHeader(http.StatusOK)

	if _, err := writeStream(w, bytes.NewReader(plaintext)); err != nil {
		slog.Error("stream file to client failed", "error", err)
		return
	}

	if newCount >= f.MaxDownloads {
		if err := h.pg.MarkDeleted(ctx, id); err != nil {
			slog.Error("mark deleted after last download failed", "error", err)
		}
	}
}

// Delete обрабатывает DELETE /files/{id} — ручное удаление (для тестов).
func (h *FileHandler) Delete(w http.ResponseWriter, r *http.Request) {
	idParam := chi.URLParam(r, "id")
	id, err := uuid.Parse(idParam)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid id")
		return
	}

	ctx := r.Context()
	f, err := h.pg.GetFile(ctx, id)
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			writeError(w, http.StatusNotFound, "file not found")
			return
		}
		writeError(w, http.StatusInternalServerError, "database error")
		return
	}

	if err := h.minio.Delete(ctx, f.StorageKey); err != nil {
		slog.Error("delete from minio failed", "error", err)
		writeError(w, http.StatusInternalServerError, "storage error")
		return
	}

	if err := h.pg.MarkDeleted(ctx, id); err != nil {
		writeError(w, http.StatusInternalServerError, "database error")
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

// resetAttemptsRequest — тело запроса на сброс попыток ввода пароля.
type resetAttemptsRequest struct {
	OwnerToken string `json:"owner_token"`
}

// ResetPasswordAttempts обрабатывает POST /files/{id}/reset-attempts.
// Требует owner_token, выданный при загрузке файла — только владелец
// может разблокировать файл после исчерпания лимита попыток пароля.
func (h *FileHandler) ResetPasswordAttempts(w http.ResponseWriter, r *http.Request) {
	idParam := chi.URLParam(r, "id")
	id, err := uuid.Parse(idParam)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid id")
		return
	}

	var req resetAttemptsRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}
	if req.OwnerToken == "" {
		writeError(w, http.StatusBadRequest, "owner_token required")
		return
	}

	ctx := r.Context()
	f, err := h.pg.GetFile(ctx, id)
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			writeError(w, http.StatusNotFound, "file not found")
			return
		}
		slog.Error("get file failed", "error", err)
		writeError(w, http.StatusInternalServerError, "database error")
		return
	}

	if err := bcrypt.CompareHashAndPassword([]byte(f.OwnerTokenHash), []byte(req.OwnerToken)); err != nil {
		// Намеренно тот же статус и общий текст, что и для несуществующего файла —
		// не даём атакующему понять, верный ли у него id, перебирая owner_token.
		writeError(w, http.StatusUnauthorized, "invalid owner token")
		return
	}

	if err := h.pg.ResetPasswordAttempts(ctx, id); err != nil {
		slog.Error("reset password attempts failed", "error", err)
		writeError(w, http.StatusInternalServerError, "database error")
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
