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
	ID        string    `json:"id"`
	ExpiresAt time.Time `json:"expires_at"`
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
	if err := h.minio.Upload(ctx, storageKey, file, header.Size, contentType); err != nil {
		slog.Error("upload to minio failed", "error", err)
		writeError(w, http.StatusInternalServerError, "storage error")
		return
	}

	f := &models.File{
		Filename:     header.Filename,
		StorageKey:   storageKey,
		SizeBytes:    header.Size,
		ContentType:  contentType,
		MaxDownloads: 1,
		ExpiresAt:    time.Now().Add(defaultTTL),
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
		ID:        id.String(),
		ExpiresAt: f.ExpiresAt,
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

	obj, err := h.minio.Download(ctx, f.StorageKey)
	if err != nil {
		slog.Error("download from minio failed", "error", err)
		writeError(w, http.StatusInternalServerError, "storage error")
		return
	}
	defer obj.Close()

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

	if _, err := writeStream(w, obj); err != nil {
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

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
