package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"

	"secure-share/internal/config"
	"secure-share/internal/handler"
	"secure-share/internal/queue"
	"secure-share/internal/storage"
)

func main() {
	if err := run(); err != nil {
		slog.Error("fatal error", "error", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cfg, err := config.Load()
	if err != nil {
		return err
	}

	pg, err := storage.NewPostgresStorage(ctx, cfg.PostgresDSN)
	if err != nil {
		return err
	}
	defer pg.Close()

	minioStorage, err := storage.NewMinioStorage(ctx, cfg)
	if err != nil {
		return err
	}

	mq, err := queue.New(cfg.RabbitMQURL)
	if err != nil {
		return err
	}
	defer mq.Close()

	fileHandler := handler.NewFileHandler(pg, minioStorage, mq)

	cleanupHandler := queue.NewCleanupHandler(mq, pg, minioStorage)
	go func() {
		if err := cleanupHandler.Run(ctx); err != nil {
			slog.Error("cleanup consumer stopped with error", "error", err)
		}
	}()

	r := chi.NewRouter()
	r.Use(middleware.Logger)
	r.Use(middleware.Recoverer)

	r.Post("/upload", fileHandler.Upload)
	r.Get("/download/{id}", fileHandler.Download)
	r.Delete("/files/{id}", fileHandler.Delete)
	r.Post("/files/{id}/reset-attempts", fileHandler.ResetPasswordAttempts)

	srv := &http.Server{
		Addr:    ":" + cfg.Port,
		Handler: r,
	}

	go func() {
		slog.Info("starting server", "port", cfg.Port)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("server error", "error", err)
		}
	}()

	<-ctx.Done()
	slog.Info("shutting down gracefully...")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	return srv.Shutdown(shutdownCtx)
}
