package config

import (
	"fmt"
	"os"
)

type Config struct {
	Port string

	PostgresDSN string

	MinioEndpoint  string
	MinioAccessKey string
	MinioSecretKey string
	MinioBucket    string
	MinioUseSSL    bool

	RabbitMQURL string
}

func Load() (*Config, error) {
	cfg := &Config{
		Port: getEnv("PORT", "8080"),

		PostgresDSN: getEnv(
			"POSTGRES_DSN",
			"postgres://secureshare:secureshare_dev_pass@localhost:5433/secureshare?sslmode=disable",
		),

		MinioEndpoint:  getEnv("MINIO_ENDPOINT", "localhost:9000"),
		MinioAccessKey: getEnv("MINIO_ACCESS_KEY", "minioadmin"),
		MinioSecretKey: getEnv("MINIO_SECRET_KEY", "minioadmin123"),
		MinioBucket:    getEnv("MINIO_BUCKET", "secure-share-files"),
		MinioUseSSL:    getEnv("MINIO_USE_SSL", "false") == "true",

		RabbitMQURL: getEnv("RABBITMQ_URL", "amqp://secureshare:secureshare_dev_pass@localhost:5672/"),
	}

	if cfg.PostgresDSN == "" {
		return nil, fmt.Errorf("POSTGRES_DSN is required")
	}

	return cfg, nil
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
