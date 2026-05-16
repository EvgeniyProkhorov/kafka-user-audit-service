package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config хранит настройки приложения.
type Config struct {
	HTTPAddr string

	DatabaseURL string

	KafkaBrokers          []string
	KafkaUserActionsTopic string
	KafkaAnalyticsGroupID string

	KafkaBatchSize int

	AnalyticsInterval time.Duration

	OutboxBatchSize       int
	OutboxPublishInterval time.Duration
}

// Load читает конфигурацию приложения из environment variables.
func Load() (Config, error) {
	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		return Config{}, fmt.Errorf("DATABASE_URL is required")
	}

	kafkaBatchSize, err := getEnvInt("KAFKA_BATCH_SIZE", 10)
	if err != nil {
		return Config{}, fmt.Errorf("read KAFKA_BATCH_SIZE: %w", err)
	}

	analyticsInterval, err := getEnvDuration("ANALYTICS_INTERVAL", 5*time.Minute)
	if err != nil {
		return Config{}, fmt.Errorf("read ANALYTICS_INTERVAL: %w", err)
	}

	outboxBatchSize, err := getEnvInt("OUTBOX_BATCH_SIZE", 10)
	if err != nil {
		return Config{}, fmt.Errorf("read OUTBOX_BATCH_SIZE: %w", err)
	}

	outboxPublishInterval, err := getEnvDuration("OUTBOX_PUBLISH_INTERVAL", 5*time.Second)
	if err != nil {
		return Config{}, fmt.Errorf("read OUTBOX_PUBLISH_INTERVAL: %w", err)
	}

	return Config{
		HTTPAddr: getEnv("HTTP_ADDR", ":8080"),

		DatabaseURL: databaseURL,

		KafkaBrokers: splitCSV(getEnv("KAFKA_BROKERS", "localhost:9092")),

		KafkaUserActionsTopic: getEnv("KAFKA_USER_ACTIONS_TOPIC", "user-actions"),
		KafkaAnalyticsGroupID: getEnv("KAFKA_ANALYTICS_GROUP_ID", "analytics-group"),

		KafkaBatchSize: kafkaBatchSize,

		AnalyticsInterval: analyticsInterval,

		OutboxBatchSize:       outboxBatchSize,
		OutboxPublishInterval: outboxPublishInterval,
	}, nil
}

// getEnv возвращает значение env-переменной или defaultValue,
// если переменная не задана.
func getEnv(key string, defaultValue string) string {
	value := os.Getenv(key)
	if value == "" {
		return defaultValue
	}

	return value
}

// getEnvInt читает int из env-переменной.
//
// Если переменная не задана, возвращает defaultValue.
// Если задана, но не парсится как int, возвращает ошибку.
func getEnvInt(key string, defaultValue int) (int, error) {
	rawValue := os.Getenv(key)
	if rawValue == "" {
		return defaultValue, nil
	}

	value, err := strconv.Atoi(rawValue)
	if err != nil {
		return 0, fmt.Errorf("parse int: %w", err)
	}

	return value, nil
}

// getEnvDuration читает duration из env-переменной.
//
// Формат значения — стандартный Go duration:
// 30s, 5m, 1h.
//
// Например:
// ANALYTICS_INTERVAL=5m
// ANALYTICS_INTERVAL=30s
func getEnvDuration(key string, defaultValue time.Duration) (time.Duration, error) {
	rawValue := os.Getenv(key)
	if rawValue == "" {
		return defaultValue, nil
	}

	value, err := time.ParseDuration(rawValue)
	if err != nil {
		return 0, fmt.Errorf("parse duration: %w", err)
	}

	return value, nil
}

// splitCSV превращает строку вида "localhost:9092,kafka2:9092"
// в []string.
//
// Это удобно для Kafka brokers, потому что brokers обычно задаются списком.
func splitCSV(value string) []string {
	parts := strings.Split(value, ",")

	result := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}

		result = append(result, part)
	}

	return result
}
