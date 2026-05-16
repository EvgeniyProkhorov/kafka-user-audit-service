package main

import (
	"context"
	"database/sql"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	httpSwagger "github.com/swaggo/http-swagger"

	"github.com/go-chi/chi/v5"

	_ "kafka-user-audit-service-practice/docs"
	brokerkafka "kafka-user-audit-service-practice/internal/broker/kafka"
	"kafka-user-audit-service-practice/internal/config"
	"kafka-user-audit-service-practice/internal/migrations"
	"kafka-user-audit-service-practice/internal/repository/postgres"
	"kafka-user-audit-service-practice/internal/service"
	httptransport "kafka-user-audit-service-practice/internal/transport/http"
	"kafka-user-audit-service-practice/internal/validation"

	_ "github.com/lib/pq"
)

// @title Kafka User Audit Service API
// @version 1.0
// @description Микросервис аудита пользовательских действий с PostgreSQL и Apache Kafka.
// @description Сервис записывает audit-события, публикует их в Kafka и позволяет получать историю и статистику.
// @BasePath /
func main() {

	appCtx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("load config: %v", err)
	}

	db, err := sql.Open("postgres", cfg.DatabaseURL)
	if err != nil {
		log.Fatalf("open database: %v", err)
	}
	defer db.Close()

	if err := db.Ping(); err != nil {
		log.Fatalf("ping database: %v", err)
	}

	if err := migrations.Run(context.Background(), db, "migrations"); err != nil {
		log.Fatalf("run migrations: %v", err)
	}

	repo := postgres.NewAuditRepository(db)
	statsRepo := postgres.NewStatsRepository(db)
	outboxRepo := postgres.NewOutboxRepository(db)

	producer := brokerkafka.NewProducer(
		cfg.KafkaBrokers,
		cfg.KafkaUserActionsTopic,
	)
	defer func() {
		if err := producer.Close(); err != nil {
			log.Printf("close kafka producer: %v", err)
		}
	}()

	outboxPublisher := service.NewOutboxPublisher(
		outboxRepo,
		producer,
		cfg.OutboxBatchSize,
	)

	replayReader := brokerkafka.NewReplayReader(
		cfg.KafkaBrokers,
		cfg.KafkaUserActionsTopic,
		3,
		10000,
	)

	auditService := service.NewAuditService(
		repo,
		cfg.KafkaUserActionsTopic,
	)
	statsService := service.NewStatsService(statsRepo)
	rebuildStatsService := service.NewRebuildStatsService(
		replayReader,
		statsRepo,
	)

	validator := validation.NewValidator()
	auditHandler := httptransport.NewAuditHandler(auditService, validator)
	statsHandler := httptransport.NewStatsHandler(statsService, validator)
	adminHandler := httptransport.NewAdminHandler(
		rebuildStatsService,
		validator,
	)
	router := chi.NewRouter()
	router.Route("/api", func(r chi.Router) {
		r.Post("/audit", auditHandler.CreateAuditEvent)
		r.Get("/audit", auditHandler.ListAuditEvents)

		r.Get("/stats", statsHandler.GetUserStats)

		r.Post("/admin/rebuild-stats", adminHandler.RebuildStats)

		router.Get("/swagger/*", httpSwagger.WrapHandler)
	})

	// analyticsConsumer читает сообщения из Kafka topic user-actions
	analyticsConsumer := brokerkafka.NewAnalyticsConsumer(
		cfg.KafkaBrokers,
		cfg.KafkaUserActionsTopic,
		cfg.KafkaAnalyticsGroupID,
		cfg.KafkaBatchSize,
		statsService,
	)
	defer func() {
		if err := analyticsConsumer.Close(); err != nil {
			log.Printf("close analytics consumer: %v", err)
		}
	}()

	server := &http.Server{
		Addr:    cfg.HTTPAddr,
		Handler: router,
	}

	go func() {
		log.Printf("server started on %s", cfg.HTTPAddr)

		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("listen and serve: %v", err)
		}
	}()

	// Запускаем periodic analytics runner.
	go func() {
		ticker := time.NewTicker(cfg.AnalyticsInterval)
		defer ticker.Stop()

		for {
			select {
			case <-appCtx.Done():
				log.Printf("analytics runner stopped")
				return

			case <-ticker.C:
				runCtx, cancel := context.WithTimeout(appCtx, 30*time.Second)

				if err := analyticsConsumer.RunOnce(runCtx); err != nil {
					log.Printf("analytics consumer run once: %v", err)
				}

				cancel()
			}
		}
	}()

	// Запускаем periodic outbox publisher.
	go func() {
		ticker := time.NewTicker(cfg.OutboxPublishInterval)
		defer ticker.Stop()

		for {
			select {
			case <-appCtx.Done():
				log.Printf("outbox publisher stopped")
				return

			case <-ticker.C:
				runCtx, cancel := context.WithTimeout(appCtx, 30*time.Second)

				if err := outboxPublisher.RunOnce(runCtx); err != nil {
					log.Printf("outbox publisher run once: %v", err)
				}

				cancel()
			}
		}
	}()

	<-appCtx.Done()

	log.Printf("shutdown signal received")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := server.Shutdown(shutdownCtx); err != nil {
		log.Printf("http server shutdown: %v", err)
	}

	log.Printf("server stopped")
}
