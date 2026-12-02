package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"google.golang.org/protobuf/proto"

	pb "app/proto"
)

// Структура для ответа на GET /events
type EventRecord struct {
	UserID  string `json:"user_id"`
	Action  string `json:"action"`
	Message string `json:"message"`
}

var (
	messagesProcessed = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "consumer_messages_processed_total",
			Help: "Количество обработанных сообщений из Kafka",
		},
		[]string{"status"}, // "success", "duplicate", "error"
	)

	dbInsertDuration = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "consumer_db_insert_duration_seconds",
			Help:    "Время транзакции записи в PostgreSQL",
			Buckets: prometheus.DefBuckets,
		},
	)
)

func main() {
	broker := os.Getenv("KAFKA_BROKERS")
	groupID := "group-1"
	topic := os.Getenv("KAFKA_TOPIC")
	dbDSN := os.Getenv("DB_DSN")

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pool, err := pgxpool.New(ctx, dbDSN)
	if err != nil {
		slog.Error("Unable to connect to database", slog.Any("error", err))
		os.Exit(1)
	}
	defer pool.Close()

	_, err = pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS processed_events (
			event_id UUID PRIMARY KEY,
			processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		);
		CREATE TABLE IF NOT EXISTS events (
			id SERIAL PRIMARY KEY,
			created_at TIMESTAMPTZ DEFAULT NOW(),
			user_id TEXT NOT NULL,
			action TEXT NOT NULL,
			message TEXT NOT NULL
		);
	`)

	if err != nil {
		slog.Error("Failed to create table", slog.Any("error", err))
		os.Exit(1)
	}

	// 2. Запускаем HTTP-сервер для GET /events в отдельной горутине
	mux := http.NewServeMux()

	mux.Handle("GET /metrics", promhttp.Handler())

	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ok"))
	})

	mux.HandleFunc("GET /events", getEventsHandler(pool))

	httpServer := &http.Server{
		Addr:         ":8082",
		Handler:      mux,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 10 * time.Second,
	}

	go func() {
		slog.Info("Consumer HTTP API started on :8082")
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("server error", slog.Any("error", err))
			os.Exit(1)
		}
	}()

	c, err := kafka.NewConsumer(&kafka.ConfigMap{
		"bootstrap.servers":  broker,
		"group.id":           groupID,
		"auto.offset.reset":  "earliest", // Читать с начала, если нет смещения
		"enable.auto.commit": false,      // Управляем коммитами сами после tx.Commit()
		"isolation.level":    "read_committed",
	})

	if err != nil {
		slog.Error("error consumer", slog.Any("error", err))
		os.Exit(1)
	}

	// ОБЯЗАТЕЛЬНО: корректный выход из Consumer Group при остановке пода
	defer func() {
		slog.Info("Closing Kafka consumer...")
		c.Close()
	}()

	// Подписка на топик
	if err := c.SubscribeTopics([]string{topic}, nil); err != nil {
		slog.Error("error subscribe", slog.Any("error", err))
		os.Exit(1)
	}

	slog.Info("Confluent Consumer with Exactly-Once started...")

	for {
		select {
		case <-ctx.Done():
			slog.Info("Consumer shutting down...")
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			_ = httpServer.Shutdown(shutdownCtx)
			return
		default:
			// Читаем сообщение с таймаутом 1 секунда, чтобы проверять ctx.Done()
			msg, err := c.ReadMessage(1 * time.Second)
			if err != nil {
				var kafkaErr kafka.Error
				if errors.As(err, &kafkaErr) && kafkaErr.Code() == kafka.ErrAllBrokersDown {
					slog.Error("all brokers down error", slog.Any("error", err))
					continue
				}
				// Корректно отлавливаем таймаут (когда просто нет новых сообщений) и идем на следующий круг
				if errors.As(err, &kafkaErr) && kafkaErr.Code() == kafka.ErrTimedOut {
					continue
				}
				slog.Error("read error", slog.Any("error", err))
				continue
			}

			// Обрабатываем в транзакции БД (Дедупликация + Бизнес-логика)
			if err := processMessage(ctx, pool, msg.Value); err != nil {
				messagesProcessed.WithLabelValues("error").Inc()
				slog.Error("DB processing failed (will retry)", slog.Any("error", err))
				// При ошибке не коммитим offset и перематываем позицию назад,
				// чтобы librdkafka снова отдал это же сообщение
				_ = c.Seek(msg.TopicPartition, 1000)
				time.Sleep(time.Second)
				continue
			}

			// Фиксируем offset в Kafka только ПОСЛЕ успешной транзакции в Postgres
			if _, err := c.CommitMessage(msg); err != nil {
				slog.Error("Failed to commit Kafka offset", slog.Any("error", err))
			}
		}
	}
}

// HTTP-хендлер для получения всех записей из таблицы events
func getEventsHandler(pool *pgxpool.Pool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		limit := 100
		if limitQuery := r.URL.Query().Get("limit"); limitQuery != "" {
			parsedLimit, err := strconv.Atoi(limitQuery)
			if err != nil || parsedLimit <= 0 {
				http.Error(w, "invalid limit parameter", http.StatusBadRequest)
				return
			}
			// Ограничиваем максимальный размер выборки для защиты памяти
			if parsedLimit > 1000 {
				parsedLimit = 1000
			}
			limit = parsedLimit
		}
		rows, err := pool.Query(r.Context(), `
			SELECT user_id, action, message 
			FROM events 
			ORDER BY id DESC 
			LIMIT $1
		`, limit)
		if err != nil {
			slog.Error("Query events error", slog.Any("error", err))
			http.Error(w, "failed to fetch events", http.StatusInternalServerError)
			return
		}
		defer rows.Close()

		// Инициализируем пустой срез, чтобы при отсутствии записей вернулся [], а не null
		events := make([]EventRecord, 0)

		for rows.Next() {
			var ev EventRecord
			if err := rows.Scan(&ev.UserID, &ev.Action, &ev.Message); err != nil {
				slog.Error("Scan row error", slog.Any("error", err))
				http.Error(w, "failed to scan events", http.StatusInternalServerError)
				return
			}
			events = append(events, ev)
		}

		if err := rows.Err(); err != nil {
			slog.Error("Rows iteration error", slog.Any("error", err))
			http.Error(w, "database error", http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(events); err != nil {
			slog.Error("JSON encode error", slog.Any("error", err))
		}
	}
}

func processMessage(ctx context.Context, pool *pgxpool.Pool, raw []byte) error {
	var event pb.UserEvent
	if err := proto.Unmarshal(raw, &event); err != nil {
		messagesProcessed.WithLabelValues("error").Inc()
		return fmt.Errorf("failed to unmarshal protobuf: %w", err)
	}

	start := time.Now()

	tx, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer tx.Rollback(ctx)

	// 1. Дедупликация (Exactly-Once)
	/*
		Ошибка invalid input syntax for type uuid при кастомном UserID:
		В продюсере, если клиент передал в JSON строку "user_id", она уйдёт в Kafka как обычная строка.
		Но в консьюмере колонка event_id имеет тип UUID (event_id UUID PRIMARY KEY).
		При попытке вставить "user_id" в колонку UUID PostgreSQL вернёт ошибку,
		и консьюмер попадёт в бесконечный цикл ретраев (Seek + Sleep) на одном отравленном сообщении,
		заблокировав всю очередь.
	*/
	tag, err := tx.Exec(ctx, `
		INSERT INTO processed_events (event_id)
		VALUES ($1)
		ON CONFLICT (event_id) DO NOTHING
	`, event.UserId)
	if err != nil {
		return fmt.Errorf("insert processed_events: %w", err)
	}

	// количество строк в базе данных, которые были реально вставлены,
	// изменены или удалены выполненным SQL-запросом (INSERT, UPDATE или DELETE).
	if tag.RowsAffected() == 0 {
		messagesProcessed.WithLabelValues("duplicate").Inc()
		// Сообщение уже обрабатывалось ранее!
		// PostgreSQL проигнорировал вставку, затронув 0 строк.
		// Мы понимаем, что это дубль, и безопасно пропускаем его без лишнего запроса SELECT.
		slog.Error("Duplicate event skipped", slog.String("event_id", event.UserId))
		return tx.Commit(ctx)
	}

	// 2. Бизнес-запись
	_, err = tx.Exec(ctx, `
		INSERT INTO events (user_id, action, message)
		VALUES ($1, $2, $3)
	`, event.UserId, event.Action, event.Message)
	if err != nil {
		return fmt.Errorf("insert event: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit tx: %w", err)
	}

	dbInsertDuration.Observe(time.Since(start).Seconds())
	messagesProcessed.WithLabelValues("success").Inc()
	slog.Info("event saved to DB", slog.String("event_id", event.UserId))
	return nil
}
