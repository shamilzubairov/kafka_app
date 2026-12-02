package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"golang.org/x/crypto/bcrypt"
)

// unique_violation (код ошибки SQLSTATE 23505) — это ошибка PostgreSQL,
// которая возникает при попытке вставить (INSERT) или обновить (UPDATE) строку так,
// что значение ключа нарушает ограничение уникальности.
var UniqueViolationPgErrCode = "23505"

var (
	jwtSecret []byte
	dbPool    *pgxpool.Pool
)

const (
	accessTTL  = 15 * time.Minute
	refreshTTL = 7 * 24 * time.Hour
)

type CredentialsRequest struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

type RefreshRequest struct {
	RefreshToken string `json:"refresh_token"`
}

type TokenPairResponse struct {
	AccessToken  string `json:"access_token"`
	RefreshToken string `json:"refresh_token"`
	ExpiresIn    int    `json:"expires_in"`
}

func getEnv(key, fallback string) string {
	if val, ok := os.LookupEnv(key); ok && val != "" {
		return val
	}
	return fallback
}

func main() {
	// Инициализируем JSON-логгер как стандартный для всего приложения (идеально для Loki/Promtail)
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))
	slog.SetDefault(logger)

	jwtSecret = []byte(getEnv("JWT_SECRET", "super-secret-dev-key-change-me"))
	port := getEnv("PORT", "8081")
	dbURL := getEnv("DATABASE_URL", "postgres://user:password@postgres:5432/app_db?sslmode=disable")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var err error
	dbPool, err = pgxpool.New(ctx, dbURL)
	if err != nil {
		slog.Error("unable to connect to database", "error", err)
		os.Exit(1)
	}
	defer dbPool.Close()

	query := `
	CREATE TABLE IF NOT EXISTS users (
		id SERIAL PRIMARY KEY,
		username VARCHAR(64) UNIQUE NOT NULL,
		password_hash TEXT NOT NULL,
		created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
	);`

	if _, err := dbPool.Exec(ctx, query); err != nil {
		slog.Error("failed to initialize db schema", "error", err)
		os.Exit(1)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", handleHealthz)
	mux.HandleFunc("POST /register", handleRegister)
	mux.HandleFunc("POST /login", handleLogin)
	mux.HandleFunc("POST /refresh", handleRefresh)
	mux.HandleFunc("GET /verify", handleVerify)

	slog.Info("auth-service started", "port", port)
	if err := http.ListenAndServe(":"+port, mux); err != nil {
		slog.Error("server failed", "error", err)
		os.Exit(1)
	}
}

func handleHealthz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()

	if err := dbPool.Ping(ctx); err != nil {
		slog.Warn("healthz db ping failed", "error", err)
		http.Error(w, "db unreachable", http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("ok"))
}

func handleRegister(w http.ResponseWriter, r *http.Request) {
	var req CredentialsRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, `{"error":"invalid json"}`, http.StatusBadRequest)
		return
	}

	req.Username = strings.TrimSpace(req.Username)
	if len(req.Username) < 3 || len(req.Password) < 3 {
		http.Error(w, `{"error":"username and password must be >= 3 chars"}`, http.StatusBadRequest)
		return
	}

	hash, err := bcrypt.GenerateFromPassword([]byte(req.Password), bcrypt.DefaultCost)
	if err != nil {
		slog.Error("bcrypt password hashing failed", "error", err)
		http.Error(w, `{"error":"internal server error"}`, http.StatusInternalServerError)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	_, err = dbPool.Exec(ctx,
		`INSERT INTO users (username, password_hash) VALUES ($1, $2)`,
		req.Username, string(hash),
	)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == UniqueViolationPgErrCode {
			slog.Warn("registration conflict: username already exists", "username", req.Username)
			http.Error(w, `{"error":"username already exists"}`, http.StatusConflict)
			return
		}
		slog.Error("db insert failed during registration", "username", req.Username, "error", err)
		http.Error(w, `{"error":"internal server error"}`, http.StatusInternalServerError)
		return
	}

	slog.Info("registered new user", "username", req.Username)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	w.Write([]byte(`{"status":"registered"}`))
}

func handleLogin(w http.ResponseWriter, r *http.Request) {
	var req CredentialsRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, `{"error":"invalid json"}`, http.StatusBadRequest)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	var storedHash string
	err := dbPool.QueryRow(ctx,
		`SELECT password_hash FROM users WHERE username = $1`,
		req.Username,
	).Scan(&storedHash)

	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			slog.Warn("failed login attempt: user not found", "username", req.Username)
			http.Error(w, `{"error":"invalid credentials"}`, http.StatusUnauthorized)
			return
		}
		slog.Error("db query failed during login", "username", req.Username, "error", err)
		http.Error(w, `{"error":"internal server error"}`, http.StatusInternalServerError)
		return
	}

	if err := bcrypt.CompareHashAndPassword([]byte(storedHash), []byte(req.Password)); err != nil {
		slog.Warn("failed login attempt: invalid password", "username", req.Username)
		http.Error(w, `{"error":"invalid credentials"}`, http.StatusUnauthorized)
		return
	}

	pair, err := generateTokenPair(req.Username)
	if err != nil {
		slog.Error("failed to generate token pair", "username", req.Username, "error", err)
		http.Error(w, `{"error":"internal server error"}`, http.StatusInternalServerError)
		return
	}

	slog.Info("user logged in", "username", req.Username)
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(pair)
}

func generateTokenPair(username string) (TokenPairResponse, error) {
	now := time.Now()

	accessClaims := jwt.MapClaims{
		"sub":  username,
		"type": "access",
		"iat":  now.Unix(),
		"exp":  now.Add(accessTTL).Unix(),
	}
	accessStr, err := jwt.NewWithClaims(jwt.SigningMethodHS256, accessClaims).SignedString(jwtSecret)
	if err != nil {
		return TokenPairResponse{}, err
	}

	refreshClaims := jwt.MapClaims{
		"sub":  username,
		"type": "refresh",
		"iat":  now.Unix(),
		"exp":  now.Add(refreshTTL).Unix(),
	}
	refreshStr, err := jwt.NewWithClaims(jwt.SigningMethodHS256, refreshClaims).SignedString(jwtSecret)
	if err != nil {
		return TokenPairResponse{}, err
	}

	return TokenPairResponse{
		AccessToken:  accessStr,
		RefreshToken: refreshStr,
		ExpiresIn:    int(accessTTL.Seconds()),
	}, nil
}

// ядро безопасности auth-service. Она принимает сырую строку JWT и ожидаемый тип ("access" или "refresh"),
// проверяет подлинность токена и возвращает имя пользователя (sub), если всё в порядке.
func parseAndValidateToken(tokenStr, expectedType string) (string, error) {
	token, err := jwt.Parse(tokenStr, func(t *jwt.Token) (interface{}, error) {
		if _, ok := t.Method.(*jwt.SigningMethodHMAC); !ok {
			return nil, fmt.Errorf("unexpected signing method: %v", t.Header["alg"])
		}
		return jwtSecret, nil
	})
	if err != nil || !token.Valid {
		return "", fmt.Errorf("invalid or expired token")
	}

	claims, ok := token.Claims.(jwt.MapClaims)
	if !ok {
		return "", fmt.Errorf("invalid claims")
	}

	tokenType, _ := claims["type"].(string)
	if tokenType != expectedType {
		return "", fmt.Errorf("invalid token type: expected %s", expectedType)
	}

	sub, _ := claims["sub"].(string)
	return sub, nil
}

// POST /auth/refresh запускается на стороне клиента — либо скриптом/фронтендом автоматически
// при получении 401, либо вручную при тестировании.
// Traefik не умеет сам вызывать /refresh (потому что у Traefik нет твоего refresh_token — он хранится только у клиента)
func handleRefresh(w http.ResponseWriter, r *http.Request) {
	var req RefreshRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.RefreshToken == "" {
		http.Error(w, `{"error":"refresh_token is required"}`, http.StatusBadRequest)
		return
	}

	username, err := parseAndValidateToken(req.RefreshToken, "refresh")
	if err != nil {
		slog.Warn("invalid refresh token attempt", "error", err)
		http.Error(w, `{"error":"invalid or expired refresh token"}`, http.StatusUnauthorized)
		return
	}

	pair, err := generateTokenPair(username)
	if err != nil {
		slog.Error("failed to generate token pair on refresh", "username", username, "error", err)
		http.Error(w, `{"error":"internal server error"}`, http.StatusInternalServerError)
		return
	}

	slog.Info("token pair refreshed", "username", username)
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(pair)
}

// Traefik middleware - вызывается автоматически Traefik (через ForwardAuth) при каждом запросе к защищённым эндпоинтам (/events)
func handleVerify(w http.ResponseWriter, r *http.Request) {
	authHeader := r.Header.Get("Authorization")
	if authHeader == "" || !strings.HasPrefix(authHeader, "Bearer ") {
		http.Error(w, `{"error":"missing or invalid Authorization header"}`, http.StatusUnauthorized)
		return
	}

	tokenStr := strings.TrimPrefix(authHeader, "Bearer ")

	username, err := parseAndValidateToken(tokenStr, "access")
	if err != nil {
		slog.Warn("token verification failed", "error", err)
		http.Error(w, `{"error":"invalid or expired access token"}`, http.StatusUnauthorized)
		return
	}

	if username != "" {
		w.Header().Set("X-User", username)
	}
	w.WriteHeader(http.StatusOK)
}
