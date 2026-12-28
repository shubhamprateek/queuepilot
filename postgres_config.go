package main

import (
	"context"
	"errors"
	"net"
	"net/url"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

func postgresConfig(dsn string) (*pgx.ConnConfig, error) {
	u, err := url.Parse(dsn)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") ||
		u.User == nil || u.User.Username() == "" || u.Hostname() == "" ||
		strings.Contains(u.Hostname(), ",") || len(u.Path) <= 1 || u.Fragment != "" {
		return nil, errors.New("invalid PostgreSQL connection URL")
	}
	q, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return nil, errors.New("invalid PostgreSQL connection options")
	}
	for key, values := range q {
		switch key {
		case "sslmode", "sslrootcert", "sslcert", "sslkey":
		default:
			return nil, errors.New("unsupported PostgreSQL connection option")
		}
		if len(values) != 1 {
			return nil, errors.New("ambiguous PostgreSQL connection option")
		}
	}
	mode := q.Get("sslmode")
	ip := net.ParseIP(u.Hostname())
	if mode != "verify-full" && !(mode == "disable" && ip != nil && ip.IsLoopback()) {
		return nil, errors.New("PostgreSQL requires sslmode=verify-full (loopback tests may use disable)")
	}
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil || cfg.Host != u.Hostname() || len(cfg.Fallbacks) != 0 {
		return nil, errors.New("invalid PostgreSQL driver configuration")
	}
	if mode == "verify-full" && (cfg.TLSConfig == nil || cfg.TLSConfig.InsecureSkipVerify) {
		return nil, errors.New("PostgreSQL TLS verification is required")
	}
	cfg.ConnectTimeout = 3 * time.Second
	return cfg, nil
}

func openPostgresQueue(ctx context.Context, dsn string) (*postgresQueue, error) {
	cfg, err := postgresConfig(dsn)
	if err != nil {
		return nil, err
	}
	db := stdlib.OpenDB(*cfg)
	db.SetMaxOpenConns(8)
	db.SetMaxIdleConns(8)
	db.SetConnMaxIdleTime(2 * time.Minute)
	db.SetConnMaxLifetime(30 * time.Minute)
	if err := migratePostgres(ctx, db); err != nil {
		_ = db.Close()
		return nil, errors.New("PostgreSQL queue unavailable or schema initialization failed")
	}
	return &postgresQueue{db: db}, nil
}
