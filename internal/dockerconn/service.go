package dockerconn

import (
	"context"
	"database/sql"
	"errors"
	"net/url"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/huangchengsir/pipewright/internal/configstate"
	"github.com/huangchengsir/pipewright/internal/store"
)

var (
	ErrInvalid  = errors.New("docker connection: invalid input")
	ErrNotFound = errors.New("docker connection: not found")
	ErrConflict = errors.New("docker connection: revision conflict")
	ErrInUse    = errors.New("docker connection: in use")
)

type Connection struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	Endpoint  string `json:"endpoint"`
	Enabled   bool   `json:"enabled"`
	Default   bool   `json:"default"`
	Revision  int64  `json:"revision"`
	CreatedAt int64  `json:"createdAt"`
	UpdatedAt int64  `json:"updatedAt"`
}

type Service struct{ db *sql.DB }

func New(db *sql.DB) *Service { return &Service{db: db} }

func validEndpoint(v string) bool {
	u, err := url.Parse(strings.TrimSpace(v))
	if err != nil || u.Scheme == "" || u.User != nil {
		return false
	}
	return u.Scheme == "unix" || u.Scheme == "tcp" || u.Scheme == "http" || u.Scheme == "https" || u.Scheme == "ssh"
}

func (s *Service) List(ctx context.Context) ([]Connection, error) {
	rows, err := configstate.Queryer(ctx, s.db).QueryContext(ctx, `SELECT id,name,endpoint,enabled,is_default,revision,created_at,updated_at FROM docker_connections ORDER BY name,id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Connection{}
	for rows.Next() {
		var c Connection
		if err := rows.Scan(&c.ID, &c.Name, &c.Endpoint, &c.Enabled, &c.Default, &c.Revision, &c.CreatedAt, &c.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

func (s *Service) GetDefault(ctx context.Context) (Connection, error) {
	var c Connection
	err := configstate.Queryer(ctx, s.db).QueryRowContext(ctx, `SELECT id,name,endpoint,enabled,is_default,revision,created_at,updated_at FROM docker_connections WHERE enabled=1 AND is_default=1 ORDER BY updated_at DESC LIMIT 1`).Scan(&c.ID, &c.Name, &c.Endpoint, &c.Enabled, &c.Default, &c.Revision, &c.CreatedAt, &c.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return c, ErrNotFound
	}
	return c, err
}

func (s *Service) DefaultEndpoint(ctx context.Context) string {
	c, err := s.GetDefault(ctx)
	if err != nil {
		return ""
	}
	return c.Endpoint
}

func (s *Service) Save(ctx context.Context, c Connection) (Connection, error) {
	c.Name = strings.TrimSpace(c.Name)
	c.Endpoint = strings.TrimSpace(c.Endpoint)
	if c.Name == "" || len(c.Name) > 120 || !validEndpoint(c.Endpoint) {
		return Connection{}, ErrInvalid
	}
	if c.ID == "" {
		c.ID = "docker_" + uuid.NewString()
		c.Revision = 1
	} else if c.Revision < 1 {
		return Connection{}, ErrInvalid
	}
	now := time.Now().UnixMilli()
	c.UpdatedAt = now
	if c.CreatedAt == 0 {
		c.CreatedAt = now
	}
	q := configstate.Queryer(ctx, s.db)
	if c.Revision == 1 {
		_, err := q.ExecContext(ctx, store.InsertSQL(store.DialectOf(s.db), "docker_connections", []string{"id", "name", "endpoint", "enabled", "is_default", "revision", "created_at", "updated_at"}, []string{"?", "?", "?", "?", "?", "?", "?", "?"}, []string{"id"}, []string{"name", "endpoint", "enabled", "is_default", "revision", "updated_at"}), c.ID, c.Name, c.Endpoint, c.Enabled, c.Default, c.Revision, c.CreatedAt, c.UpdatedAt)
		if err != nil {
			return Connection{}, err
		}
	} else {
		result, err := q.ExecContext(ctx, `UPDATE docker_connections SET name=?,endpoint=?,enabled=?,is_default=?,revision=?,updated_at=? WHERE id=? AND revision=?`, c.Name, c.Endpoint, c.Enabled, c.Default, c.Revision+1, c.UpdatedAt, c.ID, c.Revision)
		if err != nil {
			return Connection{}, err
		}
		n, _ := result.RowsAffected()
		if n != 1 {
			return Connection{}, ErrConflict
		}
		c.Revision++
	}
	if c.Default {
		_, _ = q.ExecContext(ctx, `UPDATE docker_connections SET is_default=0 WHERE id<>?`, c.ID)
	}
	return c, nil
}

func (s *Service) Delete(ctx context.Context, id string, revision int64) error {
	if id == "" || revision < 1 {
		return ErrInvalid
	}
	r, err := configstate.Queryer(ctx, s.db).ExecContext(ctx, `DELETE FROM docker_connections WHERE id=? AND revision=?`, id, revision)
	if err != nil {
		return err
	}
	n, _ := r.RowsAffected()
	if n != 1 {
		return ErrConflict
	}
	return nil
}
