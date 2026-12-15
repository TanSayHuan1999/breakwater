package store

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PostgresStore implements Store on a pgx pool.
type PostgresStore struct {
	Pool *pgxpool.Pool
}

func (s *PostgresStore) SeedNodes(ctx context.Context, nodes []Node) error {
	for _, n := range nodes {
		// Capacity follows env config at boot; used is left alone so a
		// restart never fabricates or drops live sessions' accounting.
		if _, err := s.Pool.Exec(ctx,
			`INSERT INTO nodes (id, capacity) VALUES ($1, $2)
			 ON CONFLICT (id) DO UPDATE SET capacity = EXCLUDED.capacity`,
			n.ID, n.Capacity); err != nil {
			return err
		}
	}
	return nil
}

func (s *PostgresStore) NodeCapacity(ctx context.Context, nodeID string) (int, error) {
	var capacity int
	err := s.Pool.QueryRow(ctx,
		`SELECT capacity FROM nodes WHERE id = $1`, nodeID).Scan(&capacity)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, ErrNotFound
	}
	return capacity, err
}

func (s *PostgresStore) SessionCount(ctx context.Context, nodeID string) (int, error) {
	var n int
	err := s.Pool.QueryRow(ctx,
		`SELECT COUNT(*) FROM sessions WHERE node_id = $1`, nodeID).Scan(&n)
	return n, err
}

func (s *PostgresStore) InsertSession(ctx context.Context, sess *Session) error {
	_, err := s.Pool.Exec(ctx,
		`INSERT INTO sessions (id, node_id, client_id) VALUES ($1, $2, $3)`,
		sess.ID, sess.NodeID, sess.ClientID)
	return err
}

// TryIncrement is the hardened admission primitive: the capacity check
// and the increment are a single atomic statement, so two concurrent
// claims can never both take the last slot.
func (s *PostgresStore) TryIncrement(ctx context.Context, nodeID string) (bool, error) {
	var used int
	err := s.Pool.QueryRow(ctx,
		`UPDATE nodes SET used = used + 1
		 WHERE id = $1 AND used < capacity
		 RETURNING used`, nodeID).Scan(&used)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil // node full, or no such node
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

func (s *PostgresStore) Decrement(ctx context.Context, nodeID string) error {
	_, err := s.Pool.Exec(ctx,
		`UPDATE nodes SET used = used - 1 WHERE id = $1 AND used > 0`, nodeID)
	return err
}

func (s *PostgresStore) DeleteSession(ctx context.Context, id string) (string, error) {
	var nodeID string
	err := s.Pool.QueryRow(ctx,
		`DELETE FROM sessions WHERE id = $1 RETURNING node_id`, id).Scan(&nodeID)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrNotFound
	}
	return nodeID, err
}

func (s *PostgresStore) ListNodes(ctx context.Context) ([]NodeRow, error) {
	rows, err := s.Pool.Query(ctx,
		`SELECT n.id, n.capacity, n.used,
		        (SELECT COUNT(*) FROM sessions s WHERE s.node_id = n.id)
		 FROM nodes n ORDER BY n.id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []NodeRow
	for rows.Next() {
		var r NodeRow
		if err := rows.Scan(&r.ID, &r.Capacity, &r.Used, &r.Sessions); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}
