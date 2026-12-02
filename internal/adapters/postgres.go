package adapters

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/aperiodic-io/agent-broker-benchmarks/internal/bench"
	"github.com/aperiodic-io/agent-broker-benchmarks/internal/workload"
)

// postgresMaxConns caps the client pool; appends beyond it wait for a
// connection, and that wait counts as append latency.
const postgresMaxConns = 256

// postgresSchema keeps one row per record. The primary key orders each
// stream's records for replay and refuses a duplicate sequence.
const postgresSchema = `CREATE TABLE IF NOT EXISTS events (
	stream  text   NOT NULL,
	seq     bigint NOT NULL,
	payload text   NOT NULL,
	PRIMARY KEY (stream, seq))`

func postgresDSN(node, token string) string {
	host, port, _ := strings.Cut(node, ":")
	return fmt.Sprintf("host=%s port=%s user=postgres password=%s dbname=postgres sslmode=disable", host, port, token)
}

// openPostgres writes to the primary (node 0). Each append is one autocommit
// INSERT; a batch is one multi-row INSERT and one commit. The primary returns
// from COMMIT after flushing its WAL and receiving a flush confirmation from
// at least one of the two synchronous standbys.
func openPostgres(ctx context.Context, nodes []string, token string, workers int) (Target, error) {
	cfg, err := pgxpool.ParseConfig(postgresDSN(nodes[0], token))
	if err != nil {
		return Target{}, err
	}
	cfg.MaxConns = int32(min(max(workers, 4), postgresMaxConns))
	cfg.MinConns = cfg.MaxConns
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return Target{}, err
	}
	settings, err := postgresDurability(ctx, pool)
	if err != nil {
		pool.Close()
		return Target{}, err
	}
	if _, err := pool.Exec(ctx, postgresSchema); err != nil {
		pool.Close()
		return Target{}, err
	}
	batch := func(ctx context.Context, name string, events []workload.Event) error {
		var sql strings.Builder
		args := make([]any, 0, 3*len(events))
		sql.WriteString("INSERT INTO events (stream, seq, payload) VALUES ")
		for i, ev := range events {
			if i > 0 {
				sql.WriteByte(',')
			}
			n := 3 * i
			sql.WriteString("($" + strconv.Itoa(n+1) + ",$" + strconv.Itoa(n+2) + ",$" + strconv.Itoa(n+3) + ")")
			args = append(args, name, int64(ev.Sequence), string(ev.Payload))
		}
		tag, err := pool.Exec(ctx, sql.String(), args...)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != int64(len(events)) {
			return fmt.Errorf("Postgres inserted %d of %d records on %s", tag.RowsAffected(), len(events), name)
		}
		return nil
	}
	return Target{
		Writer: func(_ int) bench.Publisher {
			return batchWriter{writer: func(ctx context.Context, name string, ev workload.Event) error {
				return batch(ctx, name, []workload.Event{ev})
			}, batch: batch}
		},
		Close: pool.Close,
		Verify: func(ctx context.Context, exp bench.Expect) (int, error) {
			return verifyPostgres(ctx, pool, nodes, token, exp)
		},
		Evidence: map[string]any{"api": "INSERT per append, multi-row INSERT per batch (autocommit)",
			"stable_copies": 2, "storage_nodes": 3, "client_pool_connections": cfg.MaxConns,
			"durability": settings},
	}, nil
}

// postgresDurability refuses a primary whose commit does not wait for a local
// WAL flush and a flush on one of two connected synchronous standbys.
func postgresDurability(ctx context.Context, pool *pgxpool.Pool) (map[string]any, error) {
	want := map[string]string{"fsync": "on", "synchronous_commit": "on", "full_page_writes": "on",
		"synchronous_standby_names": "ANY 1 (node1, node2)"}
	got := map[string]any{}
	for name, value := range want {
		var actual string
		if err := pool.QueryRow(ctx, "SELECT current_setting($1)", name).Scan(&actual); err != nil {
			return nil, err
		}
		if actual != value {
			return nil, fmt.Errorf("Postgres %s is %q, expected %q", name, actual, value)
		}
		got[name] = actual
	}
	var standbys int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_replication
		WHERE state = 'streaming' AND sync_state = 'quorum' AND application_name IN ('node1', 'node2')`).
		Scan(&standbys); err != nil {
		return nil, err
	}
	if standbys != 2 {
		return nil, fmt.Errorf("Postgres has %d quorum standbys streaming, expected 2", standbys)
	}
	got["quorum_standbys_streaming"] = standbys
	return got, nil
}

// verifyPostgres replays each sampled stream from the primary and checks that
// a standby holds the same number of records for it.
func verifyPostgres(ctx context.Context, pool *pgxpool.Pool, nodes []string, token string, exp bench.Expect) (int, error) {
	standby, err := pgx.Connect(ctx, postgresDSN(nodes[1], token))
	if err != nil {
		return 0, err
	}
	defer standby.Close(ctx)
	g := workload.New(exp.Seed)
	count := 0
	for _, id := range sampledStreams(exp) {
		name := workload.Name(exp.Namespace, id)
		rows, err := pool.Query(ctx, "SELECT seq, payload FROM events WHERE stream = $1 ORDER BY seq", name)
		if err != nil {
			return count, err
		}
		seq := int64(0)
		for rows.Next() {
			var got int64
			var payload string
			if err := rows.Scan(&got, &payload); err != nil {
				rows.Close()
				return count, err
			}
			if got != seq || payload != string(g.Event(id, uint64(seq)).Payload) {
				rows.Close()
				return count, fmt.Errorf("readback mismatch for %s at sequence %d", name, seq)
			}
			seq++
			count++
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return count, err
		}
		if seq != int64(exp.Events(id)) {
			return count, fmt.Errorf("Postgres stream %s holds %d records, expected %d", name, seq, exp.Events(id))
		}
		var replica int64
		if err := standby.QueryRow(ctx, "SELECT count(*) FROM events WHERE stream = $1", name).Scan(&replica); err != nil {
			return count, err
		}
		if replica != seq {
			return count, fmt.Errorf("Postgres standby holds %d records of %s, primary %d", replica, name, seq)
		}
	}
	return count, nil
}
