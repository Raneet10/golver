package postgres

import (
	"context"
	_ "embed"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/raneet/golver/internal/repository"
)

//go:embed migrations/001_initial.sql
var migration001 string

//go:embed migrations/002_fill_tx_hash.sql
var migration002 string

//go:embed migrations/003_settlement_tx_hash.sql
var migration003 string

// Repository is a PostgreSQL-backed implementation of repository.OrderRepository.
type Repository struct {
	db *pgxpool.Pool
}

// New opens a pgxpool connection, pings the server, and runs schema migrations.
func New(ctx context.Context, connStr string) (*Repository, error) {
	pool, err := pgxpool.New(ctx, connStr)
	if err != nil {
		return nil, fmt.Errorf("pgxpool.New: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		return nil, fmt.Errorf("ping: %w", err)
	}
	r := &Repository{db: pool}
	if err := r.migrate(ctx); err != nil {
		return nil, fmt.Errorf("migrate: %w", err)
	}
	return r, nil
}

func (r *Repository) migrate(ctx context.Context) error {
	for _, m := range []string{migration001, migration002, migration003} {
		if _, err := r.db.Exec(ctx, m); err != nil {
			return err
		}
	}
	return nil
}

// Upsert inserts an order or updates its status and raw payload on conflict.
func (r *Repository) Upsert(ctx context.Context, o repository.Order) error {
	_, err := r.db.Exec(ctx, `
		INSERT INTO orders (
			order_id, origin_chain_id, dest_chain_id, user_address,
			fill_deadline, status, raw_order
		) VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (order_id) DO UPDATE SET
			status     = EXCLUDED.status,
			raw_order  = EXCLUDED.raw_order,
			updated_at = now()
	`,
		o.OrderID, o.OriginChainID, o.DestChainID, o.UserAddress,
		o.FillDeadline, o.Status, o.RawOrder,
	)
	return err
}

// GetByID fetches a single order by its order ID.
func (r *Repository) GetByID(ctx context.Context, id string) (repository.Order, error) {
	row := r.db.QueryRow(ctx, `
		SELECT order_id, origin_chain_id, dest_chain_id, user_address,
		       fill_deadline, status, raw_order, winning_solver_id, fill_tx_hash,
		       settlement_tx_hash, created_at, updated_at
		FROM orders WHERE order_id = $1
	`, id)

	var o repository.Order
	err := row.Scan(
		&o.OrderID, &o.OriginChainID, &o.DestChainID, &o.UserAddress,
		&o.FillDeadline, &o.Status, &o.RawOrder, &o.WinningSolverID, &o.FillTxHash,
		&o.SettlementTxHash, &o.CreatedAt, &o.UpdatedAt,
	)
	if err != nil {
		return repository.Order{}, fmt.Errorf("scan: %w", err)
	}
	return o, nil
}

// GetByStatus returns all orders currently in the given status.
func (r *Repository) GetByStatus(ctx context.Context, status repository.OrderStatus) ([]repository.Order, error) {
	rows, err := r.db.Query(ctx, `
		SELECT order_id, origin_chain_id, dest_chain_id, user_address,
		       fill_deadline, status, raw_order, winning_solver_id, fill_tx_hash,
		       settlement_tx_hash, created_at, updated_at
		FROM orders WHERE status = $1
	`, status)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var orders []repository.Order
	for rows.Next() {
		var o repository.Order
		if err := rows.Scan(
			&o.OrderID, &o.OriginChainID, &o.DestChainID, &o.UserAddress,
			&o.FillDeadline, &o.Status, &o.RawOrder, &o.WinningSolverID, &o.FillTxHash,
			&o.SettlementTxHash, &o.CreatedAt, &o.UpdatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan: %w", err)
		}
		orders = append(orders, o)
	}
	return orders, rows.Err()
}

// UpdateStatus transitions an order from `from` to `to`.
// Returns ErrCASFailed if the order is not currently in the `from` state.
func (r *Repository) UpdateStatus(ctx context.Context, id string, from, to repository.OrderStatus) error {
	tag, err := r.db.Exec(ctx, `
		UPDATE orders SET status = $1, updated_at = now()
		WHERE order_id = $2 AND status = $3
	`, to, id, from)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("order %s: %w", id, repository.ErrCASFailed)
	}
	return nil
}

// UpdateAuctionWinner atomically transitions the order to AUCTION_WON and
// records the winning solver. CAS on status = 'DECODED' prevents two Auction
// Service instances from electing different winners for the same order.
func (r *Repository) UpdateAuctionWinner(ctx context.Context, orderID, solverAddress string) error {
	tag, err := r.db.Exec(ctx, `
		UPDATE orders
		SET status = 'AUCTION_WON', winning_solver_id = $1, updated_at = now()
		WHERE order_id = $2 AND status = 'DECODED'
	`, solverAddress, orderID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("order %s: %w", orderID, repository.ErrCASFailed)
	}
	return nil
}

// UpdateFilled atomically transitions to FILLED and stores the on-chain fill
// transaction hash. Returns ErrCASFailed if the order is not in FILLING state.
func (r *Repository) UpdateFilled(ctx context.Context, orderID, txHash string) error {
	tag, err := r.db.Exec(ctx, `
		UPDATE orders
		SET status = 'FILLED', fill_tx_hash = $1, updated_at = now()
		WHERE order_id = $2 AND status = 'FILLING'
	`, txHash, orderID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("order %s: %w", orderID, repository.ErrCASFailed)
	}
	return nil
}

// Close closes the underlying connection pool.
func (r *Repository) Close() {
	r.db.Close()
}

// UpdateSettled atomically transitions to SETTLED and stores the on-chain settlement
// transaction hash. Returns ErrCASFailed if the order is not in SETTLING state.
func (r *Repository) UpdateSettled(ctx context.Context, orderID, txHash string) error {
	tag, err := r.db.Exec(ctx, `
		UPDATE orders
		SET status = 'SETTLED', settlement_tx_hash = $1, updated_at = now()
		WHERE order_id = $2 AND status = 'SETTLING'
	`, txHash, orderID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("order %s: %w", orderID, repository.ErrCASFailed)
	}
	return nil
}

var _ repository.OrderRepository = (*Repository)(nil)
