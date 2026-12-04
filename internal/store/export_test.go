package store

import (
	"context"
	"fmt"

	"scheduler/internal/scheduling"
)

// TxSettings reads transaction_isolation and statement_timeout from inside a
// real InTx callback. store_test cannot name txStore, so the type assert has
// to live in this package. A different concrete type fails the test with the
// name InTx actually passed.
func TxSettings(ctx context.Context, s *Store) (isolation, timeout string, err error) {
	err = s.InTx(ctx, func(tx scheduling.Tx) error {
		ts, ok := tx.(*txStore)
		if !ok {
			return fmt.Errorf("InTx callback received %T, want *txStore", tx)
		}
		return ts.tx.QueryRow(ctx, `
			SELECT current_setting('transaction_isolation'), current_setting('statement_timeout')`,
		).Scan(&isolation, &timeout)
	})
	return isolation, timeout, err
}
