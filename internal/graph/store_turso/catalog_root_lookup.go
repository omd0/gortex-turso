package store_turso

import (
	"context"
	"database/sql"

	"github.com/zzet/gortex/internal/pathkey"
)

const checkoutRootIndexesSQL = `
CREATE INDEX IF NOT EXISTS checkouts_by_root_exact
    ON checkouts(root_path);
`

func createCheckoutRootIndexes(tx *sql.Tx) error {
	_, err := tx.Exec(checkoutRootIndexesSQL)
	return err
}

// CheckoutsByRootPaths returns only checkouts whose lexical root matches one
// of roots under the host's path identity rules.
func (c *Catalog) CheckoutsByRootPaths(ctx context.Context, roots []string) ([]Checkout, error) {
	if len(roots) == 0 {
		return nil, nil
	}
	want := make(map[string]struct{}, len(roots))
	for _, root := range roots {
		want[pathkey.IdentityKeyForCase(root, pathkey.CaseInsensitivePaths)] = struct{}{}
	}
	rows, err := c.store.db.QueryContext(ctx, `SELECT checkout_id, `+checkoutColumns+`
FROM checkouts
ORDER BY family_id, admin_name, incarnation`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Checkout
	for rows.Next() {
		var checkout Checkout
		if err := scanCheckout(func(dest ...any) error {
			return rows.Scan(append([]any{&checkout.CheckoutID}, dest...)...)
		}, &checkout); err != nil {
			return nil, err
		}
		if _, ok := want[pathkey.IdentityKeyForCase(checkout.RootPath, pathkey.CaseInsensitivePaths)]; ok {
			out = append(out, checkout)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}
