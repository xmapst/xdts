package engine

import (
	"context"
	"database/sql"
	"slices"
	"strings"

	"xdts.io/mysql/internal/engine/sqlvalue"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	valuev1alpha1 "xdts.io/mysql/proto/value/v1alpha1"
)

// verifyRangeEligible restricts the two-phase read to a physical, single integer
// primary key that is also the (unmodified) verification identity.
func verifyRangeEligible(ctx context.Context, conn *sql.Conn, schema, name, key string, meta tableMetadata, shape verifyShape, stored []string, filter verifyFilter, script bool) (bool, error) {
	if filter == nil || script || len(shape.keys) != 1 || shape.keys[0] < 0 || shape.keys[0] >= len(stored) ||
		!strings.EqualFold(stored[shape.keys[0]], key) || len(meta.definition.Keys()) != 1 || !strings.EqualFold(meta.definition.Keys()[0], key) ||
		!verifyIntegerKey(meta.definition.DataType(key)) || !verifySparseFilter(filter) {
		return false, nil
	}
	return verifyRangeInnoDB(ctx, conn, schema, name)
}

func verifyRangeInnoDB(ctx context.Context, conn interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, schema, name string) (bool, error) {
	var engine string
	err := conn.QueryRowContext(ctx, "SELECT ENGINE FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND TABLE_TYPE='BASE TABLE'", schema, name).Scan(&engine)
	if err == sql.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, newDatabaseOperationError("check table lookup failed", err)
	}
	return strings.EqualFold(engine, "InnoDB"), nil
}

func verifyIntegerKey(kind string) bool {
	switch strings.ToLower(kind) {
	case "tinyint", "smallint", "mediumint", "int", "integer", "bigint":
		return true
	}
	return false
}

func verifySparseFilter(filter verifyFilter) bool {
	count := 0
	for _, selected := range filter {
		if selected {
			count++
		}
	}
	return len(filter) >= 16 && count > 0 && count*4 <= len(filter)
}

// digestVerifyRange reads bounded PK pages before requesting selected payloads.
// Each endpoint owns a separate consistent read-only snapshot; no cross-endpoint
// transaction is implied. A zero-match scan still checks every key and the row cap.
func digestVerifyRange(ctx context.Context, conn *sql.Conn, schema, name, key, query string, meta tableMetadata, shape verifyShape, limit uint64, filter verifyFilter, visit func(names []string, raw []any) error) error {
	qualified, err := qualifiedTableName(schema, name)
	if err != nil {
		return unsupported("the name of the table is not a supported identifier")
	}
	column, err := sqlvalue.QuoteColumn(key)
	if err != nil {
		return unsupported("unsupported verification key column")
	}
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return newDatabaseOperationError("check snapshot start failed", err)
	}
	defer tx.Rollback()
	if err = lockVerifyRange(ctx, tx, schema, name, qualified, column, meta); err != nil {
		return err
	}
	state := &verifyReadState{}
	keyShape := verifyShape{columns: []string{key}, families: []string{shape.families[shape.keys[0]]}, keys: []int{0}}
	hasher := newVerifyHasher(keyShape)
	// Keyset pagination bounds memory even if all keys hash to one bucket.
	// Each endpoint walks its own index, including target-only keys. InnoDB
	// may still touch clustered pages; the saving is in payload transfer.
	const pageSize, batchSize = 8192, 256
	var last any
	var seen uint64
	for {
		keys := "SELECT " + column + " FROM " + qualified
		var cursor []any
		if last != nil {
			keys += " WHERE " + column + " > ?"
			cursor = []any{last}
		}
		keys += " ORDER BY " + column
		var selected []any
		var page uint64
		// readVerifyRows adds one for its overflow check. Cap the SQL page
		// independently, retaining the extra row check on the last page.
		if limit-seen >= pageSize {
			keys = "SELECT " + column + " FROM (" + keys + " LIMIT 8192) AS key_page ORDER BY " + column
		}
		err = readVerifyRows(ctx, tx, keys, limit-seen, state, func(_ []string, raw []any) error {
			var value valuev1alpha1.SQLValue
			switch v := raw[0].(type) {
			case int64:
				value.Value = &valuev1alpha1.SQLValue_SignedValue{SignedValue: v}
				last = v
			case uint64:
				value.Value = &valuev1alpha1.SQLValue_UnsignedValue{UnsignedValue: v}
				last = v
			case []byte:
				last = string(v)
				value.Value = &valuev1alpha1.SQLValue_DecimalValue{DecimalValue: string(v)}
			case string:
				last = v
				value.Value = &valuev1alpha1.SQLValue_DecimalValue{DecimalValue: v}
			default:
				return unsupported("a key of the table cannot be decoded")
			}
			page++
			if _, ok := hasher.selectedImage([]*valuev1alpha1.SQLValue{&value}, false, filter); ok {
				selected = append(selected, last)
			}
			return nil
		}, cursor...)
		if err != nil {
			return err
		}
		seen += page
		for start := 0; start < len(selected); start += batchSize {
			args := selected[start:min(start+batchSize, len(selected))]
			batch := query + " WHERE " + column + " IN (" + strings.Repeat("?,", len(args)-1) + "?) ORDER BY " + column
			found := 0
			err = readVerifyRows(ctx, tx, batch, uint64(len(args)), state, func(names []string, raw []any) error {
				found++
				return visit(names, raw)
			}, args...)
			if err != nil {
				return err
			}
			if found != len(args) {
				return &verifyLimitError{reason: "selected keys changed during verification"}
			}
		}
		if page < pageSize {
			break
		}
	}
	if err = tx.Commit(); err != nil {
		return newDatabaseOperationError("check snapshot commit failed", err)
	}
	return nil
}

// Open the table in the transaction to hold its metadata lock across all key
// and payload reads. Check the current engine and definition after taking the
// lock, as DDL may have run since the verification shape was prepared.
func lockVerifyRange(ctx context.Context, tx *sql.Tx, schema, name, qualified, column string, meta tableMetadata) error {
	rows, err := tx.QueryContext(ctx, "SELECT "+column+" FROM "+qualified+" LIMIT 0")
	if err != nil {
		return newDatabaseOperationError("check table metadata lock failed", err)
	}
	if err = rows.Close(); err != nil {
		return newDatabaseOperationError("check table metadata lock failed", err)
	}
	innodb, err := verifyRangeInnoDB(ctx, tx, schema, name)
	if err != nil {
		return err
	}
	changed := &verifyProblem{status: runtimev1alpha1.VerifyIncomplete, reason: "the table definition changed before the verification snapshot"}
	if !innodb {
		return changed
	}
	current, err := readTableDefinition(ctx, tx, schema, name)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return &verifyProblem{status: runtimev1alpha1.VerifyFailed, reason: "the definition of the table could not be read"}
	}
	if !slices.Equal(meta.definition.Keys(), current.definition.Keys()) || !slices.EqualFunc(meta.definition.Columns(), current.definition.Columns(), func(before, after string) bool {
		return before == after && meta.definition.Signature(before) == current.definition.Signature(after)
	}) {
		return changed
	}
	return nil
}
