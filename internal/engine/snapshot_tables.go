package engine

import (
	"context"
	"database/sql"
	"errors"
	"sort"
	"strings"

	"xdts.io/mysql/internal/engine/row"
	"xdts.io/mysql/internal/engine/sqlvalue"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

type snapshotTable struct {
	allowKeyless bool
	pair         *runtimev1alpha1.PairConfig
	schema, name string
	metadata     tableMetadata
	keys         []string
	// estimatedRows is the server's approximate row count, for progress display.
	estimatedRows uint64
}

// readSnapshotTables lists the matched source tables. The real table names
// come from server metadata; user regular expressions never become SQL fragments.
func (e *Engine) readSnapshotTables(ctx context.Context, conn *sql.Conn) ([]snapshotTable, error) {
	rows, err := conn.QueryContext(ctx, "SELECT TABLE_SCHEMA,TABLE_NAME,ENGINE,TABLE_ROWS FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_TYPE='BASE TABLE' ORDER BY TABLE_SCHEMA,TABLE_NAME LIMIT 100001")
	if err != nil {
		return nil, errors.New("snapshot table enumeration failed")
	}
	tables := make([]snapshotTable, 0)
	matched := make(map[string]bool)
	scanned := 0
	for rows.Next() {
		scanned++
		if scanned > 100000 {
			rows.Close()
			return nil, errors.New("snapshot table enumeration exceeds scan limit")
		}
		var schema, name string
		var storage sql.NullString
		var estimated sql.NullInt64
		if rows.Scan(&schema, &name, &storage, &estimated) != nil {
			rows.Close()
			return nil, errors.New("snapshot table enumeration read failed")
		}
		if strings.HasPrefix(strings.ToLower(name), "xdts_") {
			continue
		}
		pair, selectErr := e.sourcePair(schema, name)
		if selectErr != nil {
			rows.Close()
			return nil, selectErr
		}
		if pair == nil {
			continue
		}
		if !metav1.ValidIdentifier(schema) || !metav1.ValidIdentifier(name) {
			rows.Close()
			return nil, permanentError("snapshot matched an unsupported table identifier")
		}
		if !storage.Valid || !strings.EqualFold(storage.String, "InnoDB") {
			rows.Close()
			return nil, permanentError("consistent snapshot requires InnoDB source tables")
		}
		if len(tables) >= 10000 {
			rows.Close()
			return nil, permanentError("snapshot matched table count exceeds limit")
		}
		// A default can match real tables while every one is overridden. It is
		// still a valid fallback and must not fail the unmatched-rule check.
		for _, candidate := range e.config.Pairs {
			if e.mappings[candidate.Pair.Id].MatchesSource(schema, name) {
				matched[candidate.Pair.Id] = true
			}
		}
		tables = append(tables, snapshotTable{allowKeyless: e.config.Pipeline.Parameters.FullColumnMatch, pair: pair, schema: schema, name: name, estimatedRows: uint64(max(estimated.Int64, 0))})
	}
	readErr := rows.Err()
	rows.Close()
	if readErr != nil {
		return nil, errors.New("snapshot table enumeration interrupted")
	}
	for _, pair := range e.config.Pairs {
		if !matched[pair.Pair.Id] {
			return nil, permanentError("snapshot media matches no source tables")
		}
	}
	// Metadata was enumerated in schema/table order. A stable sort keeps that
	// deterministic order within one pull weight, while dependencies load first.
	sort.SliceStable(tables, func(i, j int) bool {
		return tables[i].pair.Pair.PullWeight < tables[j].pair.Pair.PullWeight
	})
	for index := range tables {
		if err := tables[index].readMetadata(ctx, conn); err != nil {
			return nil, err
		}
	}
	return tables, nil
}

// readMetadata loads the columns and resolves the primary or configured key.
func (table *snapshotTable) readMetadata(ctx context.Context, conn *sql.Conn) error {
	meta, err := readTableDefinition(ctx, conn, table.schema, table.name)
	if err != nil {
		return err
	}
	table.metadata = meta
	table.keys = meta.definition.Keys()
	if len(table.pair.Pair.SourceTable.KeyColumns) > 0 {
		table.keys = append([]string(nil), table.pair.Pair.SourceTable.KeyColumns...)
	}
	if len(table.keys) == 0 && !table.allowKeyless {
		return permanentError("snapshot table requires primary key")
	}
	for _, key := range table.keys {
		if !row.ContainsColumn(meta.definition.Columns(), key) {
			return permanentError("snapshot configured key does not exist")
		}
	}
	return nil
}

// readTableDefinition reads the columns of a table from the server, in their order, with the type of each and
// whether it belongs to the primary key.
func readTableDefinition(ctx context.Context, conn sqlRowsQuerier, schema, name string) (tableMetadata, error) {
	columns, err := conn.QueryContext(ctx, "SELECT COLUMN_NAME,COLUMN_KEY,DATA_TYPE,COLUMN_TYPE FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA=? AND TABLE_NAME=? ORDER BY ORDINAL_POSITION", schema, name)
	if err != nil {
		return tableMetadata{}, errors.New("snapshot table metadata unavailable")
	}
	meta := tableMetadata{definition: sqlvalue.NewTable(nil)}
	for columns.Next() {
		var column, key, dataType, definition string
		if columns.Scan(&column, &key, &dataType, &definition) != nil {
			columns.Close()
			return tableMetadata{}, errors.New("snapshot column metadata read failed")
		}
		if err = meta.definition.AddColumn(column, key, dataType, definition); err != nil {
			columns.Close()
			return tableMetadata{}, err
		}
	}
	readErr := columns.Err()
	columns.Close()
	if readErr != nil || len(meta.definition.Columns()) == 0 {
		return tableMetadata{}, errors.New("snapshot column metadata incomplete")
	}
	return meta, nil
}
