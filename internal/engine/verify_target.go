package engine

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"sort"
	"strconv"
	"strings"

	"xdts.io/mysql/internal/iproto"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	valuev1alpha1 "xdts.io/mysql/proto/value/v1alpha1"
)

// The target side of a consistency check. The node that loads reads each target table that the source side
// digested, makes the digest the same way, and says which buckets differ from the source's.

// verifyTarget returns the one target database that every pair of the pipeline loads into.
func (e *Engine) verifyTarget() (*corev1alpha1.DataSource, error) {
	if len(e.config.Pairs) == 0 {
		return nil, permanentError("pipeline has no pairs")
	}
	target := iproto.CloneMessage(e.config.Pairs[0].Target)
	for _, pair := range e.config.Pairs {
		if pair.Target.Id != target.Id {
			return nil, permanentError("a consistency check requires one target database")
		}
	}
	return target, nil
}

// verifyTargetConn opens the connection that a stage of the target side reads with.
func (e *Engine) verifyTargetConn(ctx context.Context) (*sql.Conn, error) {
	target, err := e.verifyTarget()
	if err != nil {
		return nil, err
	}
	db, err := e.databases.Open(target)
	if err != nil {
		return nil, err
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, newDatabaseOperationError("check connection unavailable", err)
	}
	if err = verifySession(ctx, conn); err != nil {
		conn.Close()
		return nil, err
	}
	return conn, nil
}

// verifyTargetTable is a target table that is ready to be read, with the columns as the table names them.
type verifyTargetTable struct {
	schema, name string
	meta         tableMetadata
	query        string
	stored       []string
	shape        verifyShape
}

// prepareVerifyTarget reads the definition of a target table and checks that it has the columns that the source side
// compared, of the same families. The shape of the table is the one the source side made for it, with the names that
// the target table gives the columns.
func (e *Engine) prepareVerifyTarget(ctx context.Context, conn *sql.Conn, asked *runtimev1alpha1.VerifyUnit) (*verifyTargetTable, *verifyProblem, error) {
	if len(asked.Columns) == 0 || len(asked.Columns) != len(asked.Families) {
		return nil, nil, permanentError("a table of a check names no columns to compare")
	}
	var tables int
	if err := conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND TABLE_TYPE='BASE TABLE'", asked.Schema, asked.Table).Scan(&tables); err != nil {
		return nil, nil, newDatabaseOperationError("check target table lookup failed", err)
	}
	if tables == 0 {
		return nil, &verifyProblem{status: runtimev1alpha1.VerifyFailed, reason: "the target has no such table"}, nil
	}
	meta, err := readTableDefinition(ctx, conn, asked.Schema, asked.Table)
	if err != nil {
		if ctx.Err() != nil {
			return nil, nil, ctx.Err()
		}
		return nil, &verifyProblem{status: runtimev1alpha1.VerifyFailed, reason: "the definition of the target table could not be read"}, nil
	}
	named := make(map[string]string)
	for _, column := range meta.definition.Columns() {
		named[strings.ToLower(column)] = column
	}
	table := &verifyTargetTable{schema: asked.Schema, name: asked.Table, meta: meta, shape: verifyShape{columns: slices.Clone(asked.Columns), families: slices.Clone(asked.Families)}}
	for index, column := range asked.Columns {
		stored, exists := named[strings.ToLower(column)]
		if !exists {
			return nil, unsupported("the target table has no column " + column), nil
		}
		if family := verifyFamily(meta.definition.DataType(stored)); family != asked.Families[index] {
			return nil, unsupported("column " + column + " holds " + verifyFamilyName(asked.Families[index]) + " at the source and " + verifyFamilyName(family) + " at the target"), nil
		}
		table.stored = append(table.stored, stored)
	}
	for _, key := range asked.KeyColumns {
		table.shape.keys = append(table.shape.keys, slices.IndexFunc(asked.Columns, func(column string) bool { return strings.EqualFold(column, key) }))
	}
	projection, err := meta.definition.Projection(table.stored)
	if err != nil {
		return nil, unsupported("a column of the target table cannot be selected"), nil
	}
	qualified, err := qualifiedTableName(asked.Schema, asked.Table)
	if err != nil {
		return nil, unsupported("the name of the target table is not a supported identifier"), nil
	}
	table.query = "SELECT " + projection + " FROM " + qualified
	return table, nil, nil
}

// digestTargetTable reads the rows of a target table, up to limit, and hands the image of each to visit.
func (e *Engine) digestTargetTable(ctx context.Context, conn *sql.Conn, table *verifyTargetTable, limit uint64, filter verifyFilter, visit func(verifyImage)) error {
	hasher := newVerifyHasher(table.shape)
	values := make([]*valuev1alpha1.SQLValue, len(table.stored))
	visitRow := func(names []string, raw []any) error {
		row, err := table.meta.definition.DecodeSQLRow(names, raw)
		if err != nil {
			return unsupported("a row of the target table cannot be decoded")
		}
		for index, column := range table.stored {
			values[index] = row[column]
		}
		if image, ok := hasher.selectedImage(values, filter != nil, filter); ok {
			visit(image)
		}
		return nil
	}
	if len(table.shape.keys) == 1 && table.shape.keys[0] >= 0 && table.shape.keys[0] < len(table.stored) {
		key := table.stored[table.shape.keys[0]]
		eligible, err := verifyRangeEligible(ctx, conn, table.schema, table.name, key, table.meta, table.shape, table.stored, filter, false)
		if err != nil {
			return err
		}
		if eligible {
			return digestVerifyRange(ctx, conn, table.schema, table.name, key, table.query, table.meta, table.shape, limit, filter, visitRow)
		}
	}
	return readVerifyTable(ctx, conn, table.query, limit, visitRow)
}

// VerifyCompare digests each target table that the request carries, as the source side digested its source
// tables, and names the buckets in which the two differ, with a fingerprint of those differences. A table that has
// no such columns, or columns of other kinds, is reported as unsupported, with the column.
func (e *Engine) VerifyCompare(ctx context.Context, request *runtimev1alpha1.VerifyRequest) (*runtimev1alpha1.VerifyResult, error) {
	conn, err := e.verifyTargetConn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	result := &runtimev1alpha1.VerifyResult{Stage: runtimev1alpha1.VerifyCompare, Done: true}
	for _, asked := range request.Units {
		unit := &runtimev1alpha1.VerifyUnit{Schema: asked.Schema, Table: asked.Table, SourceTables: asked.SourceTables}
		result.Units = append(result.Units, unit)
		table, problem, err := e.prepareVerifyTarget(ctx, conn, asked)
		if err != nil {
			return nil, err
		}
		if problem == nil {
			digest := &verifyDigest{}
			err = e.digestTargetTable(ctx, conn, table, verifyTargetLimit(asked.SourceRows), nil, func(image verifyImage) { digest.add(image.bucket, image.rowHash) })
			switch {
			case err == nil:
				unit.TargetRows = digest.rows
				unit.Different, unit.Fingerprint, err = differingBuckets(asked.Digest, digest.encode(asked.Buckets), asked.Buckets)
				if err != nil {
					return nil, permanentFailure(err)
				}
			case verifyProblemOf(err) != nil:
				problem = verifyProblemOf(err)
				if limit, ok := errors.AsType[*verifyLimitError](err); ok && strings.HasPrefix(limit.reason, "the table holds more than") {
					problem = &verifyProblem{status: runtimev1alpha1.VerifyIncomplete, reason: "the target table holds far more rows than the source table does, which holds " + strconv.FormatUint(asked.SourceRows, 10)}
				}
			default:
				return nil, err
			}
		}
		if problem != nil {
			unit.Status, unit.Reason = problem.status, problem.reason
		}
	}
	return result, nil
}

// VerifyClassify reads the rows of each target table that lie in the buckets that differ and sets them against the
// rows of the source that the request carries for those buckets. It says how many rows only the source has, how
// many only the target has and how many both have with different content, and names the keys of the first of each.
func (e *Engine) VerifyClassify(ctx context.Context, request *runtimev1alpha1.VerifyRequest) (*runtimev1alpha1.VerifyResult, error) {
	conn, err := e.verifyTargetConn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	samples := int(request.SampleLimit)
	if samples == 0 {
		samples = 10
	}
	result := &runtimev1alpha1.VerifyResult{Stage: runtimev1alpha1.VerifyClassify, Done: true}
	for _, asked := range request.Units {
		unit := &runtimev1alpha1.VerifyUnit{Schema: asked.Schema, Table: asked.Table, SourceTables: asked.SourceTables, Partial: asked.Partial}
		result.Units = append(result.Units, unit)
		table, problem, err := e.prepareVerifyTarget(ctx, conn, asked)
		if err != nil {
			return nil, err
		}
		if problem == nil {
			var lines []*runtimev1alpha1.VerifyRow
			wanted := detailBuckets(asked.Buckets, asked.Different)
			err = e.digestTargetTable(ctx, conn, table, verifyTargetLimit(asked.SourceRows), wanted, func(image verifyImage) {
				if len(lines) >= 4*runtimev1alpha1.MaxVerifyLines {
					unit.Partial = true
					return
				}
				lines = append(lines, &runtimev1alpha1.VerifyRow{KeyHash: image.keyHash, RowHash: image.rowHash, Key: image.key})
			})
			if err != nil {
				if problem = verifyProblemOf(err); problem == nil {
					return nil, err
				}
			} else {
				classified := classifyVerifyRows(asked.Lines, lines, samples)
				unit.SourceOnly, unit.TargetOnly, unit.Changed = classified.sourceOnly, classified.targetOnly, classified.changed
				unit.SourceOnlyKeys, unit.TargetOnlyKeys, unit.ChangedKeys = classified.sourceOnlyKeys, classified.targetOnlyKeys, classified.changedKeys
			}
		}
		if problem != nil {
			unit.Status, unit.Reason = problem.status, problem.reason
		}
	}
	return result, nil
}

// verifyClassification groups row differences by their presence and content on each
// endpoint.
type verifyClassification struct {
	sourceOnly, targetOnly, changed             uint64
	sourceOnlyKeys, targetOnlyKeys, changedKeys []*runtimev1alpha1.KeyTuple
}

// classifyVerifyRows sets the rows of the source against the rows of the target, which both lie in the same buckets.
// Rows with one key are paired: the rows that both sides have with the same content cancel, and of the rest
// as many as both sides have left are the same key with different content, the others are only at one side. A
// table without a key has the hash of the row for its key, so its rows never pair up as changed. Keys are named
// for the first limit rows of each kind, in the order of the hash of the key.
func classifyVerifyRows(source, target []*runtimev1alpha1.VerifyRow, limit int) verifyClassification {
	bySource := make(map[uint64][]*runtimev1alpha1.VerifyRow)
	byTarget := make(map[uint64][]*runtimev1alpha1.VerifyRow)
	hashes := make(map[uint64]bool)
	for _, row := range source {
		bySource[row.KeyHash] = append(bySource[row.KeyHash], row)
		hashes[row.KeyHash] = true
	}
	for _, row := range target {
		byTarget[row.KeyHash] = append(byTarget[row.KeyHash], row)
		hashes[row.KeyHash] = true
	}
	ordered := make([]uint64, 0, len(hashes))
	for hash := range hashes {
		ordered = append(ordered, hash)
	}
	slices.Sort(ordered)
	var result verifyClassification
	name := func(into *[]*runtimev1alpha1.KeyTuple, row *runtimev1alpha1.VerifyRow) {
		if len(row.Key) != 0 && len(*into) < limit {
			*into = append(*into, &runtimev1alpha1.KeyTuple{Values: slices.Clone(row.Key)})
		}
	}
	for _, hash := range ordered {
		left, right := slices.Clone(bySource[hash]), slices.Clone(byTarget[hash])
		sort.SliceStable(left, func(i, j int) bool { return left[i].RowHash < left[j].RowHash })
		sort.SliceStable(right, func(i, j int) bool { return right[i].RowHash < right[j].RowHash })
		// Rows with the same content on both sides cancel.
		var onlyLeft, onlyRight []*runtimev1alpha1.VerifyRow
		for len(left) > 0 && len(right) > 0 {
			switch {
			case left[0].RowHash == right[0].RowHash:
				left, right = left[1:], right[1:]
			case left[0].RowHash < right[0].RowHash:
				onlyLeft, left = append(onlyLeft, left[0]), left[1:]
			default:
				onlyRight, right = append(onlyRight, right[0]), right[1:]
			}
		}
		onlyLeft, onlyRight = append(onlyLeft, left...), append(onlyRight, right...)
		paired := min(len(onlyLeft), len(onlyRight))
		for _, row := range onlyLeft[:paired] {
			result.changed++
			name(&result.changedKeys, row)
		}
		for _, row := range onlyLeft[paired:] {
			result.sourceOnly++
			name(&result.sourceOnlyKeys, row)
		}
		for _, row := range onlyRight[paired:] {
			result.targetOnly++
			name(&result.targetOnlyKeys, row)
		}
	}
	return result
}

// verifyTargetLimit bounds target reads to the source count plus the greater of 10 percent
// or 1,000 rows.
func verifyTargetLimit(sourceRows uint64) uint64 { return sourceRows + max(sourceRows/10, 1000) }

// verifyFamilyName words a value family for a reason.
func verifyFamilyName(family string) string {
	switch family {
	case runtimev1alpha1.VerifyFamilyNumber:
		return "a number"
	case runtimev1alpha1.VerifyFamilyFloat:
		return "a floating point number"
	case runtimev1alpha1.VerifyFamilyTime:
		return "a date or time"
	case runtimev1alpha1.VerifyFamilyBinary:
		return "binary data"
	}
	return "text"
}
