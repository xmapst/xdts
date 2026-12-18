package engine

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"sort"
	"strings"
	"time"

	"xdts.io/mysql/internal/engine/row"
	"xdts.io/mysql/internal/iproto"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	valuev1alpha1 "xdts.io/mysql/proto/value/v1alpha1"
)

// The source side of a consistency check. A check covers the target tables that a pipeline fills. For each of
// them the node that selects reads the source tables that land in it, applies to every row what the pipeline
// applies before the row reaches the target, the script and the mapping of its columns, and sums the rows up in a
// digest. The node that loads does the same with the target table, see verify_target.go, and the two digests are
// compared.

// verifyProblem is why a table cannot be judged: it is not one that a check can take, or it is too large, or it
// could not be read. It is what a unit reports as its status and reason, and is not a failure of the stage.
type verifyProblem struct{ status, reason string }

// Error describes the source verification problem.
func (p *verifyProblem) Error() string { return p.reason }

// verifyCandidate is a source table that the pipeline synchronizes, with the target table it lands in.
type verifyCandidate struct {
	schema, name              string
	estimated                 uint64
	pair                      *runtimev1alpha1.PairConfig
	targetSchema, targetTable string
	// problem is why the mapping cannot give the table a target.
	problem *verifyProblem
}

// verifyPlan is a target table of a check with the source tables that land in it.
type verifyPlan struct {
	schema, table string
	sources       []*verifyCandidate
}

func (p *verifyPlan) name() string { return p.schema + "." + p.table }

// estimatedRows sums source table row estimates from the server.
func (p *verifyPlan) estimatedRows() uint64 {
	var rows uint64
	for _, source := range p.sources {
		rows += source.estimated
	}
	return rows
}

func (p *verifyPlan) sourceNames() []string {
	names := make([]string, 0, len(p.sources))
	for _, source := range p.sources {
		names = append(names, source.schema+"."+source.name)
	}
	sort.Strings(names)
	return names
}

// verifySource returns the one source database that every pair of the pipeline reads from.
func (e *Engine) verifySource() (*corev1alpha1.DataSource, error) {
	if len(e.config.Pairs) == 0 {
		return nil, permanentError("pipeline has no pairs")
	}
	source := iproto.CloneMessage(e.config.Pairs[0].Source)
	for _, pair := range e.config.Pairs {
		if pair.Source.Id != source.Id {
			return nil, permanentError("a consistency check requires one source database")
		}
	}
	return source, nil
}

// verifyConn opens the connection that a stage of the source side reads with.
func (e *Engine) verifyConn(ctx context.Context) (*sql.Conn, error) {
	source, err := e.verifySource()
	if err != nil {
		return nil, err
	}
	db, err := e.databases.Open(source)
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

// VerifyScan digests the source tables of the next slice of the target tables that the check covers: those that
// match the request, after its cursor, as many as it allows. It reads only what the source says of its tables
// and the rows that it digests, and writes nothing to the source. Which tables there are is decided at the
// time, by the rules of the pipeline, so a table that the pipeline has begun to synchronize is covered by the
// next check, and one that was dropped no longer is.
func (e *Engine) VerifyScan(ctx context.Context, request *runtimev1alpha1.VerifyRequest) (*runtimev1alpha1.VerifyResult, error) {
	conn, err := e.verifyConn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	plans, err := e.verifyPlans(ctx, conn, request.Include, request.Exclude)
	if err != nil {
		return nil, err
	}
	result := &runtimev1alpha1.VerifyResult{Stage: runtimev1alpha1.VerifyScan, Done: true}
	bytes := uint32(0)
	for _, plan := range plans {
		if plan.name() <= request.Cursor {
			continue
		}
		if len(result.Units) >= int(request.MaxUnits) {
			result.Done = false
			break
		}
		if len(result.Units) > 0 && bytes+uint32(verifyBuckets(plan.estimatedRows())*runtimev1alpha1.VerifyBucketBytes) > request.MaxBytes {
			// This table is not likely to fit the slice any more, and the next slice starts with it.
			result.Done = false
			break
		}
		unit, err := e.scanVerifyPlan(ctx, conn, plan, request.MaxRows)
		if err != nil {
			return nil, err
		}
		bytes += uint32(len(unit.Digest))
		result.Units = append(result.Units, unit)
		result.Cursor = plan.name()
	}
	if result.Done {
		result.Cursor = ""
	}
	return result, nil
}

// verifyPlans lists the target tables that the pipeline fills from the source, in the order of their names, each
// with its source tables. The real table names come from the server's metadata, and no user pattern becomes
// part of a statement.
func (e *Engine) verifyPlans(ctx context.Context, conn *sql.Conn, include, exclude []string) ([]*verifyPlan, error) {
	rows, err := conn.QueryContext(ctx, "SELECT TABLE_SCHEMA,TABLE_NAME,TABLE_ROWS FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_TYPE='BASE TABLE' ORDER BY TABLE_SCHEMA,TABLE_NAME LIMIT 100001")
	if err != nil {
		return nil, newDatabaseOperationError("check table enumeration failed", err)
	}
	defer rows.Close()
	plans := make(map[string]*verifyPlan)
	scanned := 0
	for rows.Next() {
		scanned++
		if scanned > 100000 {
			return nil, permanentError("check table enumeration exceeds scan limit")
		}
		var schema, name string
		var estimated sql.NullInt64
		if err = rows.Scan(&schema, &name, &estimated); err != nil {
			return nil, newDatabaseOperationError("check table enumeration read failed", err)
		}
		if strings.HasPrefix(strings.ToLower(name), "xdts_") {
			continue
		}
		pair, err := e.sourcePair(schema, name)
		if err != nil {
			return nil, err
		}
		if pair == nil {
			continue
		}
		candidate := &verifyCandidate{schema: schema, name: name, estimated: uint64(max(estimated.Int64, 0)), pair: pair}
		candidate.targetSchema, candidate.targetTable, err = e.mappings[pair.Pair.Id].MapNames(schema, name)
		if err != nil {
			candidate.problem = unsupported("the mapping gives the table no target: " + err.Error())
			candidate.targetSchema, candidate.targetTable = schema, name
		}
		target := candidate.targetSchema + "." + candidate.targetTable
		if !verifyWanted(target, include, exclude) {
			continue
		}
		plan := plans[target]
		if plan == nil {
			plan = &verifyPlan{schema: candidate.targetSchema, table: candidate.targetTable}
			plans[target] = plan
		}
		plan.sources = append(plan.sources, candidate)
	}
	if err = rows.Err(); err != nil {
		return nil, newDatabaseOperationError("check table enumeration interrupted", err)
	}
	ordered := make([]*verifyPlan, 0, len(plans))
	for _, plan := range plans {
		ordered = append(ordered, plan)
	}
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].name() < ordered[j].name() })
	return ordered, nil
}

// verifySourceTable is a source table that is ready to be read: how its rows are read and compared.
type verifySourceTable struct {
	candidate *verifyCandidate
	meta      tableMetadata
	// query selects every column of the table. A row is read whole, because the script may use any column.
	query string
	// sourceColumns are the columns that are compared, as the source names them, and shape has their target names.
	sourceColumns []string
	shape         verifyShape
	// keys are the key columns under their target names; none when the table has no key.
	keys []string
	// repair is why the rows of the table cannot be corrected by their keys, or empty if they can.
	repair string
}

// scanVerifyPlan digests one target table. The result is the unit that the check carries on with, or a unit that says
// why the table cannot be judged.
func (e *Engine) scanVerifyPlan(ctx context.Context, conn *sql.Conn, plan *verifyPlan, maxRows uint64) (*runtimev1alpha1.VerifyUnit, error) {
	unit := &runtimev1alpha1.VerifyUnit{Schema: plan.schema, Table: plan.table, SourceTables: plan.sourceNames()}
	tables, problem, err := e.prepareVerifyPlan(ctx, conn, plan)
	if err != nil {
		return nil, err
	}
	if problem != nil {
		unit.Status, unit.Reason = problem.status, problem.reason
		return unit, nil
	}
	if plan.estimatedRows() > 4*maxRows {
		unit.Status, unit.Reason = runtimev1alpha1.VerifyIncomplete, "the server estimates more rows than a check reads"
		return unit, nil
	}
	digest := &verifyDigest{}
	for _, table := range tables {
		remaining := maxRows - min(digest.rows, maxRows)
		if err = e.digestSourceTable(ctx, conn, table, remaining, nil, func(image verifyImage) { digest.add(image.bucket, image.rowHash) }); err != nil {
			if problem = verifyProblemOf(err); problem == nil {
				return nil, err
			}
			unit.Status, unit.Reason = problem.status, problem.reason
			return unit, nil
		}
	}
	first := tables[0]
	unit.SourceRows = digest.rows
	unit.Buckets = verifyBuckets(digest.rows)
	unit.Digest = digest.encode(unit.Buckets)
	unit.Columns, unit.Families, unit.KeyColumns = first.shape.columns, first.shape.families, first.keys
	unit.Keyless = len(first.keys) == 0
	unit.Repairable, unit.RepairReason = verifyRepairable(tables)
	return unit, nil
}

// prepareVerifyPlan settles how every source table of a target table is read, and makes sure that they all
// agree on the columns, their families and the key: rows are only added up when they are the same kind of row.
func (e *Engine) prepareVerifyPlan(ctx context.Context, conn *sql.Conn, plan *verifyPlan) ([]*verifySourceTable, *verifyProblem, error) {
	tables := make([]*verifySourceTable, 0, len(plan.sources))
	for _, candidate := range plan.sources {
		table, problem, err := e.prepareVerifyTable(ctx, conn, candidate)
		if err != nil {
			return nil, nil, err
		}
		if problem != nil {
			return nil, problem, nil
		}
		tables = append(tables, table)
	}
	sort.Slice(tables, func(i, j int) bool {
		return tables[i].candidate.schema+"."+tables[i].candidate.name < tables[j].candidate.schema+"."+tables[j].candidate.name
	})
	first := tables[0]
	for _, other := range tables[1:] {
		if !first.sameShape(other) {
			return nil, unsupported("the source tables " + first.candidate.schema + "." + first.candidate.name + " and " + other.candidate.schema + "." + other.candidate.name + " do not have the same columns, types or key"), nil
		}
	}
	return tables, nil, nil
}

// prepareVerifyTable reads the definition of a source table and works out which of its columns are compared, under
// which names, and which of them identify a row.
func (e *Engine) prepareVerifyTable(ctx context.Context, conn *sql.Conn, candidate *verifyCandidate) (*verifySourceTable, *verifyProblem, error) {
	if candidate.problem != nil {
		return nil, candidate.problem, nil
	}
	if !metav1.ValidIdentifier(candidate.schema) || !metav1.ValidIdentifier(candidate.name) {
		return nil, unsupported("the name of the table is not a supported identifier"), nil
	}
	meta, err := readTableDefinition(ctx, conn, candidate.schema, candidate.name)
	if err != nil {
		if ctx.Err() != nil {
			return nil, nil, ctx.Err()
		}
		return nil, &verifyProblem{status: runtimev1alpha1.VerifyFailed, reason: "the definition of the table could not be read"}, nil
	}
	columns := meta.definition.Columns()
	if len(columns) > runtimev1alpha1.MaxVerifyColumns {
		return nil, unsupported("the table has more columns than a check compares"), nil
	}
	for _, column := range columns {
		if !metav1.ValidIdentifier(column) {
			return nil, unsupported("a column of the table has a name that is not a supported identifier"), nil
		}
	}
	keys, identity, problem, err := e.verifyKey(ctx, conn, candidate, meta)
	if err != nil || problem != nil {
		return nil, problem, err
	}
	table := &verifySourceTable{candidate: candidate, meta: meta}
	if problem = e.mapVerifyColumns(table, columns, keys); problem != nil && identity == "unique" {
		// The mapping does not keep the columns of a unique index that was only taken as a key: the table is
		// identified by its whole row instead.
		keys, identity = nil, "none"
		problem = e.mapVerifyColumns(table, columns, nil)
	}
	if problem != nil {
		return nil, problem, nil
	}
	projection, err := meta.definition.Projection(columns)
	if err != nil {
		return nil, unsupported("a column of the table cannot be selected"), nil
	}
	qualified, err := qualifiedTableName(candidate.schema, candidate.name)
	if err != nil {
		return nil, unsupported("the name of the table is not a supported identifier"), nil
	}
	table.query = "SELECT " + projection + " FROM " + qualified
	table.repair = table.verifyRepairProblem(identity, keys)
	return table, nil, nil
}

// verifyKey settles which columns identify a row of the table: the key columns that the mapping rule
// configures, the primary key, or the columns of the first unique index that cannot be NULL, in that order.
// identity says which of them it is, and is "none" for a table that has no key.
func (e *Engine) verifyKey(ctx context.Context, conn *sql.Conn, candidate *verifyCandidate, meta tableMetadata) (keys []string, identity string, problem *verifyProblem, err error) {
	columns := meta.definition.Columns()
	if configured := candidate.pair.Pair.SourceTable.KeyColumns; len(configured) > 0 {
		for _, key := range configured {
			if !row.ContainsColumn(columns, key) {
				return nil, "", unsupported("a key column that the mapping configures does not exist in the table"), nil
			}
		}
		return slices.Clone(configured), "configured", nil, nil
	}
	if primary := meta.definition.Keys(); len(primary) > 0 {
		return primary, "primary", nil, nil
	}
	unique, err := uniqueKey(ctx, conn, candidate.schema, candidate.name)
	if err != nil {
		return nil, "", nil, err
	}
	if len(unique) > 0 {
		return unique, "unique", nil, nil
	}
	return nil, "none", nil, nil
}

// mapVerifyColumns works out the compared columns of a table: the columns that the mapping keeps, under the names
// that the target gives them, in the order of the table. A probe row whose columns hold their own position is
// mapped as a row of the pipeline is, and the positions that come out say which source column became which
// target column. The shape of the table and its key are set on success, and the reason otherwise.
func (e *Engine) mapVerifyColumns(table *verifySourceTable, columns, keys []string) *verifyProblem {
	candidate := table.candidate
	probe := table.meta.newRowEvent(candidate.pair.Pair.Id, "insert", candidate.schema, candidate.name, time.Now().UTC())
	probe.Keys = slices.Clone(keys)
	probe.After = make(map[string]*valuev1alpha1.SQLValue, len(columns))
	for index, column := range columns {
		probe.After[column] = &valuev1alpha1.SQLValue{Value: &valuev1alpha1.SQLValue_SignedValue{SignedValue: int64(index)}}
	}
	mapped, err := e.mappings[candidate.pair.Pair.Id].MapColumns(probe)
	if err != nil {
		return unsupported("the mapping of the columns fails: " + err.Error())
	}
	targets := make([]string, len(columns))
	for target, value := range mapped.After {
		targets[value.GetSignedValue()] = target
	}
	table.sourceColumns, table.shape, table.keys = nil, verifyShape{}, nil
	for index, column := range columns {
		if targets[index] == "" {
			continue
		}
		table.sourceColumns = append(table.sourceColumns, column)
		table.shape.columns = append(table.shape.columns, targets[index])
		table.shape.families = append(table.shape.families, verifyFamily(table.meta.definition.DataType(column)))
	}
	if len(table.shape.columns) == 0 {
		return unsupported("the mapping keeps no column of the table")
	}
	for _, key := range keys {
		index := slices.IndexFunc(table.sourceColumns, func(column string) bool { return column == key })
		if index < 0 {
			return unsupported("the mapping removes a key column")
		}
		table.shape.keys = append(table.shape.keys, index)
		table.keys = append(table.keys, table.shape.columns[index])
	}
	return nil
}

// verifyRepairProblem says why the rows of a table cannot be corrected by their keys, or nothing if they can: the
// commands correct the rows of a source table by the key it is synchronized by, in the names of the source.
func (table *verifySourceTable) verifyRepairProblem(identity string, keys []string) string {
	switch identity {
	case "none":
		return "the table has no key"
	case "unique":
		return "rows are identified by a unique index and not by the primary key"
	}
	probe := snapshotTable{metadata: table.meta}
	for position, key := range keys {
		switch probe.keyKind(key) {
		case 'i', 'u', 's', 't':
		default:
			return "key column " + key + " of type " + table.meta.definition.DataType(key) + " cannot be addressed by a key command"
		}
		if !strings.EqualFold(table.shape.columns[table.shape.keys[position]], key) {
			return "the mapping renames the key column " + key
		}
	}
	return ""
}

// digestSourceTable applies the script and mapping before selecting buckets.
// A nil filter requests the initial full digest without display keys.
func (e *Engine) digestSourceTable(ctx context.Context, conn *sql.Conn, table *verifySourceTable, limit uint64, filter verifyFilter, collect func(verifyImage)) error {
	hasher := newVerifyHasher(table.shape)
	values := make([]*valuev1alpha1.SQLValue, len(table.shape.columns))
	candidate := table.candidate
	processor := e.luaProcessors[candidate.pair.Pair.Id]
	visit := func(names []string, raw []any) error {
		after, err := table.meta.definition.DecodeSQLRow(names, raw)
		if err != nil {
			return unsupported("a row of the table cannot be decoded")
		}
		if processor != nil {
			event := table.meta.newRowEvent(candidate.pair.Pair.Id, "insert", candidate.schema, candidate.name, time.Now().UTC())
			event.After = after
			processed, keep, err := processor.Process(ctx, event)
			if err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				return &verifyProblem{status: runtimev1alpha1.VerifyFailed, reason: "the script of the mapping failed on a row"}
			}
			if !keep {
				return nil
			}
			after = processed.After
		}
		for index, column := range table.sourceColumns {
			values[index] = after[column]
		}
		if image, ok := hasher.selectedImage(values, filter != nil, filter); ok {
			collect(image)
		}
		return nil
	}
	if processor == nil && len(table.keys) == 1 && len(table.shape.keys) == 1 && table.shape.keys[0] >= 0 && table.shape.keys[0] < len(table.sourceColumns) && strings.EqualFold(table.keys[0], table.sourceColumns[table.shape.keys[0]]) {
		key := table.sourceColumns[table.shape.keys[0]]
		eligible, err := verifyRangeEligible(ctx, conn, candidate.schema, candidate.name, key, table.meta, table.shape, table.sourceColumns, filter, false)
		if err != nil {
			return err
		}
		if eligible {
			return digestVerifyRange(ctx, conn, candidate.schema, candidate.name, key, table.query, table.meta, table.shape, limit, filter, visit)
		}
	}
	return readVerifyTable(ctx, conn, table.query, limit, visit)
}

// VerifyDetailSource reads the rows of the source tables that lie in the buckets that differ, for each target
// table, and answers each of them with its key and its hashes. A table whose differing rows are too many for one
// answer is answered with the buckets that fit, and says it is partial.
func (e *Engine) VerifyDetailSource(ctx context.Context, request *runtimev1alpha1.VerifyRequest) (*runtimev1alpha1.VerifyResult, error) {
	conn, err := e.verifyConn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	plans, err := e.verifyPlans(ctx, conn, nil, nil)
	if err != nil {
		return nil, err
	}
	byName := make(map[string]*verifyPlan, len(plans))
	for _, plan := range plans {
		byName[plan.name()] = plan
	}
	result := &runtimev1alpha1.VerifyResult{Stage: runtimev1alpha1.VerifyDetailSource, Done: true}
	budget := runtimev1alpha1.MaxVerifyLines
	for _, asked := range request.Units {
		unit := &runtimev1alpha1.VerifyUnit{Schema: asked.Schema, Table: asked.Table}
		result.Units = append(result.Units, unit)
		plan := byName[asked.Schema+"."+asked.Table]
		if plan == nil {
			unit.Status, unit.Reason = runtimev1alpha1.VerifyFailed, "the pipeline does not synchronize that table any more"
			continue
		}
		unit.SourceTables = plan.sourceNames()
		tables, problem, err := e.prepareVerifyPlan(ctx, conn, plan)
		if err != nil {
			return nil, err
		}
		if problem == nil && (!slices.Equal(asked.SourceTables, unit.SourceTables) || !tables[0].sameShapeAsAsked(asked)) {
			problem = &verifyProblem{status: runtimev1alpha1.VerifyFailed, reason: "the table changed since it was digested"}
		}
		if problem != nil {
			unit.Status, unit.Reason = problem.status, problem.reason
			continue
		}
		lines, included, err := e.collectSourceLines(ctx, conn, tables, asked, &budget)
		if err != nil {
			if problem = verifyProblemOf(err); problem == nil {
				return nil, err
			}
			unit.Status, unit.Reason = problem.status, problem.reason
			continue
		}
		unit.SourceRows, unit.Buckets, unit.Columns, unit.Families, unit.KeyColumns, unit.Keyless = asked.SourceRows, asked.Buckets, asked.Columns, asked.Families, asked.KeyColumns, asked.Keyless
		unit.Different, unit.Lines = included, lines
		unit.Partial = len(included) < len(asked.Different)
	}
	return result, nil
}

// sameShapeAsAsked reports whether the columns of a source table are the ones a request was made for.
func (table *verifySourceTable) sameShapeAsAsked(asked *runtimev1alpha1.VerifyUnit) bool {
	if len(table.shape.columns) != len(asked.Columns) || len(table.keys) != len(asked.KeyColumns) || (len(table.keys) == 0) != asked.Keyless {
		return false
	}
	for index, column := range table.shape.columns {
		if !strings.EqualFold(column, asked.Columns[index]) || table.shape.families[index] != asked.Families[index] {
			return false
		}
	}
	for index, key := range table.keys {
		if !strings.EqualFold(key, asked.KeyColumns[index]) {
			return false
		}
	}
	return true
}

// collectSourceLines reads the tables of a unit once and keeps the rows that lie in the asked buckets, a bucket at a
// time: it returns the rows of as many buckets as the budget of rows allows, in the order of the buckets, and
// which buckets those are. A bucket that does not fit whole is left out, and so is a bucket that holds more rows
// than the unit can keep.
func (e *Engine) collectSourceLines(ctx context.Context, conn *sql.Conn, tables []*verifySourceTable, asked *runtimev1alpha1.VerifyUnit, budget *int) ([]*runtimev1alpha1.VerifyRow, []uint32, error) {
	mask := int(asked.Buckets) - 1
	wanted := detailBuckets(asked.Buckets, asked.Different)
	perBucket := make(map[int][]*runtimev1alpha1.VerifyRow, len(asked.Different))
	truncated := make(map[int]bool)
	kept := 0
	for _, table := range tables {
		err := e.digestSourceTable(ctx, conn, table, runtimev1alpha1.MaxVerifyRows, wanted, func(image verifyImage) {
			bucket := image.bucket & mask
			if truncated[bucket] {
				return
			}
			if kept >= 4*runtimev1alpha1.MaxVerifyLines {
				truncated[bucket] = true
				return
			}
			kept++
			perBucket[bucket] = append(perBucket[bucket], &runtimev1alpha1.VerifyRow{KeyHash: image.keyHash, RowHash: image.rowHash, Key: image.key})
		})
		if err != nil {
			return nil, nil, err
		}
	}
	var lines []*runtimev1alpha1.VerifyRow
	var included []uint32
	for _, bucket := range asked.Different {
		rows := perBucket[int(bucket)]
		if truncated[int(bucket)] || len(rows) > *budget {
			continue
		}
		*budget -= len(rows)
		lines = append(lines, rows...)
		included = append(included, bucket)
	}
	return lines, included, nil
}

func (a *verifySourceTable) sameShape(b *verifySourceTable) bool {
	if len(a.shape.columns) != len(b.shape.columns) || len(a.keys) != len(b.keys) {
		return false
	}
	for index := range a.shape.columns {
		if !strings.EqualFold(a.shape.columns[index], b.shape.columns[index]) || a.shape.families[index] != b.shape.families[index] {
			return false
		}
	}
	for index := range a.keys {
		if !strings.EqualFold(a.keys[index], b.keys[index]) {
			return false
		}
	}
	return true
}

func unsupported(reason string) *verifyProblem {
	return &verifyProblem{status: runtimev1alpha1.VerifyUnsupported, reason: reason}
}

// verifyWanted reports whether a target table is one that a check covers: it matches an include pattern, or there
// are none, and it matches no exclude pattern.
func verifyWanted(name string, include, exclude []string) bool {
	if len(include) > 0 && !slices.ContainsFunc(include, func(pattern string) bool { return verifyGlob(pattern, name) }) {
		return false
	}
	return !slices.ContainsFunc(exclude, func(pattern string) bool { return verifyGlob(pattern, name) })
}

// verifyGlob matches name against a pattern in which * stands for any run of characters and ? for any one.
func verifyGlob(pattern, name string) bool {
	p, n := 0, 0
	star, mark := -1, 0
	for n < len(name) {
		switch {
		case p < len(pattern) && (pattern[p] == '?' || pattern[p] == name[n]) && pattern[p] != '*':
			p++
			n++
		case p < len(pattern) && pattern[p] == '*':
			star, mark = p, n
			p++
		case star >= 0:
			p = star + 1
			mark++
			n = mark
		default:
			return false
		}
	}
	for p < len(pattern) && pattern[p] == '*' {
		p++
	}
	return p == len(pattern)
}

// verifyRepairable checks whether key commands can correct a table and explains any
// restriction.
func verifyRepairable(tables []*verifySourceTable) (bool, string) {
	if len(tables) > 1 {
		return false, "the table is filled from several source tables"
	}
	if tables[0].repair != "" {
		return false, tables[0].repair
	}
	return true, ""
}

// verifyProblemOf classifies table-level verification errors. Other errors fail the entire
// stage.
func verifyProblemOf(err error) *verifyProblem {
	if problem, ok := errors.AsType[*verifyProblem](err); ok {
		return problem
	}
	if limit, ok := errors.AsType[*verifyLimitError](err); ok {
		return &verifyProblem{status: runtimev1alpha1.VerifyIncomplete, reason: limit.reason}
	}
	if failure, ok := errors.AsType[*databaseOperationError](err); ok && failure.code != 0 {
		return &verifyProblem{status: runtimev1alpha1.VerifyFailed, reason: "the table could not be read: " + failure.reason}
	}
	return nil
}

// uniqueKey returns the columns of the first unique index of the table whose columns are all complete and none of
// them NULL, or nothing. An index on a prefix of a column, or on an expression, says nothing of the whole value.
func uniqueKey(ctx context.Context, conn *sql.Conn, schema, name string) ([]string, error) {
	rows, err := conn.QueryContext(ctx, "SELECT INDEX_NAME,COLUMN_NAME,NULLABLE,SUB_PART FROM INFORMATION_SCHEMA.STATISTICS WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND NON_UNIQUE=0 ORDER BY INDEX_NAME,SEQ_IN_INDEX", schema, name)
	if err != nil {
		return nil, newDatabaseOperationError("check unique key lookup failed", err)
	}
	defer rows.Close()
	var current string
	var columns []string
	usable := true
	var found []string
	finish := func() {
		if current != "" && usable && len(columns) > 0 && found == nil {
			found = columns
		}
	}
	for rows.Next() {
		var index string
		var column, nullable sql.NullString
		var part sql.NullInt64
		if err = rows.Scan(&index, &column, &nullable, &part); err != nil {
			return nil, newDatabaseOperationError("check unique key read failed", err)
		}
		if index != current {
			finish()
			current, columns, usable = index, nil, true
		}
		if !column.Valid || strings.EqualFold(nullable.String, "YES") || part.Valid {
			usable = false
			continue
		}
		columns = append(columns, column.String)
	}
	if err = rows.Err(); err != nil {
		return nil, newDatabaseOperationError("check unique key interrupted", err)
	}
	finish()
	return found, nil
}
