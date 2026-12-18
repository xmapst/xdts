package engine

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"strconv"

	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	valuev1alpha1 "xdts.io/mysql/proto/value/v1alpha1"
)

// maxVerifyTableBytes bounds reads per table. Larger tables are reported as incomplete.
const maxVerifyTableBytes = 1 << 30

// verifyShape says how the rows of a table are compared: the columns and the family of each, in the order that
// both sides use, and which of them identify a row. A table that no key identifies has no key positions, and a
// row is then identified by its whole content.
type verifyShape struct {
	columns  []string
	families []string
	keys     []int
}

// verifyImage is a row as a check keeps it: the bucket that it is counted in, a hash of its key and a hash of
// all it holds. A table without a key has the hash of the row for both.
type verifyImage struct {
	bucket  int
	keyHash uint64
	rowHash uint64
	// key is the key of the row as text, or for a table without a key its first values. It is only made when
	// asked for.
	key []string
}

// verifyHasher makes the images of the rows of one table. It reuses its buffers and is for one goroutine.
type verifyHasher struct {
	shape  verifyShape
	canon  []string
	buffer []byte
}

// image makes the image of a row, which is given as the values of the compared columns in the order of the shape.
func (h *verifyHasher) image(values []*valuev1alpha1.SQLValue, withKey bool) verifyImage {
	image, _ := h.selectedImage(values, withKey, nil)
	return image
}

// Keyed rows can be rejected before encoding their payload. Keyless rows
// use the full row hash as their key, so they must take the full path.
func (h *verifyHasher) selectedImage(values []*valuev1alpha1.SQLValue, withKey bool, filter verifyFilter) (verifyImage, bool) {
	clear(h.canon)
	// Preserve the existing digest byte stream without intermediate hex strings.
	appendColumn := func(index int) {
		if h.shape.families[index] != runtimev1alpha1.VerifyFamilyBinary {
			// Every canonical form has a nonempty type tag. Reuse key columns.
			if h.canon[index] == "" {
				h.canon[index] = canonicalValue(h.shape.families[index], values[index])
			}
			h.buffer = append(h.buffer, h.canon[index]...)
			return
		}
		v := values[index]
		if v == nil || v.IsNull() || v.GetValue() == nil {
			h.buffer = append(h.buffer, 'N')
			return
		}
		h.buffer = hex.AppendEncode(append(h.buffer, 'b'), valueBytes(v))
	}
	h.buffer = h.buffer[:0]
	for position, index := range h.shape.keys {
		if position > 0 {
			h.buffer = append(h.buffer, 0)
		}
		appendColumn(index)
	}
	var image verifyImage
	keyed := len(h.shape.keys) > 0
	if keyed {
		image.keyHash = hashPrefix(h.buffer)
		image.bucket = int(image.keyHash % runtimev1alpha1.MaxVerifyBuckets)
		if !filter.includes(image.bucket) {
			if cap(h.buffer) > 1<<20 {
				h.buffer = nil
			}
			return verifyImage{}, false
		}
	}
	for index := range h.canon {
		h.buffer = append(h.buffer, 0)
		appendColumn(index)
	}
	image.rowHash = hashPrefix(h.buffer)
	if cap(h.buffer) > 1<<20 {
		h.buffer = nil
	}
	if !keyed {
		image.keyHash = image.rowHash
		image.bucket = int(image.rowHash % runtimev1alpha1.MaxVerifyBuckets)
		if !filter.includes(image.bucket) {
			return verifyImage{}, false
		}
	}
	if withKey {
		positions := h.shape.keys
		if !keyed {
			for index := range min(len(h.shape.columns), 8) {
				positions = append(positions, index)
			}
		}
		for _, index := range positions {
			text := rowText(values[index], h.shape.families[index])
			// Key tuples double as repair arguments. Never advertise a prefix as an identity.
			if keyed && len(text) > runtimev1alpha1.MaxVerifyKeyValue {
				image.key = nil
				return image, true
			}
			image.key = append(image.key, truncateText(text, runtimev1alpha1.MaxVerifyKeyValue))
		}
	}
	return image, true
}

// verifyLimitError says that a table is larger than a check reads, as the number of rows, the size of a value or
// the bytes the server sent. The table is reported as incomplete: nothing is known of its consistency.
type verifyLimitError struct{ reason string }

// Error reports the exceeded verification limit.
func (e *verifyLimitError) Error() string { return e.reason }

// readVerifyTable runs query, a single statement that selects the rows of one table, and hands each row to visit as
// the values the driver returned. It reads at most limit rows: a table that has more is a verifyLimitError, and
// so is a value of more than maxVerifyValue bytes, or a table of more than maxVerifyTableBytes. The statement
// asks for one row more than limit, so that the server itself stops sending when the table is too large.
func readVerifyTable(ctx context.Context, conn *sql.Conn, query string, limit uint64, visit func(names []string, values []any) error) error {
	return readVerifyRows(ctx, conn, query, limit, &verifyReadState{}, visit)
}

type verifyReadState struct{ received uint64 }

type sqlRowsQuerier interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

func readVerifyRows(ctx context.Context, conn sqlRowsQuerier, query string, limit uint64, state *verifyReadState, visit func(names []string, values []any) error, args ...any) error {
	rows, err := conn.QueryContext(ctx, query+" LIMIT "+strconv.FormatUint(limit+1, 10), args...)
	if err != nil {
		return newDatabaseOperationError("check table read failed", err)
	}
	defer rows.Close()
	names, err := rows.Columns()
	if err != nil {
		return newDatabaseOperationError("check table read failed", err)
	}
	var seen uint64
	values := make([]any, len(names))
	pointers := make([]any, len(names))
	for index := range values {
		pointers[index] = &values[index]
	}
	for rows.Next() {
		if err = ctx.Err(); err != nil {
			return err
		}
		seen++
		if seen > limit {
			return &verifyLimitError{reason: "the table holds more than " + strconv.FormatUint(limit, 10) + " rows"}
		}
		if err = rows.Scan(pointers...); err != nil {
			return newDatabaseOperationError("check row decoding failed", err)
		}
		for _, value := range values {
			size := 0
			switch value := value.(type) {
			case []byte:
				size = len(value)
			case string:
				size = len(value)
			}
			if size > maxVerifyValue {
				return &verifyLimitError{reason: "a value of the table is larger than " + strconv.Itoa(maxVerifyValue>>20) + " MiB"}
			}
			state.received += uint64(size) + 8
		}
		if state.received > maxVerifyTableBytes {
			return &verifyLimitError{reason: "the table is larger than " + strconv.Itoa(maxVerifyTableBytes>>30) + " GiB"}
		}
		if err = visit(names, values); err != nil {
			return err
		}
	}
	if err = rows.Err(); err != nil {
		return newDatabaseOperationError("check table read interrupted", err)
	}
	return nil
}

// verifySession prepares the connection of a check to read tables for as long as it takes. A check hands the rows
// to the hash as it reads them, and a table that is large can take longer than the 60 seconds after which a
// server drops a connection it cannot send to; lock_wait_timeout keeps a read from waiting long for the
// metadata lock of a table that a DDL statement holds.
func verifySession(ctx context.Context, conn *sql.Conn) error {
	if _, err := conn.ExecContext(ctx, "SET SESSION lock_wait_timeout=5"); err != nil {
		return newDatabaseOperationError("check lock timeout setup failed", err)
	}
	if _, err := conn.ExecContext(ctx, "SET SESSION net_write_timeout=3600"); err != nil {
		return newDatabaseOperationError("check write timeout setup failed", err)
	}
	return nil
}

func newVerifyHasher(shape verifyShape) *verifyHasher {
	return &verifyHasher{shape: shape, canon: make([]string, len(shape.columns))}
}

// hashPrefix is the first 8 bytes of the SHA-256 of data, as a number.
func hashPrefix(data []byte) uint64 {
	sum := sha256.Sum256(data)
	return binary.BigEndian.Uint64(sum[:8])
}
