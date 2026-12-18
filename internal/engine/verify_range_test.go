package engine

import (
	"testing"

	runtime "xdts.io/mysql/proto/runtime/v1alpha1"
	value "xdts.io/mysql/proto/value/v1alpha1"
)

func TestVerifyRangeKeyHashMatchesFullImage(t *testing.T) {
	shape := verifyShape{columns: []string{"payload", "id"}, families: []string{runtime.VerifyFamilyText, runtime.VerifyFamilyNumber}, keys: []int{1}}
	full := newVerifyHasher(shape)
	keyOnly := newVerifyHasher(verifyShape{columns: []string{"id"}, families: []string{runtime.VerifyFamilyNumber}, keys: []int{0}})
	for _, id := range []int64{-42, 0, 1, 123456789} {
		key := &value.SQLValue{Value: &value.SQLValue_SignedValue{SignedValue: id}}
		body := &value.SQLValue{Value: &value.SQLValue_StringValue{StringValue: "body"}}
		want := full.image([]*value.SQLValue{body, key}, false)
		got := keyOnly.image([]*value.SQLValue{key}, false)
		if want.keyHash != got.keyHash || want.bucket != got.bucket {
			t.Fatalf("id %d: key digest mismatch: %v / %v", id, want, got)
		}
	}
}

func TestVerifyRangeEligibilityGuards(t *testing.T) {
	for _, kind := range []string{"tinyint", "bigint", "int"} {
		if !verifyIntegerKey(kind) {
			t.Fatal(kind)
		}
	}
	for _, kind := range []string{"varchar", "decimal", "float", "bit"} {
		if verifyIntegerKey(kind) {
			t.Fatal(kind)
		}
	}
	if verifySparseFilter(detailBuckets(64, []uint32{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17})) {
		t.Fatal("dense buckets accepted")
	}
	if !verifySparseFilter(detailBuckets(64, []uint32{1})) {
		t.Fatal("sparse bucket rejected")
	}
}

func BenchmarkVerifyRangeKeySelection(b *testing.B) {
	shape := verifyShape{columns: []string{"id"}, families: []string{runtime.VerifyFamilyNumber}, keys: []int{0}}
	h := newVerifyHasher(shape)
	filter := detailBuckets(1024, []uint32{1})
	values := make([]*value.SQLValue, 10000)
	for i := range values {
		values[i] = &value.SQLValue{Value: &value.SQLValue_SignedValue{SignedValue: int64(i)}}
	}
	b.ReportAllocs()
	for b.Loop() {
		for _, v := range values {
			h.selectedImage([]*value.SQLValue{v}, false, filter)
		}
	}
}
