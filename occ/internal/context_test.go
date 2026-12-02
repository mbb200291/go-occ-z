package occ

import "testing"

func TestContextStagedTargetState(t *testing.T) {
	ctx := NewOccContext(nil)
	const target = "x"

	check := func(want any, wantExists bool) {
		t.Helper()
		value, exists, err := ctx.ReadData(target)
		if err != nil || exists != wantExists || value != want {
			t.Fatalf("ReadData = (%v, %v, %v), want (%v, %v, nil)", value, exists, err, want, wantExists)
		}
		if len(ctx.writeSet) != 1 || ctx.writeSet[target] != wantExists {
			t.Fatalf("write set = %v, want %q with existence %v", ctx.writeSet, target, wantExists)
		}
	}

	if err := ctx.SetData(target, "first"); err != nil {
		t.Fatal(err)
	}
	check("first", true)
	if err := ctx.DeleteData(target); err != nil {
		t.Fatal(err)
	}
	check(nil, false)
	if err := ctx.SetData(target, "second"); err != nil {
		t.Fatal(err)
	}
	check("second", true)
}
