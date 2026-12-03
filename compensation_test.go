package tarodomain

import (
	"encoding/json"
	"slices"
	"testing"
)

func TestCompensationStackLIFO(t *testing.T) {
	var s CompensationStack
	if _, ok := s.Pop(); ok {
		t.Fatal("pop from an empty stack")
	}
	if _, ok := s.Peek(); ok {
		t.Fatal("peek at an empty stack")
	}
	s.Push("refundWithdrawal")
	s.Push("reverseDeposit")
	s.Push("releaseHold")
	if top, _ := s.Peek(); top != (CompensationEntry{Position: 2, Name: "releaseHold"}) || s.Len() != 3 {
		t.Errorf("peek %+v, len %d", top, s.Len())
	}
	if e, _ := s.Pop(); e != (CompensationEntry{Position: 2, Name: "releaseHold"}) {
		t.Errorf("pop %+v", e)
	}
	got := s.TakeAll()
	want := []CompensationEntry{{1, "reverseDeposit"}, {0, "refundWithdrawal"}}
	if !slices.Equal(got, want) || s.Len() != 0 {
		t.Errorf("take all %+v, len %d", got, s.Len())
	}
	if all := s.TakeAll(); len(all) != 0 {
		t.Errorf("take all of empty: %v", all)
	}
}

func TestCompensationStackNamesAreCopies(t *testing.T) {
	names := []string{"a", "b"}
	s := NewCompensationStack(names...)
	names[0] = "x"
	out := s.Names()
	out[1] = "y"
	if !slices.Equal(s.Names(), []string{"a", "b"}) {
		t.Errorf("stack shares memory: %v", s.Names())
	}
	if n := (CompensationStack{}).Names(); n == nil || len(n) != 0 {
		t.Errorf("empty names: %#v", n)
	}
}

func TestCompensationStackJSON(t *testing.T) {
	s := NewCompensationStack("refundWithdrawal", "reverseDeposit")
	raw, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	if string(raw) != `["refundWithdrawal","reverseDeposit"]` {
		t.Errorf("got %s", raw)
	}
	var back CompensationStack
	if err := json.Unmarshal(raw, &back); err != nil {
		t.Fatal(err)
	}
	if e, _ := back.Pop(); e.Name != "reverseDeposit" || e.Position != 1 {
		t.Errorf("round trip top %+v", e)
	}

	// Inside a struct, by value; empty is [] and null reads as empty.
	type record struct {
		Compensations CompensationStack `json:"compensations"`
	}
	if raw, _ := json.Marshal(record{}); string(raw) != `{"compensations":[]}` {
		t.Errorf("empty: %s", raw)
	}
	var r record
	if err := json.Unmarshal([]byte(`{"compensations":null}`), &r); err != nil || r.Compensations.Len() != 0 {
		t.Errorf("null: %v %d", err, r.Compensations.Len())
	}
	if err := json.Unmarshal([]byte(`{"compensations":{}}`), &r); err == nil {
		t.Error("an object was accepted")
	}
}
