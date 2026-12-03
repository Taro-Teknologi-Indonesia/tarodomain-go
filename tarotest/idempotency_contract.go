package tarotest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/Taro-Teknologi-Indonesia/tarodomain-go"
)

// ProcessedEventsContract checks a provider's [tarodomain.ProcessedEventStore]
// and [tarodomain.CommandIdempotencyStore].
func ProcessedEventsContract(t T, newProvider Factory) {
	t.Helper()
	each := func(name string, f func(t T, ctx context.Context, s tarodomain.ProcessedEventStore)) {
		t.Run(name, func(t T) {
			ctx := context.Background()
			s, err := fresh(ctx, t, newProvider).CreateProcessedEventStore()
			if err != nil {
				t.Fatalf("CreateProcessedEventStore: %v", err)
			}
			f(t, ctx, s)
		})
	}
	exists := func(t T, ctx context.Context, s tarodomain.ProcessedEventStore, handler, instance string, n int) bool {
		t.Helper()
		ok, err := s.Exists(ctx, handler, instance, eventID(n))
		noErr(t, err)
		return ok
	}
	count := func(t T, ctx context.Context, s tarodomain.ProcessedEventStore, handler, instance string) int {
		t.Helper()
		n, err := s.Count(ctx, handler, instance)
		noErr(t, err)
		return n
	}
	// mark makes five marks: proj/i1 of events 1 and 2, proj/i2 of event 1,
	// and saga/x of event 1, marking proj/i1's event 1 twice.
	mark := func(t T, ctx context.Context, s tarodomain.ProcessedEventStore) {
		t.Helper()
		noErr(t, s.MarkProcessed(ctx, "proj", "i1", eventID(1)))
		noErr(t, s.MarkProcessed(ctx, "proj", "i1", eventID(1)))
		noErr(t, s.MarkProcessed(ctx, "proj", "i2", eventID(1)))
		noErr(t, s.MarkProcessed(ctx, "proj", "i1", eventID(2)))
		noErr(t, s.MarkProcessed(ctx, "saga", "x", eventID(1)))
	}

	each("processed-events.mark-idempotent", func(t T, ctx context.Context, s tarodomain.ProcessedEventStore) {
		if exists(t, ctx, s, "proj", "i1", 1) {
			t.Errorf("an event exists before it is marked")
		}
		mark(t, ctx, s)
		if !exists(t, ctx, s, "proj", "i1", 1) || !exists(t, ctx, s, "proj", "i2", 1) || !exists(t, ctx, s, "saga", "x", 1) {
			t.Errorf("a marked event does not exist")
		}
		if exists(t, ctx, s, "proj", "i2", 2) || exists(t, ctx, s, "proj", "i3", 1) || exists(t, ctx, s, "other", "i1", 1) {
			t.Errorf("an unmarked event exists")
		}
		// The repeated mark is one mark.
		if n := count(t, ctx, s, "proj", "i1"); n != 2 {
			t.Errorf("count of i1 = %d", n)
		}
		if n := count(t, ctx, s, "proj", ""); n != 3 {
			t.Errorf("count of every instance = %d", n)
		}
		if n := count(t, ctx, s, "nobody", ""); n != 0 {
			t.Errorf("count of an unknown handler = %d", n)
		}
	})

	each("processed-events.delete-by-handler", func(t T, ctx context.Context, s tarodomain.ProcessedEventStore) {
		mark(t, ctx, s)
		if n, err := s.DeleteByHandler(ctx, "proj", "i2"); err != nil || n != 1 {
			t.Errorf("DeleteByHandler(instance) = %d, %v", n, err)
		}
		if exists(t, ctx, s, "proj", "i2", 1) || !exists(t, ctx, s, "proj", "i1", 1) {
			t.Errorf("DeleteByHandler removed the wrong marks")
		}
		if n, _ := s.DeleteByHandler(ctx, "proj", ""); n != 2 {
			t.Errorf("DeleteByHandler(all instances) = %d", n)
		}
		if n, _ := s.DeleteByHandler(ctx, "proj", ""); n != 0 {
			t.Errorf("a second DeleteByHandler removed %d", n)
		}
		if !exists(t, ctx, s, "saga", "x", 1) {
			t.Errorf("DeleteByHandler removed another handler's mark")
		}
	})

	each("DeleteOld", func(t T, ctx context.Context, s tarodomain.ProcessedEventStore) {
		mark(t, ctx, s)
		if n, err := s.DeleteOld(ctx, farPast); err != nil || n != 0 {
			t.Errorf("DeleteOld(far past) = %d, %v", n, err)
		}
		if n, err := s.DeleteOld(ctx, farFuture); err != nil || n != 4 {
			t.Errorf("DeleteOld(far future) = %d, %v", n, err)
		}
		if count(t, ctx, s, "proj", "") != 0 || count(t, ctx, s, "saga", "") != 0 {
			t.Errorf("DeleteOld left a mark")
		}
	})
}

// commandResult is a §14.1 result for command otherID(n) that appended
// events events (P5).
func commandResult(n, events int) json.RawMessage {
	refs := make([]map[string]any, 0, events)
	for i := 1; i <= events; i++ {
		refs = append(refs, map[string]any{
			"eventId":   eventID(100*n + i).String(),
			"eventType": "MoneyDeposited",
			"streamId":  fmt.Sprintf("Account-%s", otherID(n)),
			"version":   i,
		})
	}
	b, err := json.Marshal(map[string]any{"commandId": otherID(n).String(), "events": refs})
	if err != nil {
		panic(err)
	}
	return b
}

// CommandIdempotencyContract checks a provider's
// [tarodomain.CommandIdempotencyStore].
func CommandIdempotencyContract(t T, newProvider Factory) {
	t.Helper()
	each := func(name string, f func(t T, ctx context.Context, s tarodomain.CommandIdempotencyStore)) {
		t.Run(name, func(t T) {
			ctx := context.Background()
			s, err := fresh(ctx, t, newProvider).CreateCommandIdempotencyStore()
			if err != nil {
				t.Fatalf("CreateCommandIdempotencyStore: %v", err)
			}
			f(t, ctx, s)
		})
	}

	each("command-idempotency.first-result-kept", func(t T, ctx context.Context, s tarodomain.CommandIdempotencyStore) {
		if ok, _ := s.Exists(ctx, otherID(1)); ok {
			t.Errorf("an unmarked command exists")
		}
		if _, ok, _ := s.ProcessedAt(ctx, otherID(1)); ok {
			t.Errorf("an unmarked command has a time")
		}
		noErr(t, s.MarkProcessed(ctx, otherID(1), "Deposit", "first", commandResult(1, 1)))
		at, ok, err := s.ProcessedAt(ctx, otherID(1))
		noErr(t, err)
		if !ok || at.IsZero() {
			t.Fatalf("ProcessedAt = %v, %v", at, ok)
		}
		noErr(t, s.MarkProcessed(ctx, otherID(1), "Withdraw", "second", commandResult(1, 2)))
		if again, _, _ := s.ProcessedAt(ctx, otherID(1)); !again.Equal(at) {
			t.Errorf("the time changed from %v to %v", at, again)
		}
		if got, _, _ := s.GetResult(ctx, otherID(1)); !sameJSON(got, commandResult(1, 1)) {
			t.Errorf("the result changed to %s", got)
		}
		list, _ := s.List(ctx, "", 0)
		if len(list) != 1 || list[0].CommandType != "Deposit" || list[0].HandlerName != "first" || list[0].CommandID != otherID(1) ||
			!sameJSON(list[0].Result, commandResult(1, 1)) {
			t.Errorf("list = %+v", list)
		}
		if ok, _ := s.Exists(ctx, otherID(1)); !ok {
			t.Errorf("a marked command does not exist")
		}
	})

	each("list and count", func(t T, ctx context.Context, s tarodomain.CommandIdempotencyStore) {
		for n := 1; n <= 4; n++ {
			handler := "h"
			if n == 4 {
				handler = "g"
			}
			noErr(t, s.MarkProcessed(ctx, otherID(n), "Cmd", handler, commandResult(n, 1)))
		}
		for _, c := range []struct {
			handler string
			want    int
		}{{"", 4}, {"h", 3}, {"g", 1}, {"nobody", 0}} {
			if n, err := s.Count(ctx, c.handler); err != nil || n != c.want {
				t.Errorf("Count(%q) = %d, %v; want %d", c.handler, n, err, c.want)
			}
		}
		list, err := s.List(ctx, "h", 0)
		noErr(t, err)
		if len(list) != 3 {
			t.Fatalf("list = %d", len(list))
		}
		for i := 1; i < len(list); i++ {
			a, b := list[i-1], list[i]
			if b.ProcessedAt.Before(a.ProcessedAt) ||
				(b.ProcessedAt.Equal(a.ProcessedAt) && bytes.Compare(b.CommandID[:], a.CommandID[:]) < 0) {
				t.Errorf("list is out of order at %d", i)
			}
		}
		if limited, _ := s.List(ctx, "", 2); len(limited) != 2 {
			t.Errorf("limit = %d", len(limited))
		}
	})

	each("command-idempotency.result-stored", func(t T, ctx context.Context, s tarodomain.CommandIdempotencyStore) {
		if got, ok, err := s.GetResult(ctx, otherID(1)); err != nil || ok || got != nil {
			t.Errorf("GetResult(unmarked) = %s, %v, %v", got, ok, err)
		}
		in := commandResult(1, 3)
		noErr(t, s.MarkProcessed(ctx, otherID(1), "Transfer", "h", in))
		got, ok, err := s.GetResult(ctx, otherID(1))
		noErr(t, err)
		if !ok || !sameJSON(got, in) {
			t.Fatalf("GetResult = %s, %v; want %s", got, ok, in)
		}
		for i := range got {
			got[i] = ' '
		}
		if again, _, _ := s.GetResult(ctx, otherID(1)); !sameJSON(again, in) {
			t.Errorf("changing a returned result changed the stored one: %s", again)
		}
	})

	each("a command that emits no events", func(t T, ctx context.Context, s tarodomain.CommandIdempotencyStore) {
		in := commandResult(1, 0)
		noErr(t, s.MarkProcessed(ctx, otherID(1), "Noop", "h", in))
		got, ok, err := s.GetResult(ctx, otherID(1))
		noErr(t, err)
		if !ok || !sameJSON(got, in) {
			t.Fatalf("GetResult = %s, %v; want %s", got, ok, in)
		}
		var r struct {
			Events []json.RawMessage `json:"events"`
		}
		if err := json.Unmarshal(got, &r); err != nil || r.Events == nil || len(r.Events) != 0 {
			t.Errorf("events = %v (%v); want an empty list", r.Events, err)
		}
	})

	each("cleanup deletes results with their marks", func(t T, ctx context.Context, s tarodomain.CommandIdempotencyStore) {
		noErr(t, s.MarkProcessed(ctx, otherID(1), "Cmd", "h", commandResult(1, 1)))
		if n, err := s.DeleteOld(ctx, farFuture); err != nil || n != 1 {
			t.Fatalf("DeleteOld = %d, %v", n, err)
		}
		if got, ok, err := s.GetResult(ctx, otherID(1)); err != nil || ok || got != nil {
			t.Errorf("GetResult after cleanup = %s, %v, %v", got, ok, err)
		}
		in := commandResult(1, 2)
		noErr(t, s.MarkProcessed(ctx, otherID(1), "Cmd", "h", in))
		if got, ok, _ := s.GetResult(ctx, otherID(1)); !ok || !sameJSON(got, in) {
			t.Errorf("a command marked again after cleanup = %s, %v; want the new result", got, ok)
		}
	})

	each("command-idempotency.delete-old", func(t T, ctx context.Context, s tarodomain.CommandIdempotencyStore) {
		noErr(t, s.MarkProcessed(ctx, otherID(1), "Cmd", "h", commandResult(1, 1)))
		at, _, _ := s.ProcessedAt(ctx, otherID(1))
		for _, c := range []struct {
			cutoff time.Time
			want   int
		}{{farPast, 0}, {at, 0}, {at.Add(time.Millisecond), 1}} {
			if n, err := s.DeleteOld(ctx, c.cutoff); err != nil || n != c.want {
				t.Errorf("DeleteOld(%v) = %d, %v; want %d", c.cutoff, n, err, c.want)
			}
		}
		if ok, _ := s.Exists(ctx, otherID(1)); ok {
			t.Errorf("the command is still marked")
		}
		noErr(t, s.MarkProcessed(ctx, otherID(2), "Cmd", "h", commandResult(2, 1)))
		if n, _ := s.DeleteOld(ctx, farFuture); n != 1 {
			t.Errorf("DeleteOld(far future) = %d", n)
		}
	})
}
