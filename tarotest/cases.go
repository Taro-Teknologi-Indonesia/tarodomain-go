package tarotest

import (
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// CaseListPath is where the spec's case list sits, relative to the root of a
// repository that has the spec as its spec/ submodule.
const CaseListPath = "spec/cases/cases.json"

// CaseList is the spec's list of the tests every port must have
// (spec/cases/cases.json).
type CaseList struct {
	// About describes the list.
	About string `json:"about"`
	// Version is the spec version the list belongs to.
	Version string `json:"version"`
	// Only names each scope a case can be limited to, with what it means.
	Only map[string]string `json:"only"`
	// Cases holds every case, contract and replay.
	Cases []Case `json:"cases"`
}

// Case is one entry of the case list.
type Case struct {
	// ID is "<area>.<name>" in lower-case kebab, such as
	// "saga-store.stale-save-conflicts".
	ID string `json:"id"`
	// Kind is "contract" or "replay".
	Kind string `json:"kind"`
	// Sections are the spec sections the case covers, such as "§13.3".
	Sections []string `json:"sections"`
	// Problems are the spec plan's problems the case guards against.
	Problems []string `json:"problems"`
	// Summary says what the test sets up and what it must find.
	Summary string `json:"summary"`
	// Only, when set, limits the case to ports that offer one of these scopes.
	Only []string `json:"only,omitempty"`
	// Model is the TLA-ID model a replay case came from, if any.
	Model string `json:"model,omitempty"`
	// BugConfigs are the model's bug configs the replay case replays.
	BugConfigs []string `json:"bug_configs,omitempty"`
	// File is the replay case's steps, relative to spec/cases/, if written out.
	File string `json:"file,omitempty"`
}

// Area returns the part of the ID before the dot, such as "saga-store".
func (c Case) Area() string {
	area, _, _ := strings.Cut(c.ID, ".")
	return area
}

// AppliesTo reports whether a port that offers the given scopes must test the
// case: always when the case has no Only, else when it offers one of them.
func (c Case) AppliesTo(offers []string) bool {
	if len(c.Only) == 0 {
		return true
	}
	for _, o := range c.Only {
		for _, have := range offers {
			if o == have {
				return true
			}
		}
	}
	return false
}

// ReadCaseList decodes a case list.
func ReadCaseList(r io.Reader) (CaseList, error) {
	var list CaseList
	if err := json.NewDecoder(r).Decode(&list); err != nil {
		return CaseList{}, fmt.Errorf("tarotest: reading the case list: %w", err)
	}
	if len(list.Cases) == 0 {
		return CaseList{}, errors.New("tarotest: the case list has no cases")
	}
	return list, nil
}

// errNoCaseList means no directory from the start up to the file system root
// holds [CaseListPath].
var errNoCaseList = errors.New("tarotest: no " + CaseListPath + " in this directory or above it")

// findCaseList looks for [CaseListPath] in dir and each directory above it.
// It returns the list and the directory that holds spec/, the repository root.
func findCaseList(dir string) (CaseList, string, error) {
	dir, err := filepath.Abs(dir)
	if err != nil {
		return CaseList{}, "", err
	}
	for {
		f, err := os.Open(filepath.Join(dir, filepath.FromSlash(CaseListPath)))
		if err == nil {
			list, err := ReadCaseList(f)
			f.Close()
			return list, dir, err
		}
		if !errors.Is(err, fs.ErrNotExist) {
			return CaseList{}, "", err
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return CaseList{}, "", errNoCaseList
		}
		dir = parent
	}
}

var caseIDPattern = regexp.MustCompile(`^[a-z0-9]+(-[a-z0-9]+)*\.[a-z0-9]+(-[a-z0-9]+)*$`)

// caseIDsIn returns the case IDs a subtest name names. A test names its cases
// by giving t.Run their IDs as its name, separated by spaces when there are
// several. A word counts as an ID when it has the ID's form and its area is one
// of the list's areas, so a name such as "v1.0" is not taken for a case.
func caseIDsIn(name string, areas map[string]bool) []string {
	var ids []string
	for _, word := range strings.Fields(name) {
		area, _, _ := strings.Cut(word, ".")
		if caseIDPattern.MatchString(word) && areas[area] {
			ids = append(ids, word)
		}
	}
	return ids
}

// scanTestedCases parses every Go file under root and returns the case IDs
// that a call of a method named Run (t.Run on a *testing.T or a [T]) names
// with a string literal as its first argument, each with where it is named.
// It skips spec/, and directories whose names start with "." or "_" or are
// "testdata" or "node_modules", as the go command does.
func scanTestedCases(root string, areas map[string]bool) (map[string][]string, error) {
	tested := map[string][]string{}
	fset := token.NewFileSet()
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		name := d.Name()
		if d.IsDir() {
			if path != root && (name == "spec" && filepath.Dir(path) == root ||
				strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_") ||
				name == "testdata" || name == "node_modules") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(name, ".go") {
			return nil
		}
		file, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		ast.Inspect(file, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok || len(call.Args) == 0 {
				return true
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok || sel.Sel.Name != "Run" {
				return true
			}
			lit, ok := call.Args[0].(*ast.BasicLit)
			if !ok || lit.Kind != token.STRING {
				return true
			}
			s, err := strconv.Unquote(lit.Value)
			if err != nil {
				return true
			}
			for _, id := range caseIDsIn(s, areas) {
				pos := fset.Position(lit.Pos())
				rel, _ := filepath.Rel(root, pos.Filename)
				tested[id] = append(tested[id], fmt.Sprintf("%s:%d", filepath.ToSlash(rel), pos.Line))
			}
			return true
		})
		return nil
	})
	return tested, err
}

// CheckCases compares the case IDs a port's tests name with the list, as the
// spec's cases/check.py does, and returns one line per problem, sorted:
//
//   - a test names a case that isn't in the list;
//   - a case that applies to a port offering offers has no test and isn't in
//     pending;
//   - a case in pending has a test (take it out of pending);
//   - pending names a case that isn't in the list.
//
// tested maps each named ID to where it is named; pending maps a case not yet
// tested to the step of this port's plan that will test it.
func CheckCases(list CaseList, tested map[string][]string, offers []string, pending map[string]string) []string {
	listed := map[string]Case{}
	for _, c := range list.Cases {
		listed[c.ID] = c
	}
	var problems []string
	for id, where := range tested {
		if _, ok := listed[id]; !ok {
			problems = append(problems, fmt.Sprintf("%s: a test names it (%s), but it isn't in cases.json", id, strings.Join(where, ", ")))
		}
	}
	for id, step := range pending {
		if _, ok := listed[id]; !ok {
			problems = append(problems, fmt.Sprintf("%s: pending for Step %s, but it isn't in cases.json", id, step))
		} else if where, ok := tested[id]; ok {
			problems = append(problems, fmt.Sprintf("%s: tested (%s), so take it out of the pending list", id, strings.Join(where, ", ")))
		}
	}
	for _, c := range list.Cases {
		_, isTested := tested[c.ID]
		_, isPending := pending[c.ID]
		if c.AppliesTo(offers) && !isTested && !isPending {
			problems = append(problems, fmt.Sprintf("%s: no test (%s)", c.ID, strings.Join(c.Sections, ", ")))
		}
	}
	sort.Strings(problems)
	return problems
}

// pendingSteps lists, by the step of docs/IMPLEMENTATION_PLAN.md that will
// test them, the cases of the spec's list that no test names yet. A step that
// adds a case's test takes the case out of here; [RunAll] fails while a case
// is both tested and listed here.
var pendingSteps = map[string][]string{
	"4.14": {"errors.categories", "errors.unknown-error-retried"},
	"4.15": {"event-store.load-by-ids"},
	"4.16": {
		"envelope.invalid-ids-rejected", "envelope.context-enriches-events", "envelope.nested-scope-restores-context",
		"event-store.append-and-load-stream", "event-store.stale-append-conflicts", "event-store.new-stream-race-conflicts",
		"event-store.positions-follow-versions", "event-store.load-all-by-position", "event-store.load-stream-after-event",
		"event-store.load-by-correlation-id", "event-store.subscriptions",
		"snapshot-store.save-upserts", "snapshot-store.load-latest-and-at-version", "snapshot-store.delete-before",
		"saga-store.new-saga-version-1", "saga-store.new-saga-exists-conflicts", "saga-store.stale-save-conflicts",
		"saga-store.save-bumps-version", "saga-store.complete-and-fail-bump-version", "saga-store.compensations-round-trip",
		"saga-store.load-timed-out", "saga-store.load-by-status-ordered",
		"processed-events.mark-idempotent", "processed-events.delete-by-handler",
		"command-idempotency.result-stored", "command-idempotency.first-result-kept", "command-idempotency.delete-old",
		"dead-letters.write-and-read", "dead-letters.ids-never-reused",
		"unit-of-work.commit-atomic", "unit-of-work.rollback-discards", "unit-of-work.nested-begin-joins",
		"unit-of-work.reads-own-writes",
	},
	"4.17": {"saga-store.versioned-fail-conflicts"},
	"5.3":  {"repository.snapshot-failure-falls-back"},
	"6.4": {
		"pipeline.strong-all-or-nothing", "pipeline.eventual-one-write", "pipeline.eventual-publish-after-commit",
		"pipeline.mark-race-is-duplicate", "pipeline.repeat-answers-duplicate", "pipeline.retry-on-conflict",
		"pipeline.no-retry-on-domain-error", "pipeline.nested-joins-unit-of-work", "pipeline.nested-conflict-reruns-outer",
		"pipeline.nested-mark-in-unit",
		"replay.p3-crash-between-append-and-mark", "replay.p5-retry-after-lost-answer",
	},
	"7.3": {
		"ids.saga-command-vector", "ids.compensation-command-vector", "ids.late-step-command-vector",
		"ids.saga-command-id-replaced",
	},
	"7.5": {
		"envelope.saga-command-envelope",
		"saga.starts-with-version-1", "saga.no-start-skips", "saga.state-machine", "saga.early-event-retryable",
		"saga.early-event-window", "saga.save-and-mark-one-write", "saga.mark-rejected-is-repeat", "saga.conflict-reloads",
		"saga.ends-in-the-save", "saga.compensation-one-entry-per-save", "saga.compensation-resumes",
		"saga.empty-stack-fails", "saga.unknown-compensation-invalid", "saga.factory-gets-state-at-pop",
		"saga.late-step-held", "saga.late-step-undone", "saga.strong-saves-before-dispatch",
		"saga.strong-early-fails-command",
	},
	"8.1": {
		"catch-up.reads-by-position", "catch-up.advance-forward-only", "catch-up.retryable-stops",
		"catch-up.non-retryable-skips",
	},
	"8.3": {"dead-letters.replay"},
	"8.7": {
		"catch-up.moves-past-dead-lettered-early", "saga.rebuild-dispatches-nothing",
		"timeout.claims-first", "timeout.claim-conflict-dropped", "timeout.throw-leaves-saga",
		"timeout.no-handler-versioned-fail", "timeout.event-fields",
		"replay.p1-two-events-one-saga", "replay.p2-crash-after-dispatch", "replay.p4-commit-out-of-id-order",
		"replay.p7-compensate-loaded-saga", "replay.p8-resumed-compensation", "replay.p9-failure-overtakes-save",
		"replay.p10-crash-between-save-and-mark", "replay.p11-timeout-after-complete",
		"replay.p12-late-event-during-claim", "replay.p13-late-event-while-compensating",
		"replay.p14-late-event-after-failed", "replay.p15-nested-command-rolled-back", "replay.p16-nested-conflict",
		"replay.p17-nested-mark-rolled-back", "replay.p18-strong-saga-next-step",
		"replay.p19-early-event-never-unblocked",
	},
	"9.2": {"saga.steps-undeclared-fails-build"},
	"9.4": {"queue-consumer.retry-or-dead-letter"},
	"9.5": {
		"http.processed-answer", "http.duplicate-answer", "http.invalid-command-id", "http.health",
		"http.error-body",
	},
	"A.2": {"schema.matches-columns-json"},
	"A.4": {
		"event-store.unpositioned-not-read", "sequencer.positions-in-commit-order", "sequencer.overlapping-runs",
	},
	"B.1": {
		"leases.acquire-free", "leases.acquire-held-refused", "leases.acquire-expired", "leases.renew-lost",
		"leases.release",
	},
	"B.2": {"wake-up-bus.one-message-per-correlation", "wake-up-bus.worker-loads-by-id"},
}

// pending returns [pendingSteps] as a map from case ID to step.
func pending() map[string]string {
	m := map[string]string{}
	for step, ids := range pendingSteps {
		for _, id := range ids {
			m[id] = step
		}
	}
	return m
}

// checkCaseCoverage is the case check [RunAll] runs: it finds the case list
// above the working directory, scans the repository it belongs to, and fails
// t for each problem [CheckCases] reports. The Go port offers every scope of
// the list (it has the PostgreSQL provider and the SQS wake-up bus), so every
// case applies. With no list to find, as inside workerd, it logs and passes.
func checkCaseCoverage(t T) {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Logf("case list not checked: %v", err)
		return
	}
	list, root, err := findCaseList(wd)
	if errors.Is(err, errNoCaseList) {
		t.Logf("case list not checked: %v", err)
		return
	}
	if err != nil {
		t.Fatalf("%v", err)
	}
	areas := map[string]bool{}
	for _, c := range list.Cases {
		areas[c.Area()] = true
	}
	tested, err := scanTestedCases(root, areas)
	if err != nil {
		t.Fatalf("scanning the tests for case IDs: %v", err)
	}
	offers := make([]string, 0, len(list.Only))
	for scope := range list.Only {
		offers = append(offers, scope)
	}
	for _, p := range CheckCases(list, tested, offers, pending()) {
		t.Errorf("%s", p)
	}
}
