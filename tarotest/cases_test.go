package tarotest

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestTheSpecCaseListReads(t *testing.T) {
	list, root, err := findCaseList(".")
	if err != nil {
		t.Fatal(err)
	}
	if want, _ := filepath.Abs(".."); root != want {
		t.Errorf("root = %s, want %s", root, want)
	}
	if list.Version != "2.1.1" || len(list.Cases) < 100 {
		t.Errorf("version %q with %d cases", list.Version, len(list.Cases))
	}
	for _, c := range list.Cases {
		if !caseIDPattern.MatchString(c.ID) || (c.Kind != "contract" && c.Kind != "replay") || len(c.Sections) == 0 {
			t.Errorf("malformed case %+v", c)
		}
	}
	if _, ok := list.Only["sequencer"]; !ok {
		t.Errorf("only = %v", list.Only)
	}
}

// The repository's own tests pass the check RunAll runs.
func TestTheRepositoryCoversTheCaseList(t *testing.T) {
	r := NewRecorder()
	r.Run("Cases", checkCaseCoverage)
	for _, f := range r.Failures() {
		t.Error(f)
	}
}

func TestPendingStepsNameEachCaseOnce(t *testing.T) {
	seen := map[string]string{}
	for step, ids := range pendingSteps {
		for _, id := range ids {
			if other, ok := seen[id]; ok {
				t.Errorf("%s pending for Steps %s and %s", id, other, step)
			}
			seen[id] = step
		}
	}
}

func TestReadCaseListRejectsBadInput(t *testing.T) {
	for _, in := range []string{"", "[", `{"cases": []}`, `{"cases": 1}`} {
		if _, err := ReadCaseList(strings.NewReader(in)); err == nil {
			t.Errorf("%q accepted", in)
		}
	}
}

func TestAppliesTo(t *testing.T) {
	every := Case{ID: "a.b"}
	pg := Case{ID: "a.c", Only: []string{"sequencer"}}
	if !every.AppliesTo(nil) || pg.AppliesTo(nil) || pg.AppliesTo([]string{"wake-up-bus"}) || !pg.AppliesTo([]string{"wake-up-bus", "sequencer"}) {
		t.Error("AppliesTo")
	}
	if every.Area() != "a" {
		t.Errorf("area %q", every.Area())
	}
}

func TestCaseIDsIn(t *testing.T) {
	areas := map[string]bool{"saga": true, "event-store": true}
	for name, want := range map[string][]string{
		"saga.no-start-skips":                           {"saga.no-start-skips"},
		"saga.no-start-skips event-store.subscriptions": {"saga.no-start-skips", "event-store.subscriptions"},
		"v1.0":                  nil,
		"other.case":            nil,
		"Saga.NoStart":          nil,
		"saga.no_start":         nil,
		"EventStore":            nil,
		"saga.x and some words": nil,
		"saga.x other.case":     nil,
	} {
		if got := caseIDsIn(name, areas); !reflect.DeepEqual(got, want) {
			t.Errorf("%q: %q, want %q", name, got, want)
		}
	}
}

func TestCheckCases(t *testing.T) {
	list := CaseList{
		Only: map[string]string{"sequencer": "…"},
		Cases: []Case{
			{ID: "a.tested", Sections: []string{"§1"}},
			{ID: "a.missing", Sections: []string{"§2", "§3"}},
			{ID: "a.pending", Sections: []string{"§4"}},
			{ID: "a.pending-and-tested", Sections: []string{"§5"}},
			{ID: "a.scoped", Sections: []string{"§6"}, Only: []string{"sequencer"}},
		},
	}
	tested := map[string][]string{
		"a.tested":             {"x_test.go:1"},
		"a.pending-and-tested": {"y_test.go:2"},
		"a.unknown":            {"z_test.go:3", "z_test.go:9"},
	}
	pending := map[string]string{"a.pending": "6.4", "a.pending-and-tested": "7.5", "a.gone": "8.1"}

	got := CheckCases(list, tested, nil, pending)
	want := []string{
		"a.gone: pending for Step 8.1, but it isn't in cases.json",
		"a.missing: no test (§2, §3)",
		"a.pending-and-tested: tested (y_test.go:2), so take it out of the pending list",
		"a.unknown: a test names it (z_test.go:3, z_test.go:9), but it isn't in cases.json",
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}

	got = CheckCases(list, tested, []string{"sequencer"}, pending)
	if len(got) != 5 || got[3] != "a.scoped: no test (§6)" {
		t.Errorf("offering sequencer: %q", got)
	}
}

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestScanTestedCases(t *testing.T) {
	root := t.TempDir()
	writeFile(t, filepath.Join(root, "a_test.go"), `package a

func TestA(t *testing.T) {
	t.Run("saga.one", func(t *testing.T) {})
	t.Run("saga.two event-store.three", func(t *testing.T) {})
	t.Run("Plain", func(t *testing.T) {})
	t.Run(name, func(t *testing.T) {})
	t.Run(`+"`saga.raw`"+`, func(t *testing.T) {})
	s.Run("saga.one")
	each("saga.helper", f)
	t.Log("saga.one is mentioned in a message")
	t.Log(x, "saga.second-argument")
}
`)
	writeFile(t, filepath.Join(root, "sub", "b.go"), "package sub\n\nfunc f(t T) { t.Run(\"saga.nested\", nil) }\n")
	writeFile(t, filepath.Join(root, "spec", "c.go"), "package spec\n\nfunc f(t T) { t.Run(\"saga.in-spec\", nil) }\n")
	writeFile(t, filepath.Join(root, "sub", "spec", "d.go"), "package spec\n\nfunc f(t T) { t.Run(\"saga.deeper-spec\", nil) }\n")
	writeFile(t, filepath.Join(root, "testdata", "e.go"), "package x\n\nfunc f(t T) { t.Run(\"saga.testdata\", nil) }\n")
	writeFile(t, filepath.Join(root, ".hidden", "f.go"), "package x\n\nfunc f(t T) { t.Run(\"saga.hidden\", nil) }\n")
	writeFile(t, filepath.Join(root, "notes.txt"), `t.Run("saga.text", nil)`)

	got, err := scanTestedCases(root, map[string]bool{"saga": true, "event-store": true})
	if err != nil {
		t.Fatal(err)
	}
	want := map[string][]string{
		"saga.one":          {"a_test.go:4", "a_test.go:9"},
		"saga.two":          {"a_test.go:5"},
		"event-store.three": {"a_test.go:5"},
		"saga.raw":          {"a_test.go:8"},
		"saga.helper":       {"a_test.go:10"},
		"saga.nested":       {"sub/b.go:3"},
		"saga.deeper-spec":  {"sub/spec/d.go:3"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %v\nwant %v", got, want)
	}

	writeFile(t, filepath.Join(root, "broken.go"), "package a\n\nfunc {")
	if _, err := scanTestedCases(root, map[string]bool{"saga": true}); err == nil {
		t.Error("a file that doesn't parse was accepted")
	}
}

func TestFindCaseList(t *testing.T) {
	root := t.TempDir()
	writeFile(t, filepath.Join(root, "spec", "cases", "cases.json"), `{"version": "9.9.9", "cases": [{"id": "a.b", "kind": "contract", "sections": ["§1"]}]}`)
	deep := filepath.Join(root, "x", "y")
	if err := os.MkdirAll(deep, 0o755); err != nil {
		t.Fatal(err)
	}
	list, found, err := findCaseList(deep)
	if err != nil || found != root || list.Version != "9.9.9" || len(list.Cases) != 1 {
		t.Errorf("list %+v at %s, %v", list, found, err)
	}

	empty := t.TempDir()
	// Nothing above a temporary directory should hold a case list.
	if _, _, err := findCaseList(empty); !errors.Is(err, errNoCaseList) {
		t.Errorf("findCaseList(%s): %v", empty, err)
	}

	writeFile(t, filepath.Join(root, "spec", "cases", "cases.json"), "{")
	if _, _, err := findCaseList(deep); err == nil || errors.Is(err, errNoCaseList) {
		t.Errorf("a broken list: %v", err)
	}
}
