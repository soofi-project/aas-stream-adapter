package scanner

import (
	"bytes"
	"log"
	"log/slog"
	"reflect"
	"strings"
	"testing"

	"github.com/soofi-project/aas-stream-adapter/internal/aasref"
)

// captureDefaultLog routes slog.Default to a buffer for the test's duration.
// slog.SetDefault also redirects the standard log package, and restoring the
// built-in default logger does not undo that, so log's writer and flags are
// restored explicitly.
func captureDefaultLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	prev, prevOut, prevFlags := slog.Default(), log.Writer(), log.Flags()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() {
		slog.SetDefault(prev)
		log.SetOutput(prevOut)
		log.SetFlags(prevFlags)
	})
	return &buf
}

// A BEE inside an Operation variable is not visited, and the walk does not
// warn about it: Operation is a known element whose variables are not
// descended on any discovery path.
func TestWalkBasicEventElements_IgnoresOperationVariables(t *testing.T) {
	buf := captureDefaultLog(t)
	bee := map[string]any{"modelType": "BasicEventElement", "idShort": "OpBEE"}
	elems := []any{
		map[string]any{"modelType": "Operation", "idShort": "Op",
			"inputVariables":    []any{map[string]any{"value": bee}},
			"outputVariables":   []any{map[string]any{"value": bee}},
			"inoutputVariables": []any{map[string]any{"value": bee}},
		},
	}
	if got := beePaths(elems); len(got) != 0 {
		t.Fatalf("visited %v, want nothing", got)
	}
	if buf.Len() != 0 {
		t.Errorf("unexpected warning: %s", buf)
	}
}

// An element whose modelType cdc could not classify but which carries a
// container-shaped array may hide BEEs, so the walk warns instead of skipping
// silently. A leaf without such an array stays quiet.
func TestWalkBasicEventElements_WarnsOnUnknownContainerShape(t *testing.T) {
	cases := []struct {
		name string
		elem map[string]any
		want string
	}{
		{"value array", map[string]any{"idShort": "X", "modelType": "RenamedCollection", "value": []any{}}, "carries a value array"},
		{"statements array", map[string]any{"idShort": "Y", "statements": []any{}}, "carries a statements array"},
		{"leaf", map[string]any{"idShort": "Z", "modelType": "Unknown", "value": "42"}, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			buf := captureDefaultLog(t)
			if got := beePaths([]any{c.elem}); len(got) != 0 {
				t.Fatalf("visited %v, want nothing", got)
			}
			if c.want == "" {
				if buf.Len() != 0 {
					t.Errorf("unexpected warning: %s", buf)
				}
				return
			}
			if !strings.Contains(buf.String(), c.want) {
				t.Errorf("log %q does not contain %q", buf, c.want)
			}
		})
	}
}

// Malformed list shapes are skipped without a panic: a list whose value is
// not an array, and items that are not objects. The surviving item keeps its
// position, because the index is its place in the stored array.
func TestWalkBasicEventElements_MalformedListShapes(t *testing.T) {
	elems := []any{
		map[string]any{"modelType": "SubmodelElementList", "idShort": "NotArray", "value": "x"},
		map[string]any{"modelType": "SubmodelElementList", "idShort": "L", "value": []any{
			"not an object",
			map[string]any{"modelType": "BasicEventElement"},
		}},
		"not an object either",
	}
	got := map[string][]aasref.Key{}
	walkBasicEventElements(elems, "", nil, func(path string, keys []aasref.Key, _ map[string]any, _ any) {
		got[path] = keys
	})
	want := map[string][]aasref.Key{
		"L[1]": {{Type: "SubmodelElementList", Value: "L"}, {Type: "BasicEventElement", Value: "1"}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("visited %v, want %v", got, want)
	}
}

// An element without modelType is keyed with the abstract SubmodelElement
// type, the same fallback the live stream uses for an unclassified element.
func TestMapKeyType_FallsBackToSubmodelElement(t *testing.T) {
	if got := mapKeyType(map[string]any{}); got != aasref.GenericSubmodelElementKeyType {
		t.Errorf("mapKeyType(no modelType) = %q, want %q", got, aasref.GenericSubmodelElementKeyType)
	}
	if got := mapKeyType(map[string]any{"modelType": "Entity"}); got != "Entity" {
		t.Errorf("mapKeyType(Entity) = %q, want Entity", got)
	}
}
