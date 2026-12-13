//go:build ticktrace

package check

import (
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/leonardomso/tick/internal/trace"
)

// noVerdict is the exit status of everystate when it gives up, because too many
// states match a run. It has then found no mistake.
const noVerdict = 22

// Conforms fails the test unless the model in models/dir allows the steps. args
// go to everystate, such as "-hidden", "2". The last one is the .tla file. Call
// it outside a bubble, because it starts a process.
func Conforms(t *testing.T, dir string, steps []trace.Event, args ...string) {
	t.Helper()
	if len(steps) == 0 {
		t.Fatal("recorded no steps")
	}
	file := filepath.Join(t.TempDir(), "run.jsonl")
	f, err := os.Create(file)
	Nil(t, err)
	enc := json.NewEncoder(f)
	for _, s := range steps {
		Nil(t, enc.Encode(s))
	}
	Nil(t, f.Close())
	_, here, _, _ := runtime.Caller(0)
	cmd := exec.CommandContext(t.Context(), "everystate", append([]string{"conform", "-trace", file}, args...)...)
	cmd.Dir = filepath.Join(filepath.Dir(here), "..", "..", "models", dir)
	out, err := cmd.CombinedOutput()
	if exit, ok := errors.AsType[*exec.ExitError](err); ok && exit.ExitCode() == noVerdict {
		t.Skipf("no verdict: too many states of models/%s match the run", dir)
	}
	if err != nil {
		t.Fatalf("the run does not conform to models/%s: %v\n%s", dir, err, out)
	}
}
