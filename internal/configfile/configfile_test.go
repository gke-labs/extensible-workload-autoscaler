package configfile

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	// Any message works: the tests use PolicyId for its string fields.
	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/log/logtest"
)

// validate rejects the name "invalid".
func validate(id *pb.PolicyId) error {
	if id.GetName() == "invalid" {
		return errors.New("invalid name")
	}
	return nil
}

func writeConfig(t *testing.T, path, contents string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
		t.Fatalf("Failed to write the config: %v", err)
	}
}

func TestParse(t *testing.T) {
	for _, tc := range []struct {
		name     string
		data     string
		wantName string
		wantErr  bool
	}{
		{name: "empty", data: ""},
		{name: "only a comment", data: "# Nothing.\n"},
		{name: "yaml", data: "name: web\nclusterName: one\n", wantName: "web"},
		{name: "json", data: `{"name": "web", "cluster_name": "one"}`, wantName: "web"},
		{name: "unknown field", data: "name: web\nnope: 1\n", wantName: "web"},
		{name: "wrong type", data: "name: [a]\n", wantErr: true},
		{name: "not yaml", data: "a: [\n", wantErr: true},
		{name: "invalid", data: "name: invalid\n", wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := Parse([]byte(tc.data), validate)
			if gotErr := err != nil; gotErr != tc.wantErr {
				t.Fatalf("Parse() error = %v, want error %v", err, tc.wantErr)
			}
			if err == nil && got.GetName() != tc.wantName {
				t.Errorf("Parse() name = %q, want %q", got.GetName(), tc.wantName)
			}
		})
	}
}

func TestLoad(t *testing.T) {
	t.Run("no path", func(t *testing.T) {
		if _, err := Load("", validate); err == nil {
			t.Error("Load() succeeded, want an error")
		}
	})

	t.Run("file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "config.yaml")
		writeConfig(t, path, "name: web\n")
		f, err := Load(path, validate)
		if err != nil {
			t.Fatalf("Load() = %v", err)
		}
		if got := f.Current().GetName(); got != "web" {
			t.Errorf("Current() name = %q, want %q", got, "web")
		}
	})

	t.Run("invalid config", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "config.yaml")
		writeConfig(t, path, "name: invalid\n")
		if _, err := Load(path, validate); err == nil {
			t.Error("Load() succeeded, want an error")
		}
	})

	t.Run("missing file", func(t *testing.T) {
		if _, err := Load(filepath.Join(t.TempDir(), "nope.yaml"), validate); err == nil {
			t.Error("Load() succeeded, want an error")
		}
	})
}

func TestReload(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	writeConfig(t, path, "name: one\n")
	f, err := Load(path, validate)
	if err != nil {
		t.Fatalf("Load() = %v", err)
	}
	// The steps run in order, each on the config left by the previous ones.
	for _, step := range []struct {
		name string
		// contents of the file before the reload, or "" to delete it.
		contents     string
		wantReplaced bool
		wantName     string
	}{
		{name: "unchanged file", contents: "name: one\n", wantName: "one"},
		{name: "valid change", contents: "name: two\nnamespace: prod\n", wantReplaced: true, wantName: "two"},
		{name: "file change without a config change", contents: "# A comment.\nnamespace: prod\nname: two\n", wantName: "two"},
		{name: "invalid change keeps the current config", contents: "name: invalid\n", wantName: "two"},
		{name: "reverting an invalid change", contents: "name: two\nnamespace: prod\n", wantName: "two"},
		{name: "missing file keeps the current config", wantName: "two"},
	} {
		t.Run(step.name, func(t *testing.T) {
			if step.contents == "" {
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
			} else {
				writeConfig(t, path, step.contents)
			}
			before := f.Current()
			f.Reload()
			if replaced := f.Current() != before; replaced != step.wantReplaced {
				t.Errorf("Config replaced = %v, want %v", replaced, step.wantReplaced)
			}
			if got := f.Current().GetName(); got != step.wantName {
				t.Errorf("Current() name = %q, want %q", got, step.wantName)
			}
		})
	}
}

// TestReloadFollowsConfigMapSwap checks that a reload sees an update made the
// way kubelet updates a mounted ConfigMap: by swapping the ..data symlink.
func TestReloadFollowsConfigMapSwap(t *testing.T) {
	dir := t.TempDir()
	for name, contents := range map[string]string{"v1": "name: one\n", "v2": "name: two\n"} {
		if err := os.Mkdir(filepath.Join(dir, name), 0o700); err != nil {
			t.Fatal(err)
		}
		writeConfig(t, filepath.Join(dir, name, "config.yaml"), contents)
	}
	if err := os.Symlink("v1", filepath.Join(dir, "..data")); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "config.yaml")
	if err := os.Symlink(filepath.Join("..data", "config.yaml"), path); err != nil {
		t.Fatal(err)
	}

	f, err := Load(path, validate)
	if err != nil {
		t.Fatalf("Load() = %v", err)
	}

	// Swap ..data atomically, as kubelet does.
	if err := os.Symlink("v2", filepath.Join(dir, "..data_tmp")); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(dir, "..data_tmp"), filepath.Join(dir, "..data")); err != nil {
		t.Fatal(err)
	}
	f.Reload()
	if got := f.Current().GetName(); got != "two" {
		t.Errorf("Current() name = %q, want %q", got, "two")
	}
}

func TestParseWarnsAboutUnknownFields(t *testing.T) {
	logs, cancel := logtest.InitRecording()
	defer cancel()

	if _, err := Parse([]byte("name: web\n"), validate); err != nil {
		t.Fatalf("Parse() = %v", err)
	}
	if got := logs.Lines(); len(got) != 0 {
		t.Errorf("Parse() of known fields logged %q, want nothing", got)
	}
	if _, err := Parse([]byte("name: web\nnope: 1\n"), validate); err != nil {
		t.Fatalf("Parse() = %v", err)
	}
	if got := strings.Join(logs.Lines(), "\n"); !strings.Contains(got, "nope") {
		t.Errorf("Parse() logged %q, want a warning about nope", got)
	}
}

func TestReloadConcurrent(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	writeConfig(t, path, "name: initial\n")

	f, err := Load(path, validate)
	if err != nil {
		t.Fatalf("Load(%q) = %v, want nil", path, err)
	}

	var wg sync.WaitGroup
	// Concurrent readers.
	for range 4 {
		wg.Go(func() {
			for range 50 {
				if got := f.Current().GetName(); got == "" {
					t.Errorf("Current().GetName() = %q, want non-empty", got)
				}
			}
		})
	}
	// Concurrent reloaders.
	for range 4 {
		wg.Go(func() {
			for range 50 {
				f.Reload()
			}
		})
	}
	// Concurrent atomic file updates.
	for i := range 20 {
		tmp := filepath.Join(dir, fmt.Sprintf("config-%d.yaml", i))
		writeConfig(t, tmp, fmt.Sprintf("name: v%d\n", i))
		if err := os.Rename(tmp, path); err != nil {
			t.Fatalf("os.Rename(%q, %q) = %v, want nil", tmp, path, err)
		}
	}
	wg.Wait()

	tmp := filepath.Join(dir, "config-final.yaml")
	writeConfig(t, tmp, "name: final\n")
	if err := os.Rename(tmp, path); err != nil {
		t.Fatalf("os.Rename(%q, %q) = %v, want nil", tmp, path, err)
	}
	f.Reload()

	if got, want := f.Current().GetName(), "final"; got != want {
		t.Errorf("Current().GetName() = %q, want %q", got, want)
	}
}

func TestCheckPositiveDuration(t *testing.T) {
	for _, tc := range []struct {
		d       *durationpb.Duration
		wantErr bool
	}{
		{d: durationpb.New(time.Second)},
		{d: durationpb.New(0), wantErr: true},
		{d: durationpb.New(-time.Second), wantErr: true},
		{d: &durationpb.Duration{Seconds: 1, Nanos: -1}, wantErr: true},
	} {
		if err := CheckPositiveDuration(tc.d); (err != nil) != tc.wantErr {
			t.Errorf("CheckPositiveDuration(%v) error = %v, want error %v", tc.d, err, tc.wantErr)
		}
	}
}
