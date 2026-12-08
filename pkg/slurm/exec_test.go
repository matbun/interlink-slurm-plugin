package slurm

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	vkapi "github.com/virtual-kubelet/virtual-kubelet/node/api"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/remotecommand"
	utilexec "k8s.io/utils/exec"
)

const (
	execShell   = "/bin/sh"
	execTrue    = "/bin/true"
	execEcho    = "echo"
	execContain = "--containall"
	execLsQuery = "namespace=ns&pod=uid-1&container=main&command=ls&output=1"
)

type nopCloser struct{ io.Writer }

func (nopCloser) Close() error { return nil }

type fakeAttach struct {
	in     io.Reader
	out    *bytes.Buffer
	tty    bool
	resize chan vkapi.TermSize
}

func (f *fakeAttach) Stdin() io.Reader              { return f.in }
func (f *fakeAttach) Stdout() io.WriteCloser        { return nopCloser{f.out} }
func (f *fakeAttach) Stderr() io.WriteCloser        { return nopCloser{f.out} }
func (f *fakeAttach) TTY() bool                     { return f.tty }
func (f *fakeAttach) Resize() <-chan vkapi.TermSize { return f.resize }

// The exec script runs the container's runtime command in the job's
// directory, with exec in place of run and the command given last.
func TestWriteExecScript(t *testing.T) {
	dir := t.TempDir()
	cfg := SlurmConfig{ContainerRuntime: singularityRuntime, ExecPrefix: []string{"/opt/shims/node-exec"}, Commandprefix: "module load singularity"}
	rc := []string{singularityRuntime, "run", execContain, "", "--env-file /w/main.env", "--bind /w/a:/a", "docker://python:3.11"}
	if err := writeExecScript(cfg, dir, "/w", "main", rc); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(filepath.Join(dir, "exec-main.sh"))
	if err != nil {
		t.Fatal(err)
	}
	want := "\ncd /w || exit 1\nmodule load singularity\nexec singularity exec --containall  --env-file /w/main.env --bind /w/a:/a docker://python:3.11 \"$@\"\n"
	if !strings.Contains(string(b), want) {
		t.Errorf("script %q lacks %q", b, want)
	}
	// no ExecPrefix: no script
	other := t.TempDir()
	if err := writeExecScript(SlurmConfig{}, other, "/w", "main", rc); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(other, "exec-main.sh")); err == nil {
		t.Error("a script without ExecPrefix")
	}
}

// The prefix gets the node and one shell line that runs the command through
// the script; the exec's stdin reaches it, and its exit code is the command's.
func TestRunExec(t *testing.T) {
	h := &SidecarHandler{Config: SlurmConfig{ExecPrefix: []string{execShell, "-c", `echo "node=$1 tty=$EXEC_TTY"; echo "$2"; cat`, "sh"}}}
	f := &fakeAttach{in: strings.NewReader("from stdin\n"), out: &bytes.Buffer{}}
	if err := h.runExec(context.Background(), "node1", "/d/ns-uid/exec-main.sh", []string{execEcho, "hi there"}, f); err != nil {
		t.Fatal(err)
	}
	if want := "node=node1 tty=0\nexec bash /d/ns-uid/exec-main.sh echo 'hi there'\nfrom stdin\n"; f.out.String() != want {
		t.Errorf("output %q, want %q", f.out.String(), want)
	}
	// a terminal: EXEC_TTY=1 and its first size set before the command
	f = &fakeAttach{out: &bytes.Buffer{}, tty: true, resize: make(chan vkapi.TermSize, 1)}
	f.resize <- vkapi.TermSize{Width: 120, Height: 40}
	if err := h.runExec(context.Background(), "n1", "/s.sh", []string{"bash"}, f); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(f.out.String(), "tty=1\nstty cols 120 rows 40 2>/dev/null; exec bash /s.sh bash\n") {
		t.Errorf("tty output %q", f.out.String())
	}
	h.Config.ExecPrefix = []string{execShell, "-c", "exit 3", "sh"}
	err := h.runExec(context.Background(), "n1", "/s.sh", []string{"false"}, &fakeAttach{out: &bytes.Buffer{}})
	var code utilexec.CodeExitError
	if !errors.As(err, &code) || code.Code != 3 {
		t.Errorf("err %v, want exit code 3", err)
	}
}

// writeExecPod lays out what a job submitted with ExecPrefix leaves in the
// pod's files directory: the exec script and, once the job runs, the compute
// node in its working directory.
func writeExecPod(t *testing.T, dataRoot, workDir, node, script string) {
	t.Helper()
	dir := dataRoot + "ns-uid-1"
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "exec-main.sh"), []byte(script), 0o700); err != nil { //nolint:gosec // the exec script is executable
		t.Fatal(err)
	}
	if workDir != "" {
		if err := os.WriteFile(filepath.Join(dir, "WorkDir.path"), []byte(workDir), 0o600); err != nil {
			t.Fatal(err)
		} else if err := os.MkdirAll(workDir, 0o755); err != nil {
			t.Fatal(err)
		}
	} else {
		workDir = dir
	}
	if node != "" {
		if err := os.WriteFile(filepath.Join(workDir, ComputeNodeFileName), []byte(node+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func TestExecHandlerRefuses(t *testing.T) {
	for _, tc := range []struct {
		name   string
		prefix []string
		query  string
		node   string
		script bool
		code   int
	}{
		{"no prefix", nil, execLsQuery, "n1", true, http.StatusNotImplemented},
		{"no container", []string{execTrue}, "namespace=ns&pod=uid-1&command=ls&output=1", "n1", true, http.StatusBadRequest},
		{"a name that is no Kubernetes name", []string{execTrue}, "namespace=ns&pod=uid-1;rm&container=main&command=ls&output=1", "n1", true, http.StatusBadRequest},
		{"no script", []string{execTrue}, execLsQuery, "n1", false, http.StatusNotFound},
		{"no node yet", []string{execTrue}, execLsQuery, "", true, http.StatusConflict},
		{"a node that is no host name", []string{execTrue}, execLsQuery, "n1;rm", true, http.StatusConflict},
	} {
		data := t.TempDir() + "/"
		if tc.script {
			writeExecPod(t, data, "", tc.node, "#!/bin/bash\n")
		}
		h := &SidecarHandler{Config: SlurmConfig{ExecPrefix: tc.prefix, DataRootFolder: data}}
		w := httptest.NewRecorder()
		h.ExecHandler(w, httptest.NewRequest(http.MethodPost, "/exec?"+tc.query, nil))
		if w.Code != tc.code {
			t.Errorf("%s: %d %q, want %d", tc.name, w.Code, w.Body.String(), tc.code)
		}
	}
}

// The node comes from the job's working directory, also when the pod chose
// another one than its files directory.
func TestExecTargetNode(t *testing.T) {
	data := t.TempDir() + "/"
	writeExecPod(t, data, t.TempDir()+"/job", "node7.cluster", "#!/bin/bash\n")
	h := &SidecarHandler{Config: SlurmConfig{ExecPrefix: []string{execTrue}, DataRootFolder: data}}
	script, node, code, msg := h.execTarget("ns", "uid-1", "main")
	if code != 0 || node != "node7.cluster" || script != data+"ns-uid-1/exec-main.sh" {
		t.Errorf("execTarget = %q, %q, %d %q", script, node, code, msg)
	}
}

// kubectl exec's protocol end to end: the command, its stdin, its output on
// the node ExecPrefix was given, and its exit code.
func TestExecHandlerStreams(t *testing.T) {
	data := t.TempDir() + "/"
	writeExecPod(t, data, "", "n1", "#!/bin/bash\necho \"in the container: $*\"\ncat\nexit 4\n")
	h := &SidecarHandler{Config: SlurmConfig{
		ExecPrefix:     []string{execShell, "-c", `echo "on $1"; eval "$2"`, "sh"},
		DataRootFolder: data,
	}}
	srv := httptest.NewServer(http.HandlerFunc(h.ExecHandler))
	defer srv.Close()
	u, err := url.Parse(srv.URL + "/exec?namespace=ns&pod=uid-1&container=main&command=echo&command=hi&input=1&output=1&error=1")
	if err != nil {
		t.Fatal(err)
	}
	executor, err := remotecommand.NewSPDYExecutor(&rest.Config{Host: srv.URL}, http.MethodPost, u)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var out, errOut bytes.Buffer
	err = executor.StreamWithContext(ctx, remotecommand.StreamOptions{Stdin: strings.NewReader("from stdin\n"), Stdout: &out, Stderr: &errOut})
	var code interface{ ExitStatus() int }
	if !errors.As(err, &code) || code.ExitStatus() != 4 {
		t.Errorf("err %v, want exit code 4", err)
	}
	if want := "on n1\nin the container: echo hi\nfrom stdin\n"; out.String() != want {
		t.Errorf("stdout %q, want %q (stderr %q)", out.String(), want, errOut.String())
	}
}

func TestPluginCapabilitiesExec(t *testing.T) {
	if caps := pluginCapabilities(SlurmConfig{}); len(caps) != 0 {
		t.Errorf("caps %v without ExecPrefix", caps)
	}
	if caps := pluginCapabilities(SlurmConfig{ExecPrefix: []string{"x"}, GangSchedulingEnabled: true}); len(caps) != 3 || caps[2] != CapabilityExec {
		t.Errorf("caps %v, want the gang ones and exec", caps)
	}
}
