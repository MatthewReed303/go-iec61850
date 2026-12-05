//go:build interop

// SPDX-License-Identifier: MIT

// Package interop contains interoperability tests for go-iec61850.
//
// Tests start iec61850-interop adapter containers (or local binaries), wait for the
// JSON readiness event, exercise the go-iec61850 API, and assert results.
// They own the full lifecycle: start, wait, run, teardown.
//
// Run with:
//
//	go test -tags=interop ./interop/...
//
// Environment variables (all optional):
//
//	IEC61850_PEER_STACK       Stack behind the TestLibIEC* adapters: libiec61850 (default), dscsystems, iec61850-rust,
//	                          cbsigma (cB-Sigma/iec61850 + iec61850-sim),
//	                          or otfabric (go-iec61850 itself, see IEC61850_INTEROP_OTFABRIC_IMAGE)
//	IEC61850_INTEROP_OTFABRIC_IMAGE  Image of go-iec61850's own adapter (ghcr.io/otfabric/iec61850-interop-otfabric);
//	                          no default. It is not an independent implementation (INTEROP.md): the stack runs
//	                          only when this names an image, and with IEC61850_PEER_STACK=otfabric the GOOSE and
//	                          SV tests run against it alone.
//	LIBIEC61850_IMAGE         Docker image with libiec61850 adapters (default: iec61850-interop-libiec61850:local)
//	DSCSYSTEMS_IMAGE          Docker image with dscsystems adapters (default: iec61850-interop-dscsystems:local)
//	IEC61850RUST_IMAGE        Docker image with iec61850-rust adapters (default: iec61850-interop-iec61850-rust:local)
//	CBSIGMA_IMAGE             Docker image with cbsigma adapters (default: iec61850-interop-cbsigma:local)
//	IEC61850BEAN_IMAGE        Docker image with iec61850bean adapters (default: iec61850-interop-iec61850bean:local)
//	IEC61850_SERVER_BINARY    Path to libiec61850-ied-server binary (skips Docker)
//	IEC61850_CLIENT_BINARY    Path to libiec61850-ied-client binary (skips Docker)
//	IEC61850_REPORTER_BINARY  Path to libiec61850-ied-reporter binary (skips Docker)
//	IEC61850_FIXTURE_DIR      Directory with interop.icd and values.json (default: testdata)
package interop

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	iec61850 "github.com/otfabric/go-iec61850"
	"github.com/otfabric/go-iec61850/scl"
	mms "github.com/otfabric/go-mms"
	"github.com/otfabric/go-mms/transport/iso"
)

// ---------------------------------------------------------------------------
// Constants
// ---------------------------------------------------------------------------

const (
	defaultLibIECImage  = "iec61850-interop-libiec61850:local"
	defaultDSCImage     = "iec61850-interop-dscsystems:local"
	defaultRustImage    = "iec61850-interop-iec61850-rust:local"
	defaultBeanImage    = "iec61850-interop-iec61850bean:local"
	defaultCBSigmaImage = "iec61850-interop-cbsigma:local"
	defaultFixtureDir   = "testdata"
	iedReadyTimeout     = 60 * time.Second
	iedClientTimeout    = 60 * time.Second
	iedReporterTimeout  = 60 * time.Second
)

// ---------------------------------------------------------------------------
// Shared iec61850bean server (started once in TestMain, shared across tests)
// ---------------------------------------------------------------------------

// sharedBeanHandle is set once in TestMain and reused by all TestBeanClient_*
// tests. Starting the iec61850bean container (JVM) takes ~60 s, so we avoid
// restarting it for every test function.
var sharedBeanHandle *iedServerHandle

// ---------------------------------------------------------------------------
// Fixture values (loaded once from values.json)
// ---------------------------------------------------------------------------

type fixtureValues struct {
	ModStVal       int64
	ModCtlModel    int64
	ModD           string
	BehStVal       int64
	SPS1StVal      bool
	SPS1D          string
	SPCSO1StVal    bool
	SPCSO1CtlModel int64
	SPCSO2StVal    bool
	SPCSO2CtlModel int64
	SPCSO3StVal    bool
	SPCSO3CtlModel int64
	TotWMagF       float64
	// Phase C3: DPS and BCR CDCs
	DPS1StVal int64  // Dbpos integer (0=intermediate,1=off,2=on,3=bad-state)
	BCRActVal uint64 // BCR actVal (INT32U)
}

var fixVal *fixtureValues

func TestMain(m *testing.M) {
	dir := getEnvOr("IEC61850_FIXTURE_DIR", defaultFixtureDir)
	var err error
	fixVal, err = loadFixtureValues(dir)
	if err != nil {
		fmt.Fprintf(os.Stderr, "loadFixtureValues: %v\n", err)
		os.Exit(1)
	}

	// Pre-start the iec61850bean IED server once and share it across all
	// TestBeanClient_* tests. The JVM takes ~60 s to start, so sharing
	// avoids a 60 s per-test overhead that causes the overall test run to
	// exceed the default timeout.
	var beanErr error
	if peer().name != "libiec61850" || os.Getenv("IEC61850_SKIP_BEAN") != "" {
		beanErr = fmt.Errorf("skipped for peer stack %s", peer().name)
	} else {
		sharedBeanHandle, beanErr = startSharedBeanServer()
	}
	if beanErr != nil {
		fmt.Fprintf(os.Stderr, "[interop] shared bean server not started: %v (falling back to per-test start)\n", beanErr)
	} else {
		fmt.Fprintf(os.Stderr, "[interop] shared bean server ready at %s\n", sharedBeanHandle.addr)
	}

	code := m.Run()

	// Stop the shared bean container after all tests finish.
	if sharedBeanHandle != nil && sharedBeanHandle.stopFn != nil {
		sharedBeanHandle.stopFn()
	}
	os.Exit(code)
}

func loadFixtureValues(fixtureDir string) (*fixtureValues, error) {
	path := filepath.Join(fixtureDir, "values.json")
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read %q: %w", path, err)
	}
	var raw struct {
		Values map[string]json.RawMessage `json:"values"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("parse %q: %w", path, err)
	}

	getFloat := func(key string) (float64, error) {
		v, ok := raw.Values[key]
		if !ok {
			return 0, fmt.Errorf("key %q not found in values.json", key)
		}
		var f float64
		return f, json.Unmarshal(v, &f)
	}
	getString := func(key string) (string, error) {
		v, ok := raw.Values[key]
		if !ok {
			return "", fmt.Errorf("key %q not found in values.json", key)
		}
		var s string
		return s, json.Unmarshal(v, &s)
	}
	getBool := func(key string) (bool, error) {
		v, ok := raw.Values[key]
		if !ok {
			return false, fmt.Errorf("key %q not found in values.json", key)
		}
		var b bool
		return b, json.Unmarshal(v, &b)
	}

	fv := &fixtureValues{}
	var f float64

	if f, err = getFloat("InteropLD/LLN0.Mod.stVal"); err != nil {
		return nil, err
	}
	fv.ModStVal = int64(f)

	if f, err = getFloat("InteropLD/LLN0.Mod.ctlModel"); err != nil {
		return nil, err
	}
	fv.ModCtlModel = int64(f)

	if fv.ModD, err = getString("InteropLD/LLN0.Mod.d"); err != nil {
		return nil, err
	}

	if f, err = getFloat("InteropLD/LLN0.Beh.stVal"); err != nil {
		return nil, err
	}
	fv.BehStVal = int64(f)

	if fv.SPS1StVal, err = getBool("InteropLD/GGIO1.SPS1.stVal"); err != nil {
		return nil, err
	}

	if fv.SPS1D, err = getString("InteropLD/GGIO1.SPS1.d"); err != nil {
		return nil, err
	}

	if fv.SPCSO1StVal, err = getBool("InteropLD/GGIO1.SPCSO1.stVal"); err != nil {
		return nil, err
	}

	if f, err = getFloat("InteropLD/GGIO1.SPCSO1.ctlModel"); err != nil {
		return nil, err
	}
	fv.SPCSO1CtlModel = int64(f)

	if fv.SPCSO2StVal, err = getBool("InteropLD/GGIO1.SPCSO2.stVal"); err != nil {
		return nil, err
	}

	if f, err = getFloat("InteropLD/GGIO1.SPCSO2.ctlModel"); err != nil {
		return nil, err
	}
	fv.SPCSO2CtlModel = int64(f)

	if fv.SPCSO3StVal, err = getBool("InteropLD/GGIO1.SPCSO3.stVal"); err != nil {
		return nil, err
	}

	if f, err = getFloat("InteropLD/GGIO1.SPCSO3.ctlModel"); err != nil {
		return nil, err
	}
	fv.SPCSO3CtlModel = int64(f)

	if fv.TotWMagF, err = getFloat("InteropLD/MMXU1.TotW.mag.f"); err != nil {
		return nil, err
	}

	if f, err = getFloat("InteropLD/GGIO1.DPS1.stVal"); err != nil {
		return nil, err
	}
	fv.DPS1StVal = int64(f)

	if f, err = getFloat("InteropLD/MMTR1.TotVAh.actVal"); err != nil {
		return nil, err
	}
	fv.BCRActVal = uint64(f)

	return fv, nil
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

// peerStack is the adapter stack used by the TestLibIEC* tests. The
// libiec61850 and dscsystems images implement the same commands, flags,
// fixture and JSON Lines contract under their own prefix, so the same
// tests run against either (IEC61850_PEER_STACK).
type peerStack struct {
	name     string // adapter name in the ready event and command prefix
	imageEnv string
	image    string // default image
}

func peer() peerStack {
	switch s := os.Getenv("IEC61850_PEER_STACK"); s {
	case "", "libiec61850":
		return peerStack{"libiec61850", "LIBIEC61850_IMAGE", defaultLibIECImage}
	case "dscsystems":
		return peerStack{"dscsystems", "DSCSYSTEMS_IMAGE", defaultDSCImage}
	case "iec61850-rust":
		return peerStack{"iec61850-rust", "IEC61850RUST_IMAGE", defaultRustImage}
	case "cbsigma":
		return peerStack{"cbsigma", "CBSIGMA_IMAGE", defaultCBSigmaImage}
	case "otfabric":
		if os.Getenv(otfabricImageEnv) == "" {
			fmt.Fprintf(os.Stderr, "IEC61850_PEER_STACK=otfabric needs %s (no default)\n", otfabricImageEnv)
			os.Exit(2)
		}
		return otfabricStack
	default:
		fmt.Fprintf(os.Stderr, "unknown IEC61850_PEER_STACK %q\n", s)
		os.Exit(2)
		return peerStack{}
	}
}

// otfabricImageEnv names the image of go-iec61850's own adapter. It has no
// default: the otfabric stack is OT Fabric's own, never an independent peer,
// and runs only when asked for.
const otfabricImageEnv = "IEC61850_INTEROP_OTFABRIC_IMAGE"

var otfabricStack = peerStack{"otfabric", otfabricImageEnv, ""}

// domainPrefix is the IED name the client prepends to LD names for the peer's
// server. Every stack, go-iec61850's own server (stack otfabric) included,
// names its MMS domains <IED><LD inst> as IEC 61850-8-1 requires, so the
// prefix is the IED name from the adapter's ready event.
func domainPrefix(iedName string) string { return iedName }

// dockerImage returns the peer image ($imageEnv or the local default).
func (p peerStack) dockerImage() string { return getEnvOr(p.imageEnv, p.image) }

// cmd returns the adapter command for an IED role, e.g. "dscsystems-ied-server".
func (p peerStack) cmd(role string) string { return p.name + "-ied-" + role }

func getEnvOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func icdPath(t *testing.T) string {
	t.Helper()
	dir := getEnvOr("IEC61850_FIXTURE_DIR", defaultFixtureDir)
	abs, err := filepath.Abs(filepath.Join(dir, "interop.icd"))
	if err != nil {
		t.Fatalf("icdPath: %v", err)
	}
	return abs
}

func iedFreePort(t *testing.T) string {
	t.Helper()
	if p := os.Getenv("IEC61850_INTEROP_PORT"); p != "" {
		return p
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("iedFreePort: %v", err)
	}
	p := l.Addr().(*net.TCPAddr).Port
	l.Close()
	return fmt.Sprintf("%d", p)
}

// goIEDName is the IED name of the go-iec61850 test servers
// (startGoIEDServer*); goLD is the MMS domain they serve the fixture's
// logical device under (IED name + LD inst, IEC 61850-8-1). Server-side
// calls (Server.SetValue, ValueStore, RegisterControl, ReportEngine) take
// goLD; clients dial with goIEDName (dialIED, goDialOptions) and use the
// bare LD inst "InteropLD" in references.
const (
	goIEDName = "InteropIED"
	goLD      = goIEDName + "InteropLD"
)

// goDialOptions are the dial options for a go-iec61850 test server.
func goDialOptions() iec61850.DialOptions { return iec61850.DialOptions{IEDName: goIEDName} }

// dialIED dials a go-iec61850 test server (startGoIEDServer*) with the IED
// name set, so references use the bare LD inst.
func dialIED(t *testing.T, ctx context.Context, addr string) *iec61850.Client {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		c, err := iec61850.Dial(ctx, addr, goDialOptions())
		if err == nil {
			return c
		}
		if time.Now().After(deadline) {
			t.Fatalf("iec61850.Dial %s: %v", addr, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// dialIEDWithIEDName dials with the IED name set so the client strips the
// IED prefix from MMS domain names (e.g. "InteropIEDInteropLD" → "InteropLD").
func dialIEDWithIEDName(t *testing.T, ctx context.Context, addr, iedName string) *iec61850.Client {
	t.Helper()
	c, err := iec61850.Dial(ctx, addr, iec61850.DialOptions{IEDName: iedName})
	if err != nil {
		t.Fatalf("iec61850.Dial %s: %v", addr, err)
	}
	return c
}

// ---------------------------------------------------------------------------
// JSON Lines types
// ---------------------------------------------------------------------------

type iedReadyEvent struct {
	Event   string `json:"event"`
	Address string `json:"address"`
	Fixture string `json:"fixture"`
	Adapter string `json:"adapter"`
	Version string `json:"version"`
	IEDName string `json:"ied_name"`
}

type iedAdapterReady struct {
	addr    string
	fixture string
	adapter string
	version string
	iedName string
}

// validateIEDAdapterMeta asserts that the ready event carries the expected
// fixture and adapter identifiers and a non-empty version string. In CI (env CI
// set) a "dev" version is rejected so accidental use of a local image is caught.
func validateIEDAdapterMeta(t *testing.T, m iedAdapterReady, wantFixture, wantAdapter string) {
	t.Helper()
	if m.fixture != wantFixture {
		t.Errorf("adapter fixture: got %q, want %q", m.fixture, wantFixture)
	}
	if m.adapter != wantAdapter {
		t.Errorf("adapter name: got %q, want %q", m.adapter, wantAdapter)
	}
	if m.version == "" {
		t.Error("adapter version is empty")
	}
	if os.Getenv("CI") != "" && m.version == "dev" {
		t.Errorf("adapter version is %q in CI; pin a released image digest", m.version)
	}
}

type iedClientResult struct {
	Event     string          `json:"event,omitempty"`
	Code      string          `json:"code,omitempty"`
	Reason    string          `json:"reason,omitempty"`
	Operation string          `json:"operation"`
	OK        bool            `json:"ok"`
	Error     string          `json:"error,omitempty"`
	Target    string          `json:"target,omitempty"`
	Value     json.RawMessage `json:"value,omitempty"`
	Names     []string        `json:"names,omitempty"`
	Values    json.RawMessage `json:"values,omitempty"`
}

type iedReporterResult struct {
	Event     string          `json:"event,omitempty"`
	Code      string          `json:"code,omitempty"`
	Reason    string          `json:"reason,omitempty"`
	Operation string          `json:"operation"`
	OK        bool            `json:"ok"`
	Error     string          `json:"error,omitempty"`
	Target    string          `json:"target,omitempty"`
	RptID     string          `json:"rptID,omitempty"`
	RptEna    bool            `json:"rptEna,omitempty"`
	SeqNum    uint32          `json:"seqNum,omitempty"`
	Inclusion []bool          `json:"inclusion,omitempty"`
	Values    json.RawMessage `json:"values,omitempty"`
	Reasons   []string        `json:"reasons,omitempty"`
}

type iedControllerResult struct {
	Event     string          `json:"event,omitempty"`
	Code      string          `json:"code,omitempty"`
	Reason    string          `json:"reason,omitempty"`
	Operation string          `json:"operation"`
	OK        bool            `json:"ok"`
	Error     string          `json:"error,omitempty"`
	Target    string          `json:"target,omitempty"`
	Value     json.RawMessage `json:"value,omitempty"`
	CtlVal    *bool           `json:"ctlval,omitempty"`
}

// ---------------------------------------------------------------------------
// Collection helpers
// ---------------------------------------------------------------------------

func collectIEDResults(t *testing.T, ch <-chan iedClientResult) []iedClientResult {
	t.Helper()
	var out []iedClientResult
	for r := range ch {
		t.Logf("ied-client: op=%q ok=%v target=%q", r.Operation, r.OK, r.Target)
		out = append(out, r)
	}
	return out
}

// unsupportedError is the result error (or error event code) of an
// adapter step that the stack does not implement.
const unsupportedError = "unsupported"

// skipUnsupported skips the test when the adapter reported op (or the
// whole command, as an error event) as unsupported by its stack.
func skipUnsupported(t *testing.T, op, event, code, errText, reason string) {
	t.Helper()
	if (event == "error" && code == unsupportedError) || errText == unsupportedError {
		if reason == "" {
			reason = "not implemented by the stack"
		}
		t.Skipf("%s adapter: %s unsupported: %s", peer().name, op, reason)
	}
}

func findIEDResult(t *testing.T, results []iedClientResult, op, target string) (iedClientResult, bool) {
	t.Helper()
	for _, r := range results {
		skipUnsupported(t, op, r.Event, r.Code, "", r.Reason)
	}
	for _, r := range results {
		if r.Operation == op && (target == "" || r.Target == target) {
			skipUnsupported(t, op, "", "", r.Error, r.Reason)
			return r, true
		}
	}
	return iedClientResult{}, false
}

func findIEDOp(t *testing.T, results []iedClientResult, op string) (iedClientResult, bool) {
	t.Helper()
	return findIEDResult(t, results, op, "")
}

func collectReporterResults(t *testing.T, ch <-chan iedReporterResult) []iedReporterResult {
	t.Helper()
	var out []iedReporterResult
	for r := range ch {
		t.Logf("reporter: op=%q ok=%v target=%q", r.Operation, r.OK, r.Target)
		out = append(out, r)
	}
	return out
}

func findReporterOp(t *testing.T, results []iedReporterResult, op string) (iedReporterResult, bool) {
	t.Helper()
	for _, r := range results {
		skipUnsupported(t, op, r.Event, r.Code, "", r.Reason)
	}
	for _, r := range results {
		if r.Operation == op {
			skipUnsupported(t, op, "", "", r.Error, r.Reason)
			return r, true
		}
	}
	return iedReporterResult{}, false
}

// ---------------------------------------------------------------------------
// libiec61850 IED server (client-direction tests)
// ---------------------------------------------------------------------------

type iedServerHandle struct {
	addr    string
	iedName string
	stopFn  func() // optional cleanup, used by shared instances
}

// dial opens a go-iec61850 connection to the server, passing the IED name
// so that MMS domain names are automatically stripped.
// Under QEMU emulation the TCP listener may not be immediately ready after the
// "ready" event is emitted; retry with a short back-off for up to 5 seconds.
func (h *iedServerHandle) dial(t *testing.T, ctx context.Context) *iec61850.Client {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		c, err := iec61850.Dial(ctx, h.addr, iec61850.DialOptions{IEDName: h.iedName})
		if err == nil {
			return c
		}
		if time.Now().After(deadline) {
			t.Fatalf("iec61850.Dial %s: %v", h.addr, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// dockerContainerName returns a unique Docker container name for the given test.
// Container names must match [a-zA-Z0-9_-] so test path slashes are replaced.
func dockerContainerName(t *testing.T) string {
	t.Helper()
	name := fmt.Sprintf("interop-%d-%s", os.Getpid(), t.Name())
	return strings.NewReplacer("/", "_", " ", "_", "(", "", ")", "").Replace(name)
}

// dockerStop sends docker stop to the named container; errors are ignored
// because the container may have already exited.
func dockerStop(name string) {
	exec.Command("docker", "stop", "-t", "2", name).Run() //nolint:errcheck
}

func startIEDServer(t *testing.T) *iedServerHandle {
	t.Helper()

	port := iedFreePort(t)
	// cmdCtx lives for the whole test — cancelled by t.Cleanup.
	cmdCtx, cmdCancel := context.WithCancel(context.Background())
	// startCtx only guards the ready-event wait.
	startCtx, startCancel := context.WithTimeout(context.Background(), iedReadyTimeout)
	defer startCancel()

	var (
		cmd           *exec.Cmd
		containerName string
	)
	if binary := os.Getenv("IEC61850_SERVER_BINARY"); binary != "" {
		cmd = exec.CommandContext(cmdCtx, binary, "--port", port)
	} else {
		containerName = dockerContainerName(t)
		image := peer().dockerImage()
		cmd = exec.CommandContext(cmdCtx, "docker", "run", "--rm",
			"--name", containerName,
			"-p", port+":"+port,
			"--entrypoint", peer().cmd("server"),
			image,
			"--port", port,
		)
	}

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		cmdCancel()
		t.Fatalf("stdout pipe: %v", err)
	}
	cmd.Stderr = os.Stderr

	if err := cmd.Start(); err != nil {
		cmdCancel()
		t.Fatalf("start IED server: %v", err)
	}

	stop := func() {
		if containerName != "" {
			dockerStop(containerName)
		}
		cmdCancel()
		_ = cmd.Wait()
	}

	ready := make(chan iedAdapterReady, 1)
	go func() {
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			var ev iedReadyEvent
			if json.Unmarshal([]byte(scanner.Text()), &ev) == nil && ev.Event == "ready" {
				ready <- iedAdapterReady{
					addr:    fmt.Sprintf("127.0.0.1:%s", port),
					fixture: ev.Fixture,
					adapter: ev.Adapter,
					version: ev.Version,
					iedName: ev.IEDName,
				}
				break
			}
		}
		_ = scanner.Err()
		_, _ = io.Copy(io.Discard, stdout)
		close(ready)
	}()

	select {
	case m, ok := <-ready:
		if !ok {
			stop()
			t.Fatal("IED server exited before emitting readiness event")
		}
		validateIEDAdapterMeta(t, m, "iec61850-v3", peer().name)
		t.Cleanup(stop)
		return &iedServerHandle{addr: m.addr, iedName: domainPrefix(m.iedName)}
	case <-startCtx.Done():
		stop()
		t.Fatal("timed out waiting for IED server readiness")
		return nil
	}
}

// ---------------------------------------------------------------------------
// libiec61850 IED client (server-direction tests)
// ---------------------------------------------------------------------------

// startIEDClientAdapter runs the peer's ied-client against port; extra
// arguments (for example --remote-tsel) are appended to its command line.
func startIEDClientAdapter(t *testing.T, port int, extra ...string) <-chan iedClientResult {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), iedClientTimeout)

	var cmd *exec.Cmd
	if binary := os.Getenv("IEC61850_CLIENT_BINARY"); binary != "" {
		cmd = exec.CommandContext(ctx, binary, append([]string{
			"--host", "127.0.0.1",
			"--port", fmt.Sprintf("%d", port),
		}, extra...)...)
	} else {
		image := peer().dockerImage()
		cmd = exec.CommandContext(ctx, "docker", append([]string{"run", "--rm",
			"--add-host=host.docker.internal:host-gateway",
			"--entrypoint", peer().cmd("client"),
			image,
			"--host", "host.docker.internal",
			"--port", fmt.Sprintf("%d", port),
		}, extra...)...)
	}

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		cancel()
		t.Fatalf("stdout pipe: %v", err)
	}
	cmd.Stderr = os.Stderr

	if err := cmd.Start(); err != nil {
		cancel()
		t.Fatalf("start IED client: %v", err)
	}

	ch := make(chan iedClientResult, 32)
	go func() {
		defer close(ch)
		defer cancel()
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			line := scanner.Text()
			if line == "" {
				continue
			}
			var r iedClientResult
			if err := json.Unmarshal([]byte(line), &r); err != nil {
				t.Logf("unparseable IED client line: %q: %v", line, err)
				continue
			}
			ch <- r
		}
		_ = scanner.Err()
		_, _ = io.Copy(io.Discard, stdout)
		_ = cmd.Wait()
	}()

	t.Cleanup(func() {
		cancel()
		_ = cmd.Wait()
	})

	return ch
}

// ---------------------------------------------------------------------------
// iec61850bean adapters (Phase 2B)
// ---------------------------------------------------------------------------

// startSharedBeanServer starts a single iec61850bean container that is
// shared across all TestBeanClient_* tests. Returns (nil, err) on failure,
// which is non-fatal: each test will then fall back to
// startIEC61850BeanServer. The returned handle has a stopFn that must be
// called by TestMain after m.Run().
func startSharedBeanServer() (*iedServerHandle, error) {
	port := strconv.Itoa(findFreePort())
	cmdCtx, cmdCancel := context.WithCancel(context.Background())
	startCtx, startCancel := context.WithTimeout(context.Background(), iedReadyTimeout)
	defer startCancel()

	var (
		cmd           *exec.Cmd
		containerName string
	)
	if binary := os.Getenv("IEC61850BEAN_SERVER_BINARY"); binary != "" {
		cmd = exec.CommandContext(cmdCtx, binary, "--port", port)
	} else {
		containerName = "iec61850-interop-bean-shared"
		// Ensure any leftover container from a previous run is removed.
		_ = exec.Command("docker", "rm", "-f", containerName).Run()
		image := getEnvOr("IEC61850BEAN_IMAGE", defaultBeanImage)
		cmd = exec.CommandContext(cmdCtx, "docker", "run", "--rm",
			"--name", containerName,
			"-p", port+":"+port,
			"--entrypoint", "iec61850bean-ied-server",
			image,
			"--port", port,
		)
	}

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		cmdCancel()
		return nil, fmt.Errorf("stdout pipe: %w", err)
	}
	cmd.Stderr = os.Stderr

	if err := cmd.Start(); err != nil {
		cmdCancel()
		return nil, fmt.Errorf("start shared bean server: %w", err)
	}

	stop := func() {
		if containerName != "" {
			dockerStop(containerName)
		}
		cmdCancel()
		_ = cmd.Wait()
	}

	ready := make(chan iedAdapterReady, 1)
	go func() {
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			var ev iedReadyEvent
			if json.Unmarshal([]byte(scanner.Text()), &ev) == nil && ev.Event == "ready" {
				ready <- iedAdapterReady{
					addr:    fmt.Sprintf("127.0.0.1:%s", port),
					fixture: ev.Fixture,
					adapter: ev.Adapter,
					version: ev.Version,
					iedName: ev.IEDName,
				}
				break
			}
		}
		_ = scanner.Err()
		_, _ = io.Copy(io.Discard, stdout)
		close(ready)
	}()

	select {
	case m, ok := <-ready:
		if !ok {
			stop()
			return nil, fmt.Errorf("bean server exited before readiness event")
		}
		return &iedServerHandle{addr: m.addr, iedName: m.iedName, stopFn: stop}, nil
	case <-startCtx.Done():
		stop()
		return nil, fmt.Errorf("timed out waiting for bean server readiness")
	}
}

// findFreePort returns a free TCP port for local use.
func findFreePort() int {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0
	}
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port
}

func startIEC61850BeanServer(t *testing.T) *iedServerHandle {
	t.Helper()

	// If the shared server was pre-started in TestMain, reuse it.
	// No per-test cleanup is registered because the shared server lives
	// for the entire test binary run and is stopped in TestMain.
	if sharedBeanHandle != nil {
		return sharedBeanHandle
	}

	// Fallback: start a dedicated container for this test (e.g. when
	// running a single test in isolation without TestMain pre-start).
	port := iedFreePort(t)
	cmdCtx, cmdCancel := context.WithCancel(context.Background())
	startCtx, startCancel := context.WithTimeout(context.Background(), iedReadyTimeout)
	defer startCancel()

	var (
		cmd           *exec.Cmd
		containerName string
	)
	if binary := os.Getenv("IEC61850BEAN_SERVER_BINARY"); binary != "" {
		cmd = exec.CommandContext(cmdCtx, binary, "--port", port)
	} else {
		containerName = dockerContainerName(t)
		image := getEnvOr("IEC61850BEAN_IMAGE", defaultBeanImage)
		cmd = exec.CommandContext(cmdCtx, "docker", "run", "--rm",
			"--name", containerName,
			"-p", port+":"+port,
			"--entrypoint", "iec61850bean-ied-server",
			image,
			"--port", port,
		)
	}

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		cmdCancel()
		t.Fatalf("stdout pipe: %v", err)
	}
	cmd.Stderr = os.Stderr

	if err := cmd.Start(); err != nil {
		cmdCancel()
		t.Fatalf("start iec61850bean IED server: %v", err)
	}

	stop := func() {
		if containerName != "" {
			dockerStop(containerName)
		}
		cmdCancel()
		_ = cmd.Wait()
	}

	ready := make(chan iedAdapterReady, 1)
	go func() {
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			var ev iedReadyEvent
			if json.Unmarshal([]byte(scanner.Text()), &ev) == nil && ev.Event == "ready" {
				ready <- iedAdapterReady{
					addr:    fmt.Sprintf("127.0.0.1:%s", port),
					fixture: ev.Fixture,
					adapter: ev.Adapter,
					version: ev.Version,
					iedName: ev.IEDName,
				}
				break
			}
		}
		_ = scanner.Err()
		_, _ = io.Copy(io.Discard, stdout)
		close(ready)
	}()

	select {
	case m, ok := <-ready:
		if !ok {
			stop()
			t.Fatal("iec61850bean IED server exited before emitting readiness event")
		}
		validateIEDAdapterMeta(t, m, "iec61850-v3", "iec61850bean")
		t.Cleanup(stop)
		return &iedServerHandle{addr: m.addr, iedName: m.iedName}
	case <-startCtx.Done():
		stop()
		t.Fatal("timed out waiting for iec61850bean IED server readiness")
		return nil
	}
}

// startIEC61850BeanClientAdapter runs iec61850bean-ied-client against
// port; extra arguments are appended to its command line.
func startIEC61850BeanClientAdapter(t *testing.T, port int, extra ...string) <-chan iedClientResult {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), iedClientTimeout)

	var cmd *exec.Cmd
	if binary := os.Getenv("IEC61850BEAN_CLIENT_BINARY"); binary != "" {
		cmd = exec.CommandContext(ctx, binary, append([]string{
			"--host", "127.0.0.1",
			"--port", fmt.Sprintf("%d", port),
		}, extra...)...)
	} else {
		image := getEnvOr("IEC61850BEAN_IMAGE", defaultBeanImage)
		cmd = exec.CommandContext(ctx, "docker", append([]string{"run", "--rm",
			"--add-host=host.docker.internal:host-gateway",
			"--entrypoint", "iec61850bean-ied-client",
			image,
			"--host", "host.docker.internal",
			"--port", fmt.Sprintf("%d", port),
		}, extra...)...)
	}

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		cancel()
		t.Fatalf("stdout pipe: %v", err)
	}
	cmd.Stderr = os.Stderr

	if err := cmd.Start(); err != nil {
		cancel()
		t.Fatalf("start iec61850bean IED client: %v", err)
	}

	ch := make(chan iedClientResult, 32)
	go func() {
		defer close(ch)
		defer cancel()
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			line := scanner.Text()
			if line == "" {
				continue
			}
			var r iedClientResult
			if err := json.Unmarshal([]byte(line), &r); err != nil {
				t.Logf("unparseable iec61850bean client line: %q: %v", line, err)
				continue
			}
			ch <- r
		}
		_ = scanner.Err()
		_, _ = io.Copy(io.Discard, stdout)
		_ = cmd.Wait()
	}()

	t.Cleanup(func() {
		cancel()
		_ = cmd.Wait()
	})

	return ch
}

// ---------------------------------------------------------------------------
// iec61850bean IED reporter (Phase 2D server direction)
// ---------------------------------------------------------------------------

func startIEC61850BeanReporterAdapter(t *testing.T, port int, sps1Initial bool) <-chan iedReporterResult {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), iedReporterTimeout)

	initial := "0"
	if sps1Initial {
		initial = "1"
	}

	var cmd *exec.Cmd
	if binary := os.Getenv("IEC61850BEAN_REPORTER_BINARY"); binary != "" {
		cmd = exec.CommandContext(ctx, binary,
			"--host", "127.0.0.1",
			"--port", fmt.Sprintf("%d", port),
			"--sps1-initial", initial,
		)
	} else {
		image := getEnvOr("IEC61850BEAN_IMAGE", defaultBeanImage)
		cmd = exec.CommandContext(ctx, "docker", "run", "--rm",
			"--add-host=host.docker.internal:host-gateway",
			"--entrypoint", "iec61850bean-ied-reporter",
			image,
			"--host", "host.docker.internal",
			"--port", fmt.Sprintf("%d", port),
			"--sps1-initial", initial,
		)
	}

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		cancel()
		t.Fatalf("stdout pipe: %v", err)
	}
	cmd.Stderr = os.Stderr

	if err := cmd.Start(); err != nil {
		cancel()
		t.Fatalf("start iec61850bean reporter: %v", err)
	}

	ch := make(chan iedReporterResult, 32)
	go func() {
		defer close(ch)
		defer cancel()
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			line := scanner.Text()
			if line == "" {
				continue
			}
			var r iedReporterResult
			if err := json.Unmarshal([]byte(line), &r); err != nil {
				t.Logf("unparseable bean reporter line: %q: %v", line, err)
				continue
			}
			ch <- r
		}
		_ = scanner.Err()
		_, _ = io.Copy(io.Discard, stdout)
		_ = cmd.Wait()
	}()

	t.Cleanup(func() {
		cancel()
		_ = cmd.Wait()
	})

	return ch
}

// ---------------------------------------------------------------------------
// go-iec61850 server (server-direction tests)
// ---------------------------------------------------------------------------

type goIEDServer struct {
	port int
	srv  *iec61850.Server
}

// goIEDLogger returns the logger of a go-iec61850 test server and of its
// listener. What they log is written to the test's log when the test
// fails, so that a peer adapter that cannot connect or loses its
// association shows the server's side: whether its connection arrived,
// its handshake, the association and how it ended.
func goIEDLogger(t *testing.T) *slog.Logger {
	t.Helper()
	w := &syncBuffer{}
	// Registered before the server's cleanup, so it runs after the server
	// is closed and its log queue flushed.
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("go-iec61850 server log:\n%s", w.String())
		}
	})
	return slog.New(slog.NewTextHandler(w, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

// syncBuffer is a bytes.Buffer safe for concurrent use.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// serveGoIED serves srv on an ISO listener on a port of its own, bound
// before it returns: a peer that dials the port once serveGoIED returned is
// accepted by the kernel and handshaken by the listener whether or not
// ListenAndServe has reached Accept. When the test fails, the listener's
// counts (refused, handshaking, admitted) are logged with the server's log.
func serveGoIED(t *testing.T, srv *iec61850.Server, log *slog.Logger, lnOpts ...iso.Option) *goIEDServer {
	t.Helper()
	ln, err := iso.Listen("0.0.0.0:0", append(lnOpts, iso.WithLogger(log))...)
	if err != nil {
		t.Fatalf("iso.Listen: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	go func() { _ = srv.ListenAndServe(ctx, ln) }()

	port := ln.Addr().(*net.TCPAddr).Port
	t.Cleanup(func() {
		cancel()
		srv.Close()
		if t.Failed() {
			t.Logf("go-iec61850 listener %s: %+v", ln.Addr(), ln.Stats())
		}
	})

	return &goIEDServer{port: port, srv: srv}
}

func startGoIEDServer(t *testing.T) *goIEDServer {
	t.Helper()
	return startGoIEDServerOpts(t)
}

// startGoIEDServerOpts is startGoIEDServer with ISO listener options (for
// example iso.WithCalledTSelector for a strict server).
func startGoIEDServerOpts(t *testing.T, lnOpts ...iso.Option) *goIEDServer {
	t.Helper()

	sclData, err := scl.ParseFile(icdPath(t))
	if err != nil {
		t.Fatalf("scl.ParseFile: %v", err)
	}

	model, err := iec61850.NewServerModelFromSCL(sclData, "InteropIED", "")
	if err != nil {
		t.Fatalf("NewServerModelFromSCL: %v", err)
	}

	log := goIEDLogger(t)
	srv, err := iec61850.NewServer(model, iec61850.ServerOptions{
		Logger: log,
		// The interop fixtures drive status values (dchg reports,
		// dataset writes) by writing ST attributes over MMS.
		AllowReadOnlyFCWrites: true,
		Identity: &iec61850.ServerIdentity{
			Vendor:   "OTFabric",
			Model:    "go-iec61850-interop",
			Revision: "1.0",
		},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	setGoIEDInitialValues(t, srv)

	return serveGoIED(t, srv, log, lnOpts...)
}

func startGoIEDServerWithReports(t *testing.T) *goIEDServer {
	t.Helper()

	sclData, err := scl.ParseFile(icdPath(t))
	if err != nil {
		t.Fatalf("scl.ParseFile: %v", err)
	}

	model, err := iec61850.NewServerModelFromSCL(sclData, "InteropIED", "")
	if err != nil {
		t.Fatalf("NewServerModelFromSCL: %v", err)
	}

	log := goIEDLogger(t)
	srv, err := iec61850.NewServer(model, iec61850.ServerOptions{
		Logger: log,
		// The interop fixtures drive status values (dchg reports,
		// dataset writes) by writing ST attributes over MMS.
		AllowReadOnlyFCWrites: true,
		Identity: &iec61850.ServerIdentity{
			Vendor:   "OTFabric",
			Model:    "go-iec61850-interop",
			Revision: "1.0",
		},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	setGoIEDInitialValues(t, srv)
	srv.EnableReports()

	return serveGoIED(t, srv, log)
}

func setGoIEDInitialValues(t *testing.T, srv *iec61850.Server) {
	t.Helper()

	vs := srv.ValueStore()
	set := func(key string, val *mms.Value) { vs.Set(key, val) }

	set(goLD+"/LLN0$ST$Mod$stVal", mms.NewInteger(fixVal.ModStVal))
	set(goLD+"/LLN0$CF$Mod$ctlModel", mms.NewInteger(fixVal.ModCtlModel))
	set(goLD+"/LLN0$DC$Mod$d", mms.NewVisibleString(fixVal.ModD))
	set(goLD+"/LLN0$ST$Beh$stVal", mms.NewInteger(fixVal.BehStVal))
	set(goLD+"/GGIO1$ST$SPS1$stVal", mms.NewBoolean(fixVal.SPS1StVal))
	set(goLD+"/GGIO1$DC$SPS1$d", mms.NewVisibleString(fixVal.SPS1D))
	set(goLD+"/GGIO1$ST$SPCSO1$stVal", mms.NewBoolean(fixVal.SPCSO1StVal))
	set(goLD+"/GGIO1$CF$SPCSO1$ctlModel", mms.NewInteger(fixVal.SPCSO1CtlModel))
	set(goLD+"/GGIO1$ST$SPCSO2$stVal", mms.NewBoolean(fixVal.SPCSO2StVal))
	set(goLD+"/GGIO1$CF$SPCSO2$ctlModel", mms.NewInteger(fixVal.SPCSO2CtlModel))
	set(goLD+"/GGIO1$ST$SPCSO3$stVal", mms.NewBoolean(fixVal.SPCSO3StVal))
	set(goLD+"/GGIO1$CF$SPCSO3$ctlModel", mms.NewInteger(fixVal.SPCSO3CtlModel))
	set(goLD+"/MMXU1$MX$TotW$mag$f", mms.NewFloat(fixVal.TotWMagF))

	// Phase C3: DPS and BCR CDCs.
	// DPS1.stVal: Dbpos is a 2-bit BitString (MSB-first).
	// Integer value → 2-bit pattern: val << 6 gives the high byte.
	// e.g. 2 (on=binary "10") → 0x80 with bit-length 2.
	dpsByte := byte(fixVal.DPS1StVal&0x3) << 6
	set(goLD+"/GGIO1$ST$DPS1$stVal", mms.NewBitStringWithLength([]byte{dpsByte}, 2))
	set(goLD+"/MMTR1$ST$TotVAh$actVal", mms.NewUnsigned(fixVal.BCRActVal))
}

// ---------------------------------------------------------------------------
// libiec61850 IED reporter (Phase 2C server direction)
// ---------------------------------------------------------------------------

func startIEDReporterAdapter(t *testing.T, port int, sps1Initial bool) <-chan iedReporterResult {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), iedReporterTimeout)

	initial := "0"
	if sps1Initial {
		initial = "1"
	}

	var cmd *exec.Cmd
	if binary := os.Getenv("IEC61850_REPORTER_BINARY"); binary != "" {
		cmd = exec.CommandContext(ctx, binary,
			"--host", "127.0.0.1",
			"--port", fmt.Sprintf("%d", port),
			"--sps1-initial", initial,
		)
	} else {
		image := peer().dockerImage()
		cmd = exec.CommandContext(ctx, "docker", "run", "--rm",
			"--add-host=host.docker.internal:host-gateway",
			"--entrypoint", peer().cmd("reporter"),
			image,
			"--host", "host.docker.internal",
			"--port", fmt.Sprintf("%d", port),
			"--sps1-initial", initial,
		)
	}

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		cancel()
		t.Fatalf("stdout pipe: %v", err)
	}
	cmd.Stderr = os.Stderr

	if err := cmd.Start(); err != nil {
		cancel()
		t.Fatalf("start IED reporter: %v", err)
	}

	ch := make(chan iedReporterResult, 32)
	go func() {
		defer close(ch)
		defer cancel()
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			line := scanner.Text()
			if line == "" {
				continue
			}
			var r iedReporterResult
			if err := json.Unmarshal([]byte(line), &r); err != nil {
				t.Logf("unparseable reporter line: %q: %v", line, err)
				continue
			}
			ch <- r
		}
		_ = scanner.Err()
		_, _ = io.Copy(io.Discard, stdout)
		_ = cmd.Wait()
	}()

	t.Cleanup(func() {
		cancel()
		_ = cmd.Wait()
	})

	return ch
}

// ---------------------------------------------------------------------------
// Controller adapters (Phase 2E)
// ---------------------------------------------------------------------------

// startIEDControllerAdapter runs the libiec61850-ied-controller against a
// go-iec61850 server and returns a channel of controller results.
// doName selects the target data object (e.g. "SPCSO1" for direct,
// "SPCSO2" for SBO normal); an empty string defaults to "SPCSO1".
func startIEDControllerAdapter(t *testing.T, port int, ctlVal bool, doName string) <-chan iedControllerResult {
	t.Helper()

	if doName == "" {
		doName = "SPCSO1"
	}
	ctx, cancel := context.WithTimeout(context.Background(), iedClientTimeout)

	ctlStr := "1"
	if !ctlVal {
		ctlStr = "0"
	}

	var cmd *exec.Cmd
	if binary := os.Getenv("IEC61850_CONTROLLER_BINARY"); binary != "" {
		cmd = exec.CommandContext(ctx, binary,
			"--host", "127.0.0.1",
			"--port", fmt.Sprintf("%d", port),
			"--ctlval", ctlStr,
			"--do", doName,
		)
	} else {
		image := peer().dockerImage()
		cmd = exec.CommandContext(ctx, "docker", "run", "--rm",
			"--add-host=host.docker.internal:host-gateway",
			"--entrypoint", peer().cmd("controller"),
			image,
			"--host", "host.docker.internal",
			"--port", fmt.Sprintf("%d", port),
			"--ctlval", ctlStr,
			"--do", doName,
		)
	}

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		cancel()
		t.Fatalf("stdout pipe: %v", err)
	}
	cmd.Stderr = os.Stderr

	if err := cmd.Start(); err != nil {
		cancel()
		t.Fatalf("start IED controller: %v", err)
	}

	ch := make(chan iedControllerResult, 16)
	go func() {
		defer close(ch)
		defer cancel()
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			line := scanner.Text()
			if line == "" {
				continue
			}
			var r iedControllerResult
			if err := json.Unmarshal([]byte(line), &r); err != nil {
				t.Logf("unparseable controller line: %q: %v", line, err)
				continue
			}
			ch <- r
		}
		_ = scanner.Err()
		_, _ = io.Copy(io.Discard, stdout)
		_ = cmd.Wait()
	}()

	t.Cleanup(func() {
		cancel()
		_ = cmd.Wait()
	})

	return ch
}

// startIEC61850BeanControllerAdapter runs the iec61850bean-ied-controller
// against a go-iec61850 server and returns a channel of controller results.
// doName selects the target data object (e.g. "SPCSO1" for direct,
// "SPCSO2" for SBO normal); an empty string defaults to "SPCSO1".
func startIEC61850BeanControllerAdapter(t *testing.T, port int, ctlVal bool, doName string) <-chan iedControllerResult {
	t.Helper()

	if doName == "" {
		doName = "SPCSO1"
	}
	ctx, cancel := context.WithTimeout(context.Background(), iedClientTimeout)

	ctlStr := "1"
	if !ctlVal {
		ctlStr = "0"
	}

	var cmd *exec.Cmd
	if binary := os.Getenv("IEC61850BEAN_CONTROLLER_BINARY"); binary != "" {
		cmd = exec.CommandContext(ctx, binary,
			"--host", "127.0.0.1",
			"--port", fmt.Sprintf("%d", port),
			"--ctlval", ctlStr,
			"--do", doName,
		)
	} else {
		image := getEnvOr("IEC61850BEAN_IMAGE", defaultBeanImage)
		cmd = exec.CommandContext(ctx, "docker", "run", "--rm",
			"--add-host=host.docker.internal:host-gateway",
			"--entrypoint", "iec61850bean-ied-controller",
			image,
			"--host", "host.docker.internal",
			"--port", fmt.Sprintf("%d", port),
			"--ctlval", ctlStr,
			"--do", doName,
		)
	}

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		cancel()
		t.Fatalf("stdout pipe: %v", err)
	}
	cmd.Stderr = os.Stderr

	if err := cmd.Start(); err != nil {
		cancel()
		t.Fatalf("start bean controller: %v", err)
	}

	ch := make(chan iedControllerResult, 16)
	go func() {
		defer close(ch)
		defer cancel()
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			line := scanner.Text()
			if line == "" {
				continue
			}
			var r iedControllerResult
			if err := json.Unmarshal([]byte(line), &r); err != nil {
				t.Logf("unparseable bean controller line: %q: %v", line, err)
				continue
			}
			ch <- r
		}
		_ = scanner.Err()
		_, _ = io.Copy(io.Discard, stdout)
		_ = cmd.Wait()
	}()

	t.Cleanup(func() {
		cancel()
		_ = cmd.Wait()
	})

	return ch
}

// collectControllerResults drains a controller results channel.
func collectControllerResults(t *testing.T, ch <-chan iedControllerResult) []iedControllerResult {
	t.Helper()
	var out []iedControllerResult
	for r := range ch {
		t.Logf("controller: op=%q ok=%v target=%q", r.Operation, r.OK, r.Target)
		out = append(out, r)
	}
	return out
}

// findControllerOp returns the first result with the given operation.
func findControllerOp(t *testing.T, results []iedControllerResult, op string) (iedControllerResult, bool) {
	t.Helper()
	for _, r := range results {
		skipUnsupported(t, op, r.Event, r.Code, "", r.Reason)
	}
	for _, r := range results {
		if r.Operation == op {
			skipUnsupported(t, op, "", "", r.Error, r.Reason)
			return r, true
		}
	}
	return iedControllerResult{}, false
}

// startGoIEDServerWithControls starts a go-iec61850 IED server with:
//   - GGIO1.SPCSO1 as direct-with-normal-security (ctlModel=1)
//   - GGIO1.SPCSO2 as sbo-with-normal-security (ctlModel=2)
//   - GGIO1.SPCSO3 as sbo-with-enhanced-security (ctlModel=4)
//
// All OnOperate handlers update stVal in the value store on operate.
func startGoIEDServerWithControls(t *testing.T) *goIEDServer {
	t.Helper()

	sclData, err := scl.ParseFile(icdPath(t))
	if err != nil {
		t.Fatalf("scl.ParseFile: %v", err)
	}

	model, err := iec61850.NewServerModelFromSCL(sclData, "InteropIED", "")
	if err != nil {
		t.Fatalf("NewServerModelFromSCL: %v", err)
	}

	log := goIEDLogger(t)
	srv, err := iec61850.NewServer(model, iec61850.ServerOptions{
		Logger: log,
		// The interop fixtures drive status values (dchg reports,
		// dataset writes) by writing ST attributes over MMS.
		AllowReadOnlyFCWrites: true,
		Identity: &iec61850.ServerIdentity{
			Vendor:   "OTFabric",
			Model:    "go-iec61850-interop",
			Revision: "1.0",
		},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	setGoIEDInitialValues(t, srv)

	vs := srv.ValueStore()
	makeOperateHandler := func(stValKey string) iec61850.ControlHandler {
		return iec61850.ControlHandler{
			OnOperate: func(_ context.Context, req iec61850.ControlRequest) error {
				if req.CtlVal == nil {
					return fmt.Errorf("nil CtlVal in operate request")
				}
				boolVal, ok := req.CtlVal.Bool()
				if !ok {
					return fmt.Errorf("ctlVal is not a boolean")
				}
				vs.Set(stValKey, mms.NewBoolean(boolVal))
				return nil
			},
		}
	}

	// SPCSO1 — direct-with-normal-security
	if err := srv.RegisterControl(goLD, "GGIO1.SPCSO1",
		iec61850.CtlModelDirectNormal,
		makeOperateHandler(goLD+"/GGIO1$ST$SPCSO1$stVal")); err != nil {
		t.Fatalf("RegisterControl SPCSO1: %v", err)
	}

	// SPCSO2 — sbo-with-normal-security
	if err := srv.RegisterControl(goLD, "GGIO1.SPCSO2",
		iec61850.CtlModelSBONormal,
		makeOperateHandler(goLD+"/GGIO1$ST$SPCSO2$stVal")); err != nil {
		t.Fatalf("RegisterControl SPCSO2: %v", err)
	}

	// SPCSO3 — sbo-with-enhanced-security (SBOw)
	if err := srv.RegisterControl(goLD, "GGIO1.SPCSO3",
		iec61850.CtlModelSBOEnhanced,
		makeOperateHandler(goLD+"/GGIO1$ST$SPCSO3$stVal")); err != nil {
		t.Fatalf("RegisterControl SPCSO3: %v", err)
	}

	return serveGoIED(t, srv, log)
}

// startGoIEDServerWithShortSBOTimeout starts the same server as
// startGoIEDServerWithControls, but registers SPCSO2 (SBO normal) with a
// short SelectTimeout so that select-expiry tests run fast.
func startGoIEDServerWithShortSBOTimeout(t *testing.T, timeout time.Duration) *goIEDServer {
	t.Helper()

	sclData, err := scl.ParseFile(icdPath(t))
	if err != nil {
		t.Fatalf("scl.ParseFile: %v", err)
	}

	model, err := iec61850.NewServerModelFromSCL(sclData, "InteropIED", "")
	if err != nil {
		t.Fatalf("NewServerModelFromSCL: %v", err)
	}

	log := goIEDLogger(t)
	srv, err := iec61850.NewServer(model, iec61850.ServerOptions{Logger: log, AllowReadOnlyFCWrites: true}) // fixtures write ST
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	setGoIEDInitialValues(t, srv)
	vs := srv.ValueStore()

	if err := srv.RegisterControl(goLD, "GGIO1.SPCSO1",
		iec61850.CtlModelDirectNormal,
		iec61850.ControlHandler{
			OnOperate: func(_ context.Context, req iec61850.ControlRequest) error {
				if b, ok := req.CtlVal.Bool(); ok {
					vs.Set(goLD+"/GGIO1$ST$SPCSO1$stVal", mms.NewBoolean(b))
				}
				return nil
			},
		}); err != nil {
		t.Fatalf("RegisterControl SPCSO1: %v", err)
	}

	if err := srv.RegisterControl(goLD, "GGIO1.SPCSO2",
		iec61850.CtlModelSBONormal,
		iec61850.ControlHandler{
			SelectTimeout: timeout,
			OnOperate: func(_ context.Context, req iec61850.ControlRequest) error {
				if b, ok := req.CtlVal.Bool(); ok {
					vs.Set(sbo2StValKey, mms.NewBoolean(b))
				}
				return nil
			},
		}); err != nil {
		t.Fatalf("RegisterControl SPCSO2: %v", err)
	}

	if err := srv.RegisterControl(goLD, "GGIO1.SPCSO3",
		iec61850.CtlModelSBOEnhanced,
		iec61850.ControlHandler{
			OnOperate: func(_ context.Context, req iec61850.ControlRequest) error {
				if b, ok := req.CtlVal.Bool(); ok {
					vs.Set(sbow3StValKey, mms.NewBoolean(b))
				}
				return nil
			},
		}); err != nil {
		t.Fatalf("RegisterControl SPCSO3: %v", err)
	}

	return serveGoIED(t, srv, log)
}
