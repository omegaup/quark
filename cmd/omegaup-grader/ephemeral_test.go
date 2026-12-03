package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io/ioutil"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"testing"

	"github.com/omegaup/quark/common"
	"github.com/omegaup/quark/grader"
	"github.com/omegaup/quark/runner"
)

func newGraderContext(t *testing.T) *grader.Context {
	dirname, err := ioutil.TempDir("/tmp", "quark-")
	if err != nil {
		t.Fatalf("Failed to create temporary directory: %s", err)
	}
	ctx, err := grader.NewContext(bytes.NewBufferString(
		fmt.Sprintf(
			`{
				"DB": {
					"Driver": "sqlite3",
					"DataSourceName": ":memory:"
				},
				"Logging": {"File": "stderr"},
				"InputManager": {"CacheSize": 1048576},
				"Grader": {
				  "RuntimePath": %q,
				  "Ephemeral": {"EphemeralSizeLimit": 1048576}
				},
				"Runner": {
				  "RuntimePath": %q
				}
			}`,
			path.Join(dirname, "grader"),
			path.Join(dirname, "runner"),
		),
	))
	if err != nil {
		t.Fatalf("Failed to create context: %s", err)
	}
	ctx.Config.Runner.PreserveFiles = os.Getenv("PRESERVE") != ""

	if err := os.MkdirAll(ctx.Config.Grader.RuntimePath, 0755); err != nil {
		t.Fatalf("Failed to create the grader runtime directory: %s", err)
	}
	if err := os.MkdirAll(ctx.Config.Runner.RuntimePath, 0755); err != nil {
		t.Fatalf("Failed to create the runner runtime directory: %s", err)
	}

	return ctx
}

func runnerRequestRun(t *testing.T, ctx *grader.Context, ts *httptest.Server) error {
	t.Helper()

	baseURL, err := url.Parse(ts.URL)
	if err != nil {
		return err
	}
	requestURL, err := url.Parse(ts.URL + "/run/request/")
	if err != nil {
		return err
	}
	resp, err := ts.Client().Get(requestURL.String())
	if err != nil {
		t.Errorf("Failed to request a run: %s", err)
		return err
	}
	defer resp.Body.Close()

	decoder := json.NewDecoder(resp.Body)
	var run common.Run
	if err := decoder.Decode(&run); err != nil {
		t.Errorf("Failed to decode run request: %s", err)
		return err
	}
	uploadURL, err := url.Parse(fmt.Sprintf("%s/run/%d/results/", ts.URL, run.AttemptID))
	if err != nil {
		t.Errorf("Failed to parse result URL: %s", err)
		return err
	}

	var buf bytes.Buffer
	var contentType string
	{
		multipartWriter := multipart.NewWriter(&buf)
		contentType = multipartWriter.FormDataContentType()
		filesWriter, err := multipartWriter.CreateFormFile("file", "files.zip")
		if err != nil {
			t.Errorf("Failed to create files.zip multipart writer: %s", err)
			return err
		}

		inputManager := common.NewInputManager(&ctx.Context)
		inputRef, err := inputManager.Add(
			run.InputHash,
			runner.NewInputFactory(ts.Client(), &ctx.Config, baseURL, ""),
		)
		if err != nil {
			t.Errorf("Failed to add input to input manager: %s", err)
			return err
		}
		defer inputRef.Release()

		result, err := runner.Grade(&ctx.Context, filesWriter, &run, inputRef.Input, &runner.NoopSandbox{})
		if err != nil {
			t.Errorf("Failed to grade run: %s", err)
			return err
		}

		runner.NoopSandboxFixupResult(result)

		resultWriter, err := multipartWriter.CreateFormFile("file", "details.json")
		if err != nil {
			t.Errorf("Failed to create details.json multipart writer: %s", err)
			return err
		}
		if err := json.NewEncoder(resultWriter).Encode(result); err != nil {
			t.Errorf("Failed to write run results: %s", err)
			return err
		}
		multipartWriter.Close()
	}

	req := &http.Request{
		Method: "POST",
		URL:    uploadURL,
		Header: map[string][]string{
			"Content-Type": {contentType},
		},
		Body: ioutil.NopCloser(&buf),
	}
	response, err := ts.Client().Do(req)
	if err != nil {
		t.Errorf("Failed to upload final results: %s", err)
		return err
	}
	response.Body.Close()

	return nil
}

func TestEphemeralGrader(t *testing.T) {
	ctx := newGraderContext(t)
	if !ctx.Config.Runner.PreserveFiles {
		defer os.RemoveAll(path.Dir(ctx.Config.Grader.RuntimePath))
	}
	ephemeralRunManager := grader.NewEphemeralRunManager(ctx)
	if err := ephemeralRunManager.Initialize(); err != nil {
		t.Fatalf("Failed to fully initalize the ephemeral run manager: %s", err)
	}
	mux := http.NewServeMux()
	registerEphemeralHandlers(ctx, mux, ephemeralRunManager)
	registerRunnerHandlers(ctx, mux, nil, true)
	ts := httptest.NewServer(mux)
	defer ts.Close()

	go func() {
		err := runnerRequestRun(t, ctx, ts)
		if err != nil {
			panic(err)
		}
	}()

	prePushURL, err := url.Parse(ts.URL + "/ephemeral/run/new/")
	if err != nil {
		panic(err)
	}
	req := &http.Request{
		Method: "POST",
		URL:    prePushURL,
		Header: map[string][]string{
			"Content-Type": {"application/json"},
		},
		Body: ioutil.NopCloser(bytes.NewBufferString(`
			{
				"source": "print 3",
				"language": "py",
				"input": {
					"cases": {
						"0": {
							"in": "1 2",
							"out": "3",
							"weight": 1
						},
						"1": {
							"in": "2 3",
							"out": "5",
							"weight": 1
						}
					}
				}
			}
		`)),
	}
	res, err := ts.Client().Do(req)
	if err != nil {
		t.Fatalf("Failed to create ephemeral run request: %v", err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("Failed to request ephemeral run: Status %v, headers: %v", res.StatusCode, res.Header)
	}

	if _, err := ioutil.ReadAll(res.Body); err != nil {
		t.Fatalf("Failed to read all: %v", err)
	}
}

func validEphemeralRunRequestBody() []byte {
	return []byte(`{
		"source": "print 3",
		"language": "py",
		"input": {
			"cases": {
				"0": {
					"in": "1 2",
					"out": "3",
					"weight": 1
				},
				"1": {
					"in": "2 3",
					"out": "5",
					"weight": 1
				}
			}
		}
	}`)
}

func bodyPaddedToSize(t *testing.T, body []byte, size int) []byte {
	t.Helper()
	if len(body) > size {
		t.Fatalf("Request body is already %d bytes; cannot pad it to %d", len(body), size)
	}

	paddedBody := append([]byte(nil), body...)
	return append(paddedBody, bytes.Repeat([]byte(" "), size-len(paddedBody))...)
}

func cleanupGraderTestContext(t *testing.T, ctx *grader.Context) {
	t.Helper()
	if !ctx.Config.Runner.PreserveFiles {
		t.Cleanup(func() {
			os.RemoveAll(path.Dir(ctx.Config.Grader.RuntimePath))
		})
	}
}

func newEphemeralTestServer(t *testing.T, ctx *grader.Context) *httptest.Server {
	t.Helper()

	ephemeralRunManager := grader.NewEphemeralRunManager(ctx)
	if err := ephemeralRunManager.Initialize(); err != nil {
		t.Fatalf("Failed to initialize the ephemeral run manager: %s", err)
	}

	mux := http.NewServeMux()
	registerEphemeralHandlers(ctx, mux, ephemeralRunManager)
	registerRunnerHandlers(ctx, mux, nil, true)

	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)
	return ts
}

func postEphemeralRunRequest(
	t *testing.T,
	ts *httptest.Server,
	body []byte,
) *http.Response {
	t.Helper()

	req, err := http.NewRequest(
		http.MethodPost,
		ts.URL+"/ephemeral/run/new/",
		bytes.NewReader(body),
	)
	if err != nil {
		t.Fatalf("Failed to create ephemeral run request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")

	res, err := ts.Client().Do(req)
	if err != nil {
		t.Fatalf("Failed to execute ephemeral run request: %v", err)
	}
	return res
}

// finishAcceptedEphemeralRequest runs a queued request to completion. It is
// also used when a rejection test unexpectedly receives HTTP 200, so that the
// test does not leave a runner blocked waiting for the request to finish.
func finishAcceptedEphemeralRequest(
	t *testing.T,
	ctx *grader.Context,
	ts *httptest.Server,
	res *http.Response,
) {
	t.Helper()
	if res.StatusCode != http.StatusOK {
		return
	}

	runnerDone := make(chan error, 1)
	go func() {
		runnerDone <- runnerRequestRun(t, ctx, ts)
	}()

	if _, err := ioutil.ReadAll(res.Body); err != nil {
		t.Errorf("Failed to read ephemeral run response: %v", err)
	}
	if err := <-runnerDone; err != nil {
		t.Errorf("Failed to complete queued ephemeral run: %v", err)
	}
}

// snapshotPaths returns every path under root, so tests can detect files or
// directories created by a rejected request.
func snapshotPaths(t *testing.T, root string) map[string]struct{} {
	t.Helper()
	paths := map[string]struct{}{}
	err := filepath.Walk(root, func(p string, _ os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		paths[p] = struct{}{}
		return nil
	})
	if err != nil {
		t.Fatalf("Failed to walk %s: %v", root, err)
	}
	return paths
}

func assertNoNewPaths(t *testing.T, before, after map[string]struct{}) {
	t.Helper()
	for p := range after {
		if _, ok := before[p]; !ok {
			t.Errorf("Rejected request left behind %q", p)
		}
	}
}

func TestEphemeralGraderRejectsEntireOversizedRequestBody(t *testing.T) {
	tests := []struct {
		name string
		body func(*testing.T) []byte
	}{
		{
			name: "valid JSON followed by 5 MiB of whitespace",
			body: func(t *testing.T) []byte {
				return append(
					validEphemeralRunRequestBody(),
					bytes.Repeat([]byte(" "), 5<<20)...,
				)
			},
		},
		{
			name: "1024 bytes followed by one extra byte",
			body: func(t *testing.T) []byte {
				body := bodyPaddedToSize(t, validEphemeralRunRequestBody(), 1024)
				body = append(body, ' ')
				if len(body) != 1025 {
					t.Fatalf("Expected request body to be 1025 bytes, got %d", len(body))
				}
				return body
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx := newGraderContext(t)
			cleanupGraderTestContext(t, ctx)
			ctx.Config.Grader.Ephemeral.EphemeralRequestLimit = 1024

			ts := newEphemeralTestServer(t, ctx)
			before := snapshotPaths(t, ctx.Config.Grader.RuntimePath)

			res := postEphemeralRunRequest(t, ts, test.body(t))
			defer res.Body.Close()

			// If the implementation regresses and accepts this request, finish
			// the run before checking the filesystem and failing the test.
			finishAcceptedEphemeralRequest(t, ctx, ts, res)

			if res.StatusCode != http.StatusRequestEntityTooLarge {
				t.Errorf(
					"Expected status %v, got %v",
					http.StatusRequestEntityTooLarge,
					res.StatusCode,
				)
			}

			after := snapshotPaths(t, ctx.Config.Grader.RuntimePath)
			assertNoNewPaths(t, before, after)
		})
	}
}

func TestEphemeralGraderRequestAtLimit(t *testing.T) {
	ctx := newGraderContext(t)
	cleanupGraderTestContext(t, ctx)
	ctx.Config.Grader.Ephemeral.EphemeralRequestLimit = 1024

	ts := newEphemeralTestServer(t, ctx)
	body := bodyPaddedToSize(t, validEphemeralRunRequestBody(), 1024)
	res := postEphemeralRunRequest(t, ts, body)
	defer res.Body.Close()

	finishAcceptedEphemeralRequest(t, ctx, ts, res)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("Expected status %v for a request at the limit, got %v", http.StatusOK, res.StatusCode)
	}
}

func TestEphemeralGraderRequestLimitDisabled(t *testing.T) {
	ctx := newGraderContext(t)
	cleanupGraderTestContext(t, ctx)
	ctx.Config.Grader.Ephemeral.EphemeralRequestLimit = 0

	ts := newEphemeralTestServer(t, ctx)
	body := append(
		validEphemeralRunRequestBody(),
		bytes.Repeat([]byte(" "), 5<<20)...,
	)
	res := postEphemeralRunRequest(t, ts, body)
	defer res.Body.Close()

	finishAcceptedEphemeralRequest(t, ctx, ts, res)
	if res.StatusCode != http.StatusOK {
		t.Fatalf(
			"Expected status %v when the request limit is disabled, got %v",
			http.StatusOK,
			res.StatusCode,
		)
	}
}
