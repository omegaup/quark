package main

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/omegaup/quark/broadcaster"
	"github.com/omegaup/quark/common"
)

func TestRequestAuthorization(t *testing.T) {
	tests := []struct {
		name       string
		header     string
		cookies    string
		want       broadcaster.Authorization
		wantHeader string
		wantCookie string
	}{
		{
			name: "anonymous",
		},
		{
			name:       "session",
			cookies:    "ouat=session",
			want:       broadcaster.Authorization{Cookie: "session"},
			wantCookie: "ouat=session",
		},
		{
			name:       "header token",
			header:     "token header-token",
			want:       broadcaster.Authorization{APIToken: "header-token"},
			wantHeader: "token header-token",
		},
		{
			name:       "websocket cookie token",
			cookies:    "api_token=cookie-token",
			want:       broadcaster.Authorization{APIToken: "cookie-token"},
			wantHeader: "token cookie-token",
		},
		{
			name:       "header over session",
			header:     "token header-token",
			cookies:    "ouat=session",
			want:       broadcaster.Authorization{APIToken: "header-token"},
			wantHeader: "token header-token",
		},
		{
			name:       "cookie token over session",
			cookies:    "ouat=session; api_token=cookie-token",
			want:       broadcaster.Authorization{APIToken: "cookie-token"},
			wantHeader: "token cookie-token",
		},
		{
			name:       "header over both cookies",
			header:     "token header-token",
			cookies:    "ouat=session; api_token=cookie-token",
			want:       broadcaster.Authorization{APIToken: "header-token"},
			wantHeader: "token header-token",
		},
		{
			name:       "invalid token still wins",
			header:     "token invalid",
			cookies:    "api_token=cookie-token; ouat=session",
			want:       broadcaster.Authorization{APIToken: "invalid"},
			wantHeader: "token invalid",
		},
		{
			name:       "other scheme uses cookie token",
			header:     "Bearer ignored",
			cookies:    "api_token=cookie-token; ouat=session",
			want:       broadcaster.Authorization{APIToken: "cookie-token"},
			wantHeader: "token cookie-token",
		},
		{
			name:       "other scheme uses session",
			header:     "Bearer ignored",
			cookies:    "ouat=session",
			want:       broadcaster.Authorization{Cookie: "session"},
			wantCookie: "ouat=session",
		},
		{
			name:       "empty header uses cookie token",
			header:     "token ",
			cookies:    "api_token=cookie-token; ouat=session",
			want:       broadcaster.Authorization{APIToken: "cookie-token"},
			wantHeader: "token cookie-token",
		},
		{
			name:       "empty tokens use session",
			header:     "token ",
			cookies:    "api_token=; ouat=session",
			want:       broadcaster.Authorization{Cookie: "session"},
			wantCookie: "ouat=session",
		},
	}

	config := common.DefaultConfig()
	ctx, err := common.NewContext(&config)
	if err != nil {
		t.Fatal(err)
	}
	defer ctx.Close()

	type forwarded struct {
		authorization string
		cookie        string
	}
	requests := make(chan forwarded, 1)

	frontend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests <- forwarded{
			authorization: r.Header.Get("Authorization"),
			cookie:        r.Header.Get("Cookie"),
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"user":"test"}`))
	}))
	defer frontend.Close()

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, "/?filter=/all-events", nil)
			r.Header.Set("Authorization", tt.header)
			r.Header.Set("Cookie", tt.cookies)

			auth := requestAuthorization(r)
			if auth != tt.want {
				t.Fatalf("requestAuthorization() = %+v, want %+v", auth, tt.want)
			}

			validateURL, err := url.Parse(frontend.URL + "/api/user/validateFilter/")
			if err != nil {
				t.Fatal(err)
			}

			if _, err := broadcaster.NewSubscriber(
				ctx,
				frontend.Client(),
				validateURL,
				auth,
				"/all-events",
				nil,
			); err != nil {
				t.Fatalf("NewSubscriber: %v", err)
			}

			got := <-requests
			if got.authorization != tt.wantHeader || got.cookie != tt.wantCookie {
				t.Errorf(
					"forwarded Authorization=%q Cookie=%q, want Authorization=%q Cookie=%q",
					got.authorization,
					got.cookie,
					tt.wantHeader,
					tt.wantCookie,
				)
			}
		})
	}
}

func TestEventsHandlerAuthentication(t *testing.T) {
	const testWaitTimeout = 5 * time.Second

	tests := []struct {
		name           string
		useWebSocket   bool
		header         string
		cookies        string
		frontendStatus int
		frontendBody   string
		wantStatus     int
		wantBody       string
		wantHeader     string
		wantCookie     string
	}{
		{
			name:           "SSE authorization token overrides cookies",
			header:         "token header-token",
			cookies:        "api_token=cookie-token; ouat=session",
			frontendStatus: http.StatusOK,
			frontendBody:   `{"user":"test"}`,
			wantStatus:     http.StatusOK,
			wantHeader:     "token header-token",
		},
		{
			name:           "WebSocket api_token cookie overrides ouat",
			useWebSocket:   true,
			cookies:        "api_token=cookie-token; ouat=session",
			frontendStatus: http.StatusOK,
			frontendBody:   `{"user":"test"}`,
			wantStatus:     http.StatusSwitchingProtocols,
			wantHeader:     "token cookie-token",
		},
		{
			name:           "SSE ouat fallback",
			cookies:        "ouat=session",
			frontendStatus: http.StatusOK,
			frontendBody:   `{"user":"test"}`,
			wantStatus:     http.StatusOK,
			wantCookie:     "ouat=session",
		},
		{
			name:           "SSE empty token fallback to ouat",
			header:         "token ",
			cookies:        "api_token=; ouat=session",
			frontendStatus: http.StatusOK,
			frontendBody:   `{"user":"test"}`,
			wantStatus:     http.StatusOK,
			wantCookie:     "ouat=session",
		},
		{
			name:           "SSE empty token and empty cookies fallback to anonymous",
			header:         "token ",
			cookies:        "api_token=",
			frontendStatus: http.StatusOK,
			frontendBody:   `{"user":"test"}`,
			wantStatus:     http.StatusOK,
		},
		{
			name:           "SSE rejected credential returns upstream status",
			header:         "token invalid-token",
			cookies:        "api_token=cookie-token; ouat=session",
			frontendStatus: http.StatusForbidden,
			frontendBody:   `{"status":"error"}`,
			wantStatus:     http.StatusForbidden,
			wantBody:       `{"status":"error"}`,
			wantHeader:     "token invalid-token",
		},
	}

	type forwarded struct {
		path          string
		filter        string
		authorization string
		cookie        string
	}

	bConfig := common.DefaultConfig()
	bCtx, err := common.NewContext(&bConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer bCtx.Close()

	// Broadcaster has no shutdown hook; share one loop across subtests and
	// verify each per-connection handler terminates cleanly.
	b := broadcaster.NewBroadcaster(bCtx, &PrometheusMetrics{})
	go b.Run()

	waitForSignal := func(t *testing.T, ch <-chan struct{}, label string) {
		t.Helper()
		timer := time.NewTimer(testWaitTimeout)
		defer timer.Stop()
		select {
		case <-ch:
		case <-timer.C:
			t.Fatalf("timed out after %s waiting for %s", testWaitTimeout, label)
		}
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			requests := make(chan forwarded, 2)
			frontend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests <- forwarded{
					path:          r.URL.Path,
					filter:        r.URL.Query().Get("filter"),
					authorization: r.Header.Get("Authorization"),
					cookie:        r.Header.Get("Cookie"),
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tt.frontendStatus)
				_, _ = w.Write([]byte(tt.frontendBody))
			}))
			defer frontend.Close()

			config := common.DefaultConfig()
			config.Broadcaster.FrontendURL = frontend.URL
			ctx, err := common.NewContext(&config)
			if err != nil {
				t.Fatal(err)
			}
			defer ctx.Close()

			frontendClient := frontend.Client()
			frontendClient.Timeout = testWaitTimeout

			handlerDone := make(chan struct{}, 1)
			eventsHandler := newEventsHandler(func() *common.Context { return ctx }, b, frontendClient)
			eventsServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				defer func() {
					select {
					case handlerDone <- struct{}{}:
					default:
					}
				}()
				eventsHandler.ServeHTTP(w, r)
			}))
			defer eventsServer.Close()

			if tt.useWebSocket {
				wsURL := "ws" + strings.TrimPrefix(eventsServer.URL, "http") + "/?filter=/all-events"
				reqHeaders := http.Header{}
				if tt.header != "" {
					reqHeaders.Set("Authorization", tt.header)
				}
				if tt.cookies != "" {
					reqHeaders.Set("Cookie", tt.cookies)
				}
				dialer := websocket.Dialer{
					HandshakeTimeout: testWaitTimeout,
					Subprotocols:     []string{"com.omegaup.events"},
				}
				conn, resp, err := dialer.Dial(wsURL, reqHeaders)
				if resp != nil && resp.Body != nil {
					defer resp.Body.Close()
				}
				if err != nil {
					t.Fatalf("websocket Dial failed: %v", err)
				}
				defer func() {
					if conn != nil {
						_ = conn.Close()
					}
				}()

				if resp.StatusCode != tt.wantStatus {
					t.Fatalf("upgrade status = %d, want %d", resp.StatusCode, tt.wantStatus)
				}
				if gotProto := conn.Subprotocol(); gotProto != "com.omegaup.events" {
					t.Fatalf("websocket subprotocol = %q, want %q", gotProto, "com.omegaup.events")
				}
				_ = conn.WriteControl(
					websocket.CloseMessage,
					websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""),
					time.Now().Add(testWaitTimeout),
				)
				_ = conn.Close()
				conn = nil
				waitForSignal(t, handlerDone, "WebSocket events handler termination")
			} else {
				reqCtx, cancel := context.WithTimeout(context.Background(), testWaitTimeout)
				defer cancel()

				req, err := http.NewRequestWithContext(
					reqCtx,
					http.MethodGet,
					eventsServer.URL+"/?filter=/all-events",
					nil,
				)
				if err != nil {
					t.Fatal(err)
				}
				req.Close = true
				req.Header.Set("Accept", "text/event-stream")
				if tt.header != "" {
					req.Header.Set("Authorization", tt.header)
				}
				if tt.cookies != "" {
					req.Header.Set("Cookie", tt.cookies)
				}

				client := eventsServer.Client()
				client.Timeout = testWaitTimeout
				resp, err := client.Do(req)
				if err != nil {
					t.Fatalf("events GET failed: %v", err)
				}
				defer resp.Body.Close()

				if resp.StatusCode != tt.wantStatus {
					t.Fatalf("status = %d, want %d", resp.StatusCode, tt.wantStatus)
				}
				if tt.wantStatus == http.StatusOK {
					if gotType := resp.Header.Get("Content-Type"); gotType != "text/event-stream" {
						t.Fatalf("Content-Type = %q, want %q", gotType, "text/event-stream")
					}
				}
				if tt.wantBody != "" {
					body, err := io.ReadAll(resp.Body)
					if err != nil {
						t.Fatalf("reading response body: %v", err)
					}
					if string(body) != tt.wantBody {
						t.Fatalf("body = %q, want %q", string(body), tt.wantBody)
					}
				}
				cancel()
				_ = resp.Body.Close()
				waitForSignal(t, handlerDone, "SSE events handler termination")
			}

			var got forwarded
			timer := time.NewTimer(testWaitTimeout)
			defer timer.Stop()
			select {
			case got = <-requests:
			case <-timer.C:
				t.Fatalf("timed out after %s waiting for /api/user/validateFilter/ request", testWaitTimeout)
			}

			if got.path != "/api/user/validateFilter/" || got.filter != "/all-events" {
				t.Errorf(
					"validateFilter path=%q filter=%q, want path=%q filter=%q",
					got.path,
					got.filter,
					"/api/user/validateFilter/",
					"/all-events",
				)
			}
			if got.authorization != tt.wantHeader || got.cookie != tt.wantCookie {
				t.Errorf(
					"forwarded Authorization=%q Cookie=%q, want Authorization=%q Cookie=%q",
					got.authorization,
					got.cookie,
					tt.wantHeader,
					tt.wantCookie,
				)
			}
		})
	}
}
