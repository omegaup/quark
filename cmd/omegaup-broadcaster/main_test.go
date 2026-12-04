package main

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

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
