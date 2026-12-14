package mgmt

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/labstack/echo/v4"

	"github.com/concrnt/atproto/internal/appview"
)

// resolve-actor answers the appview profile, plus the concrnt profile the
// account was bridged from when its profile record names one in `cckv`.
func TestResolveActorCarriesCckv(t *testing.T) {
	srv, _, _ := setupServer(t)

	const origin = "cckv://con1alice@example.com/concrnt.world/profiles/main"
	fakeAppview := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		actor := r.URL.Query().Get("actor") + r.URL.Query().Get("repo")
		switch r.URL.Path {
		case "/xrpc/app.bsky.actor.getProfile":
			_ = json.NewEncoder(w).Encode(map[string]any{"did": actor, "handle": "someone.example.com"})
		case "/xrpc/com.atproto.repo.getRecord":
			switch actor {
			case "did:plc:bridged":
				_ = json.NewEncoder(w).Encode(map[string]any{"value": map[string]any{"cckv": origin}})
			case "did:plc:native":
				_ = json.NewEncoder(w).Encode(map[string]any{"value": map[string]any{"displayName": "bob"}})
			default:
				w.WriteHeader(http.StatusBadRequest)
			}
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
		}
	}))
	t.Cleanup(fakeAppview.Close)
	srv.appview = appview.NewClient(fakeAppview.URL)

	e := echo.New()
	srv.Register(e)

	call := func(did string) map[string]any {
		t.Helper()
		rec := httptest.NewRecorder()
		e.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/atproto/api/resolve-actor?target="+did, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("status %d: %s", rec.Code, rec.Body)
		}
		var profile map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &profile); err != nil {
			t.Fatal(err)
		}
		return profile
	}

	if got := call("did:plc:bridged")["cckv"]; got != origin {
		t.Fatalf("cckv = %v, want %s", got, origin)
	}
	if profile := call("did:plc:native"); profile["cckv"] != nil {
		t.Fatalf("native account must not carry cckv: %v", profile)
	}
	// No profile record at all: still resolves.
	if profile := call("did:plc:bare"); profile["did"] != "did:plc:bare" || profile["cckv"] != nil {
		t.Fatalf("unexpected profile: %v", profile)
	}
}
