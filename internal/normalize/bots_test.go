package normalize

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestBotRegistryLookupAndRefresh(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`[
			{"name":"streamelements","bot_id":"100135110","owner":"jvpeek","owner_id":"549112855"},
			{"name":"totally_not_seki_bot","bot_id":"","owner":"souseiseki87","owner_id":"21933167"}
		]`))
	}))
	defer srv.Close()

	reg := NewBotRegistry(srv.URL)
	if err := reg.Refresh(context.Background()); err != nil {
		t.Fatalf("refresh: %v", err)
	}

	if b := reg.Lookup("100135110", "StreamElements"); b == nil || !b.IsBot || b.Owner != "jvpeek" {
		t.Fatalf("expected bot match by ID, got %+v", b)
	}
	if b := reg.Lookup("999", "Totally_Not_Seki_Bot"); b == nil || !b.IsBot || b.Owner != "souseiseki87" {
		t.Fatalf("expected bot match by name when bot_id empty, got %+v", b)
	}
	if b := reg.Lookup("12345", "normaluser"); b != nil {
		t.Fatalf("expected nil for non-bot, got %+v", b)
	}
}
