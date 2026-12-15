package focus

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"testing"
)

func TestJoinedAudienceDoesNotInferExclusivityFromIncompleteResponse(t *testing.T) {
	const wanted = "!exact:matrix.example.invalid"
	for _, tc := range []struct {
		reply string
		valid bool
	}{
		{`{"joined":{"@human:matrix.example.invalid":{"display_name":"not needed"},"@ghost:matrix.example.invalid":{}}}`, true},
		{`{"joined":{}}`, false}, {`{}`, false}, {`{"joined":null}`, false},
		{`{"joined":{"@ghost:matrix.example.invalid":null}}`, false},
		{`{"joined":{"*":{}}}`, false},
	} {
		calls := 0
		a := authForTest(t, func(r *http.Request) (*http.Response, error) {
			calls++
			if r.Method != "GET" || r.URL.Path != "/_matrix/client/v3/rooms/"+wanted+"/joined_members" ||
				r.Header.Get("Authorization") != "Bearer "+clientBearer {
				t.Fatal("joined audience escaped exact verified room")
			}
			return mockReply(200, tc.reply), nil
		})
		users, e := a.ReadJoinedUsers(context.Background(), wanted, func() bool { return true })
		if tc.valid {
			if e != nil || !slices.Equal(users, []string{"@ghost:matrix.example.invalid", "@human:matrix.example.invalid"}) {
				t.Fatal("did not expose exact IDs only")
			}
		} else if !errors.Is(e, ErrJoinedUsers) || len(users) != 0 {
			t.Fatal("invalid joined audience inferred as useful")
		}
		if _, e = a.ReadJoinedUsers(context.Background(), wanted, func() bool { return false }); !errors.Is(e, ErrJoinedUsers) || calls != 1 {
			t.Fatal("obsolete audience claim still contacted server")
		}
	}
}
