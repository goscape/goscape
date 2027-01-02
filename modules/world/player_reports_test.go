package world

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/goscape/goscape-services/pkg/loginpb"
)

func (a *awayLoginClient) ReportPlayer(ctx context.Context, req *loginpb.ReportPlayerRequest) error {
	return a.call(ctx, req.Reporter+" about "+req.Reported)
}

func (s *Server) testReport(reporter, reported string) {
	s.loginBridgeMod.ReportPlayer(&loginpb.ReportPlayerRequest{Reporter: reporter, Reported: reported})
}

// Reports wait for the login service, and nothing else waits for them.
func TestPlayerReportsArrive(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		away := newAwayLoginClient(errAway)
		s := newDeliveryServer(t, away)
		s.testReport("alice", "bob")
		s.testReport("carl", "bob")
		time.Sleep(time.Hour)
		away.answer(nil)
		// The reports are in a pause of 15 seconds, and the ban is not.
		s.loginBridgeMod.NotifyPlayerBan("staff", "dora", time.Now().Add(time.Hour))
		synctest.Wait()
		if _, accepted := away.seen(); !slices.Equal(accepted, []string{"ban dora"}) {
			t.Errorf("accepted %q, want the ban first", accepted)
		}
		time.Sleep(loginRetryMax)
		synctest.Wait()
		if _, accepted := away.seen(); !slices.Equal(accepted, []string{"ban dora", "alice about bob", "carl about bob"}) {
			t.Errorf("accepted %q", accepted)
		}
		// It starts again after it has come to an end.
		s.testReport("dora", "bob")
		synctest.Wait()
		if _, accepted := away.seen(); len(accepted) != 4 {
			t.Errorf("accepted %q", accepted)
		}
		s.saveWg.Wait()
	})
}

// Players can press the button for as long as they like.
func TestPlayerReportsAreBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		away := newAwayLoginClient(errAway)
		s := newDeliveryServer(t, away)
		s.testReport("alice", "bob")
		synctest.Wait() // one is on its way
		for i := range maxPlayerReports + 100 {
			s.testReport("alice", fmt.Sprint(i))
		}
		away.answer(nil)
		s.saveWg.Wait()
		if _, accepted := away.seen(); len(accepted) != 1+maxPlayerReports || accepted[maxPlayerReports] != fmt.Sprintf("alice about %d", maxPlayerReports-1) {
			t.Errorf("accepted %d reports, want %d", len(accepted), 1+maxPlayerReports)
		}
	})
}

// A login service that does not know the call, or refuses what it says, gets
// each of them once.
func TestPlayerReportsNobodyTakes(t *testing.T) {
	for _, code := range []codes.Code{codes.Unimplemented, codes.InvalidArgument} {
		synctest.Test(t, func(t *testing.T) {
			away := newAwayLoginClient(status.Error(code, "no"))
			s := newDeliveryServer(t, away)
			s.testReport("alice", "bob")
			s.testReport("carl", "bob")
			s.saveWg.Wait()
			if attempts, _ := away.seen(); len(attempts) != 2 || attempts[1] != 0 {
				t.Errorf("%s: attempts %v, want two at once", code, attempts)
			}
		})
	}
}
