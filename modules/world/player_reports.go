package world

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/goscape/goscape-services/pkg/loginpb"
	"github.com/zsrv/goscape/pkg/io/protocol/revision"
)

// maxPlayerReports is how many reports of players wait for the login service
// at most, when it is away for long. What comes on top is lost.
const maxPlayerReports = 1000

// playerReports takes what players report of each other ("Report abuse") to
// the login service, which keeps it for staff. TS posts it to its logger
// thread; the line in the log that stands for that here is LoggerBridge's.
//
// The reports have a queue of their own, sent one after the other and each
// until it is accepted: whatever players do with that button, no save, ban or
// mute waits for it.
type playerReports struct {
	client LoginClient
	log    *slog.Logger
	// ctx is Server.bridgesCtx, and deliver Server.untilAccepted.
	ctx     context.Context
	deliver func(ctx context.Context, what, username string, call func(context.Context) error)
	// wg is Server.saveWg, which Shutdown waits for.
	wg *sync.WaitGroup

	mu      sync.Mutex
	waiting []*loginpb.ReportPlayerRequest
	sending bool
	full    bool // said in the log that reports are lost
	older   bool // said in the log that the login service takes none
}

// add never waits: it is called from the tick.
func (r *playerReports) add(req *loginpb.ReportPlayerRequest) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.waiting) >= maxPlayerReports {
		if !r.full {
			r.log.Error("lost: player reports, until the login service takes the ones that wait for it", slog.Int("waiting", len(r.waiting)))
		}
		r.full = true
		return
	}
	r.waiting = append(r.waiting, req)
	if !r.sending {
		r.sending = true
		r.wg.Go(r.send)
	}
}

// send goes on until nothing is left.
func (r *playerReports) send() {
	for {
		r.mu.Lock()
		if len(r.waiting) == 0 {
			r.waiting, r.sending, r.full = nil, false, false
			r.mu.Unlock()
			return
		}
		req := r.waiting[0]
		r.waiting = r.waiting[1:]
		r.mu.Unlock()
		r.deliver(r.ctx, "player report", req.Reporter, func(ctx context.Context) error {
			err := r.client.ReportPlayer(ctx, req)
			if status.Code(err) != codes.Unimplemented {
				return err
			}
			// Nothing else is given up for this (neverAccepted): a save waits
			// for the right login service.
			r.mu.Lock()
			defer r.mu.Unlock()
			if !r.older {
				r.older = true
				r.log.Warn("the login service is older than this world and takes no player reports: they are lost")
			}
			return nil
		})
	}
}

// reportPlayer notes that p has reported somebody. It is where p stands that
// helps whoever reads it, and the stay of p that the events go by.
func (s *Server) reportPlayer(p *Player, offender string, reason ReportAbuseReason) {
	s.loginBridgeMod.ReportPlayer(&loginpb.ReportPlayerRequest{
		Reporter: p.username, Reported: offender, Reason: int32(reason), At: timestamppb.New(time.Now()),
		NodeId: int32(s.cfg.NodeID), Profile: s.cfg.NodeProfile, Revision: revision.Expected,
		SessionUuid: p.session, X: int32(p.x), Z: int32(p.z), Level: int32(p.level),
	})
}
