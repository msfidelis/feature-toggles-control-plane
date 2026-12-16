package grpcapi

import (
	"context"
	"log/slog"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "control-plane/gen/toggles/v1"
	"control-plane/internal/hub"
	"control-plane/internal/toggle"
)

func (s *Server) receive(ctx context.Context, session *hub.Session, log *slog.Logger,
	incoming <-chan *pb.StreamTogglesRequest, recvErr <-chan error) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-recvErr:
			return endOfStream(err)
		case msg := <-incoming:
			var err error
			switch m := msg.Message.(type) {
			case *pb.StreamTogglesRequest_Ack:
				err = session.Ack(m.Ack.Revision)
			case *pb.StreamTogglesRequest_Nack:
				reason := cleanReason(m.Nack.Error)
				log.Warn("data plane rejeitou a revisão", "revision", m.Nack.Revision, "reason", reason)
				err = session.Nack(m.Nack.Revision, reason)
			case *pb.StreamTogglesRequest_Pull:
				s.hub.Pull(session)
			default:
				return status.Error(codes.InvalidArgument, "após o subscribe só são aceitos ack, nack e pull")
			}
			if err != nil {
				return status.Error(codes.InvalidArgument, err.Error())
			}
		}
	}
}

// cleanReason limita o texto e remove o que o Postgres não aceita em TEXT.
func cleanReason(s string) string {
	if len(s) > maxNackError {
		s = s[:maxNackError]
	}
	return strings.ReplaceAll(strings.ToValidUTF8(s, ""), "\x00", "")
}

var reasons = map[hub.Kind]pb.SnapshotReason{
	hub.Initial:  pb.SnapshotReason_SNAPSHOT_REASON_INITIAL,
	hub.Periodic: pb.SnapshotReason_SNAPSHOT_REASON_PERIODIC,
	hub.Resync:   pb.SnapshotReason_SNAPSHOT_REASON_RESYNC,
	hub.Pull:     pb.SnapshotReason_SNAPSHOT_REASON_PULL,
}

func encode(p hub.Push) *pb.StreamTogglesResponse {
	out := &pb.StreamTogglesResponse{Namespace: p.Snapshot.Namespace}
	if p.Kind == hub.Delta {
		out.Message = &pb.StreamTogglesResponse_Delta{Delta: &pb.Delta{
			FromRevision: p.From, ToRevision: p.Snapshot.Revision,
			Upserted: encodeToggles(p.Upserted), RemovedKeys: p.Removed,
		}}
		return out
	}
	out.Message = &pb.StreamTogglesResponse_Snapshot{Snapshot: &pb.Snapshot{
		Revision: p.Snapshot.Revision, Reason: reasons[p.Kind], Toggles: encodeToggles(p.Snapshot.Toggles),
	}}
	return out
}

func encodeToggles(in []toggle.Toggle) []*pb.Toggle {
	out := make([]*pb.Toggle, 0, len(in))
	for _, t := range in {
		m := &pb.Toggle{Key: t.Key, Description: t.Description, Revision: t.Revision, UpdatedAt: timestamppb.New(t.UpdatedAt)}
		// O valor foi validado na escrita. Se estiver corrompido, segue vazio e
		// o cliente responde com NACK.
		v, _ := t.Decode()
		switch v := v.(type) {
		case bool:
			m.Value = &pb.Toggle_BoolValue{BoolValue: v}
		case string:
			m.Value = &pb.Toggle_StringValue{StringValue: v}
		case float64:
			m.Value = &pb.Toggle_NumberValue{NumberValue: v}
		default:
			if t.Type == toggle.JSON {
				m.Value = &pb.Toggle_JsonValue{JsonValue: string(t.Value)}
			}
		}
		out = append(out, m)
	}
	return out
}
