// Package client é um cliente mock: mantém os toggles de um namespace em
// memória e imprime cada mensagem recebida.
package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	"google.golang.org/grpc"

	pb "data-plane/gen/toggles/v1"
)

const (
	minBackoff = 500 * time.Millisecond
	maxBackoff = 10 * time.Second
)

type Client struct {
	Conn      grpc.ClientConnInterface
	Namespace string
	ClientID  string
	// PullInterval é o intervalo do pull proativo; zero o desativa.
	PullInterval time.Duration
	// RejectKey faz o cliente responder NACK a mensagens com esta chave.
	// Serve para demonstrar a rejeição.
	RejectKey string
	Out       io.Writer
	Log       *slog.Logger

	revision int64
	toggles  map[string]*pb.Toggle
}

// Run mantém o stream aberto até ctx terminar. Entre quedas, o último estado
// conhecido continua em memória.
func (c *Client) Run(ctx context.Context) {
	backoff := minBackoff
	for ctx.Err() == nil {
		received, err := c.stream(ctx)
		if ctx.Err() != nil {
			return
		}
		if received {
			backoff = minBackoff
		}
		// Jitter total evita que todos reconectem juntos após uma queda.
		wait := rand.N(backoff)
		c.Log.Warn("stream encerrado; mantendo último estado", "error", err, "revision", c.revision, "retry_in", wait)
		select {
		case <-ctx.Done():
		case <-time.After(wait):
		}
		backoff = min(backoff*2, maxBackoff)
	}
}

func (c *Client) stream(ctx context.Context) (received bool, err error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := pb.NewToggleDiscoveryServiceClient(c.Conn).StreamToggles(ctx)
	if err != nil {
		return false, err
	}
	// Em falha, Send devolve só io.EOF; o status real vem de Recv.
	send := func(m *pb.StreamTogglesRequest) error {
		if err := stream.Send(m); err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		return nil
	}
	err = send(&pb.StreamTogglesRequest{Message: &pb.StreamTogglesRequest_Subscribe{
		Subscribe: &pb.Subscribe{Namespace: c.Namespace, ClientId: c.ClientID},
	}})
	if err != nil {
		return false, err
	}
	type incoming struct {
		msg *pb.StreamTogglesResponse
		err error
	}
	messages := make(chan incoming)
	go func() {
		for {
			msg, err := stream.Recv()
			select {
			case messages <- incoming{msg, err}:
			case <-ctx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()

	var pull <-chan time.Time // nulo, e portanto inativo, se não houver intervalo
	if c.PullInterval > 0 {
		// A fase inicial aleatória espalha os pulls de instâncias iniciadas juntas.
		pull = time.After(rand.N(c.PullInterval))
	}
	waiting := false // há um pull sem resposta
	for {
		select {
		case <-pull:
			pull = time.After(c.PullInterval)
			if waiting {
				c.Log.Warn("pull anterior sem resposta; mantendo último estado", "revision", c.revision)
			}
			waiting = true
			if err := send(&pb.StreamTogglesRequest{Message: &pb.StreamTogglesRequest_Pull{Pull: &pb.Pull{}}}); err != nil {
				return received, err
			}
		case in := <-messages:
			if in.err != nil {
				return received, in.err
			}
			received = true
			if in.msg.GetSnapshot() != nil {
				waiting = false
			}
			if err := send(c.reply(in.msg)); err != nil {
				return received, err
			}
		}
	}
}

// reply aplica a mensagem e devolve a confirmação ou a recusa.
func (c *Client) reply(msg *pb.StreamTogglesResponse) *pb.StreamTogglesRequest {
	revision, err := c.apply(msg)
	if err != nil {
		fmt.Fprintf(c.Out, "✗ NACK namespace=%s revision=%d motivo=%q (mantida a revisão %d)\n", c.Namespace, revision, err, c.revision)
		return &pb.StreamTogglesRequest{Message: &pb.StreamTogglesRequest_Nack{Nack: &pb.Nack{Revision: revision, Error: err.Error()}}}
	}
	return &pb.StreamTogglesRequest{Message: &pb.StreamTogglesRequest_Ack{Ack: &pb.Ack{Revision: revision}}}
}

// apply valida a mensagem inteira antes de trocar o estado: ou tudo, ou nada.
func (c *Client) apply(msg *pb.StreamTogglesResponse) (int64, error) {
	switch m := msg.Message.(type) {
	case *pb.StreamTogglesResponse_Snapshot:
		s := m.Snapshot
		if err := c.validate(s.Toggles); err != nil {
			return s.Revision, err
		}
		c.toggles = make(map[string]*pb.Toggle, len(s.Toggles))
		for _, t := range s.Toggles {
			c.toggles[t.Key] = t
		}
		c.revision = s.Revision
		c.print("SNAPSHOT/" + strings.TrimPrefix(s.Reason.String(), "SNAPSHOT_REASON_"))
		return s.Revision, nil

	case *pb.StreamTogglesResponse_Delta:
		d := m.Delta
		if d.FromRevision != c.revision {
			return d.ToRevision, fmt.Errorf("delta parte da revisão %d, mas o estado local está na %d", d.FromRevision, c.revision)
		}
		if err := c.validate(d.Upserted); err != nil {
			return d.ToRevision, err
		}
		for _, t := range d.Upserted {
			c.toggles[t.Key] = t
		}
		for _, k := range d.RemovedKeys {
			delete(c.toggles, k)
		}
		c.revision = d.ToRevision
		fmt.Fprintf(c.Out, "\n[%s] DELTA namespace=%s revision=%d→%d\n", clock(), c.Namespace, d.FromRevision, d.ToRevision)
		for _, t := range d.Upserted {
			fmt.Fprintf(c.Out, "  ~ %s (propagação: %s)\n", format(t), time.Since(t.UpdatedAt.AsTime()).Round(100*time.Microsecond))
		}
		for _, k := range d.RemovedKeys {
			fmt.Fprintf(c.Out, "  - %s\n", k)
		}
		return d.ToRevision, nil
	}
	return 0, errors.New("mensagem desconhecida")
}

func (c *Client) validate(toggles []*pb.Toggle) error {
	for _, t := range toggles {
		if t.Value == nil {
			return fmt.Errorf("toggle %q sem valor suportado", t.Key)
		}
		if c.RejectKey != "" && t.Key == c.RejectKey {
			return fmt.Errorf("toggle %q rejeitado por configuração", t.Key)
		}
	}
	return nil
}

func (c *Client) print(title string) {
	fmt.Fprintf(c.Out, "\n[%s] %s namespace=%s revision=%d toggles=%d\n", clock(), title, c.Namespace, c.revision, len(c.toggles))
	for _, k := range slices.Sorted(maps.Keys(c.toggles)) {
		fmt.Fprintf(c.Out, "  = %s\n", format(c.toggles[k]))
	}
}

func clock() string { return time.Now().Format("15:04:05.000") }

func format(t *pb.Toggle) string {
	switch v := t.Value.(type) {
	case *pb.Toggle_BoolValue:
		return fmt.Sprintf("%s <bool> %t", t.Key, v.BoolValue)
	case *pb.Toggle_StringValue:
		return fmt.Sprintf("%s <string> %q", t.Key, v.StringValue)
	case *pb.Toggle_NumberValue:
		return fmt.Sprintf("%s <number> %v", t.Key, v.NumberValue)
	case *pb.Toggle_JsonValue:
		return fmt.Sprintf("%s <json> %s", t.Key, v.JsonValue)
	}
	return t.Key + " <desconhecido>"
}
