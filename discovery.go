package laravelnats

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/micro"
	"github.com/nats-io/nuid"

	laravel "go.laravel.com"
)

// serviceVersion is the semantic version pattern of the NATS micro protocol.
var serviceVersion = regexp.MustCompile(`^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(?:-((?:0|[1-9]\d*|\d*[a-zA-Z-][0-9a-zA-Z-]*)(?:\.(?:0|[1-9]\d*|\d*[a-zA-Z-][0-9a-zA-Z-]*))*))?(?:\+([0-9a-zA-Z-]+(?:\.[0-9a-zA-Z-]+)*))?$`)

// discovery answers $SRV.PING, $SRV.INFO and $SRV.STATS for one instance
// of a service. micro.AddService would subscribe to each subject again and
// measure the callback instead of the work, so the listener's own delivery
// records each reply.
type discovery struct {
	mu    sync.Mutex
	info  micro.Info
	stats micro.Stats
}

func newDiscovery(svc Service) *discovery {
	id := micro.ServiceIdentity{Name: svc.Name, Version: svc.Version, ID: nuid.Next(), Metadata: maps.Clone(svc.Metadata)}
	if id.Metadata == nil {
		id.Metadata = map[string]string{}
	}

	return &discovery{
		info:  micro.Info{ServiceIdentity: id, Type: micro.InfoResponseType, Description: svc.Description, Endpoints: []micro.EndpointInfo{}},
		stats: micro.Stats{ServiceIdentity: id, Type: micro.StatsResponseType, Started: time.Now().UTC(), Endpoints: []*micro.EndpointStats{}},
	}
}

// add advertises the reply s as an endpoint and returns its statistics.
func (d *discovery) add(s Subscription) *micro.EndpointStats {
	kind := "reply"
	if s.streaming {
		kind = "stream"
	}
	d.info.Endpoints = append(d.info.Endpoints, micro.EndpointInfo{
		Name: s.endpoint, Subject: s.subject, QueueGroup: s.queue, Metadata: map[string]string{"kind": kind},
	})
	e := &micro.EndpointStats{Name: s.endpoint, Subject: s.subject, QueueGroup: s.queue}
	d.stats.Endpoints = append(d.stats.Endpoints, e)

	return e
}

// record counts one finished request. err is what respond returned, so
// LastError holds the code and description that the caller got, as in
// other micro services, or the send error of a stream that succeeded.
func (d *discovery) record(e *micro.EndpointStats, elapsed time.Duration, err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	e.NumRequests++
	e.ProcessingTime += elapsed
	e.AverageProcessingTime = e.ProcessingTime / time.Duration(e.NumRequests)
	if err == nil {
		return
	}
	e.NumErrors++
	if public, ok := errors.AsType[*ReplyError](err); ok {
		e.LastError = public.Code + ":" + public.Description
	} else {
		e.LastError = err.Error()
	}
}

func listenDiscovery(ctx context.Context, nc *nats.Conn, services map[string]*discovery) (stop func(), err error) {
	// Subscribe once per global subject. Duplicate deliveries can consume
	// the connection's response allowance before we send the first reply.
	type scope struct{ name, id string }
	global := scope{}
	targets := make(map[scope][]*discovery)
	for name, d := range services {
		targets[global] = append(targets[global], d)
		targets[scope{name, ""}] = []*discovery{d}
		targets[scope{name, d.info.ID}] = []*discovery{d}
	}

	var subs []*nats.Subscription
	stop = func() {
		for _, sub := range subs {
			_ = sub.Unsubscribe()
		}
	}
	for _, verb := range []micro.Verb{micro.PingVerb, micro.InfoVerb, micro.StatsVerb} {
		for target, instances := range targets {
			subject, err := micro.ControlSubject(verb, target.name, target.id)
			if err != nil {
				stop()
				return nil, err
			}
			sub, err := nc.Subscribe(subject, func(msg *nats.Msg) {
				if msg.Reply == "" {
					return
				}
				for _, d := range instances {
					data, err := d.response(verb)
					if err == nil {
						err = msg.Respond(data)
					}
					if err != nil {
						laravel.Report(ctx, fmt.Errorf("laravelnats: answer %s: %w", subject, err))
					}
				}
			})
			if err != nil {
				stop()
				return nil, fmt.Errorf("laravelnats: subscribe to %s: %w", subject, err)
			}
			subs = append(subs, sub)
		}
	}

	return stop, nil
}

// The micro types define their wire format with encoding/json v1...
func (d *discovery) response(verb micro.Verb) ([]byte, error) {
	switch verb {
	case micro.PingVerb:
		return json.Marshal(micro.Ping{ServiceIdentity: d.info.ServiceIdentity, Type: micro.PingResponseType})
	case micro.InfoVerb:
		return json.Marshal(d.info)
	default:
		d.mu.Lock()
		defer d.mu.Unlock()
		return json.Marshal(d.stats)
	}
}

func nameEndpoints(subs []Subscription) {
	var replies []int
	names, templates := map[int]string{}, map[int]string{}
	for i, s := range subs {
		if s.reply == nil {
			continue
		}
		template := s.subject
		if s.pattern != nil {
			template = s.pattern.original
		}
		tokens := strings.Split(template, ".")
		for k, token := range tokens {
			switch token {
			case "*":
				tokens[k] = "any"
			case ">":
				tokens[k] = "all"
			default:
				tokens[k] = strings.Trim(token, "{}")
			}
		}
		name := natsName(strings.Join(tokens, "_"))
		switch {
		case s.fanout:
			name += "_fanout"
		case s.queue != "":
			name += "_" + natsName(s.queue)
		}
		replies = append(replies, i)
		names[i], templates[i] = name, template
	}
	slices.SortStableFunc(replies, func(a, b int) int {
		return cmp.Or(strings.Compare(names[a], names[b]), strings.Compare(templates[a], templates[b]), strings.Compare(subs[a].queue, subs[b].queue))
	})
	used := map[string]bool{}
	for _, i := range replies {
		name := names[i]
		for n := 2; used[name]; n++ {
			name = fmt.Sprintf("%s_%d", names[i], n)
		}
		used[name] = true
		subs[i].endpoint = name
	}
}
