// Command sessions keeps its sessions and feature flags in NATS with
// laravelnats, which .env turns on with SESSION_DRIVER=nats and
// FEATURE_STORE=nats. It uses an embedded NATS server, so it needs only
// Go. From this directory, run two web servers in two terminals, as two
// servers behind a load balancer would:
//
//	go run . serve
//	SERVER_PORT=8001 go run . serve
//
// Visit both servers with one cookie jar. They count the visits of one
// session, and agree on the visitor's checkout:
//
//	curl -b jar -c jar localhost:8000/visit
//	curl -b jar -c jar localhost:8001/visit
//
// Forget the checkout of every visitor, and log out:
//
//	go run . feature:purge new_checkout
//	token=$(curl -fsS -b jar -c jar localhost:8001/csrf-token)
//	curl -b jar -c jar -d "_token=$token" localhost:8001/logout
package main

import (
	"context"
	"fmt"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/feature"
	"go.laravel.com/lottery"
	"go.laravel.com/routing"
	"go.laravel.com/web"

	laravelnats "github.com/danielmichaels/laravel-nats"
)

// Visitor is the scope of a feature for one session.
type Visitor struct {
	ID string
}

// FeatureScope returns the key of the visitor's feature values.
func (v *Visitor) FeatureScope() string {
	return feature.KeyOf("Visitor", v.ID)
}

// NewCheckout gives half the visitors the new checkout. Each visitor draws
// once, and every server reads the stored result.
var NewCheckout = feature.Define("new_checkout", func(ctx context.Context, _ *Visitor) (bool, error) {
	return lottery.Odds(1, 2).Draw(ctx), nil
})

func main() {
	laravel.Run(laravel.Options{
		Packages: []laravel.Package{laravelnats.Install()},
		Features: []feature.Definition{NewCheckout},
		Routes: laravel.Routes{
			Web: func(route *routing.Router, cfg *config.Config) {
				route.Get("/visit", visit)
				route.Get("/csrf-token", func(r *web.Request) *web.Response {
					return web.Text(r.Session().Token()).WithHeader("Cache-Control", "no-store")
				})
				route.Post("/logout", logout)
			},
		},
	})
}

// visit counts the session's visits, and shows the visitor's checkout.
func visit(r *web.Request) *web.Response {
	s := r.Session()
	visits, _ := s.Value[int]("visits")
	s.Put("visits", visits+1)
	active, err := feature.For(&Visitor{ID: s.ID()}).Active(r, NewCheckout)
	if err != nil {
		return web.Fail(err)
	}
	checkout := "old"
	if active {
		checkout = "new"
	}

	return web.Text(fmt.Sprintf("port %d: visit %d of this session, %s checkout\n", config.From(r).Server.Port, visits+1, checkout))
}

// logout destroys the session on every server.
func logout(r *web.Request) *web.Response {
	r.Session().Invalidate()

	return web.Text(fmt.Sprintf("port %d: logged out\n", config.From(r).Server.Port))
}
