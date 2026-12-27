package app

import (
	"context"
	"errors"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/iRavenIO/odin/pkg/ch"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/migrate"
	"github.com/iRavenIO/odin/pkg/settings"
	root "github.com/iRavenIO/saga"
	"github.com/iRavenIO/saga/internal/chq"
)

const (
	traceStore = "odin.resource.trace_store."
	// authenticationFailed is ClickHouse's number for a password that is not the user's.
	authenticationFailed = 516
)

// grafanaPassword gives the user for Grafana the password of the settings, when one is set and it is not the
// user's already. Without one the user cannot sign in at all.
func (p *program) grafanaPassword(ctx context.Context) error {
	password, err := p.settings.Secret(ctx, root.GrafanaPassword)
	if errors.Is(err, settings.ErrNotSet) {
		logx.Event(ctx, "grafana.password_not_set")
		return nil
	}
	if err != nil {
		return err
	}
	defer clear(password)
	store := ch.Config{Address: p.settings.Text(traceStore + "endpoint"), TLS: p.settings.Bool(traceStore + "secure")}

	// Signing in is the one way to learn that the password is unchanged.
	as := store
	as.User, as.Password = chq.GrafanaUser(p.name), string(password)
	err = withStore(as, func(c *ch.Conn) error { return c.Ping(ctx) })
	var refused *clickhouse.Exception
	switch {
	case err == nil:
		logx.Event(ctx, "grafana.password_unchanged")
		return nil
	case !errors.As(err, &refused) || refused.Code != authenticationFailed:
		return err
	}

	admin, err := p.settings.Secret(ctx, traceStore+"password")
	if err != nil && !errors.Is(err, settings.ErrNotSet) {
		return err
	}
	defer clear(admin)
	store.User, store.Password = p.settings.Text(traceStore+"user"), string(admin)
	if err := withStore(store, func(c *ch.Conn) error { return chq.SetGrafanaPassword(ctx, c, p.name, password) }); err != nil {
		return err
	}
	logx.Event(ctx, "grafana.password_set")
	return nil
}

func withStore(cfg ch.Config, f func(*ch.Conn) error) error {
	c, err := ch.Open(cfg)
	if err != nil {
		return err
	}
	defer func() { _ = c.Close() }()
	return f(c)
}

// keepGrafanaPassword sets the password once the files are applied, and again after a change of it or of the
// store, until ctx ends. It is made before trace.Keep runs.
func (p *program) keepGrafanaPassword(ctx context.Context, trace *migrate.TraceStore) {
	changed := make(chan struct{}, 1)
	for _, name := range []string{root.GrafanaPassword, traceStore + "endpoint", traceStore + "user",
		traceStore + "password", traceStore + "secure"} {
		p.settings.OnChange(name, func() {
			select {
			case changed <- struct{}{}:
			default:
			}
		})
	}
	tick := time.NewTicker(checkEvery)
	defer tick.Stop()
	for due := true; ; {
		if due && trace.Ready() {
			if err := p.grafanaPassword(ctx); err == nil {
				due = false
			} else if ctx.Err() == nil {
				logx.Event(ctx, "grafana.password_not_applied", logx.ErrorKind("store"))
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-changed:
			due = true
		case <-tick.C:
		}
	}
}
