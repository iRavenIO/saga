// Package chq holds every ClickHouse statement of Saga.
package chq

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/ClickHouse/clickhouse-go/v2"

	"github.com/iRavenIO/odin/pkg/instance"
)

// Execer runs a statement. *ch.Conn is one.
type Execer interface {
	Exec(ctx context.Context, query string, args ...any) error
}

// SetGrafanaPassword gives the user for Grafana, which migrations/clickhouse/0002_users.sql makes, this password. The server receives a salted hash and never the
// password, so no log of the server can hold it.
func SetGrafanaPassword(ctx context.Context, conn Execer, in instance.Name, password []byte) error {
	if len(password) == 0 {
		return errors.New("chq: an empty password is refused")
	}
	salt := make([]byte, 16)
	if _, err := rand.Read(salt); err != nil {
		return err
	}
	err := conn.Exec(ctx, grafanaPasswordStatement(in, password, hex.EncodeToString(salt)))
	var refused *clickhouse.Exception
	if errors.As(err, &refused) {
		// The server's text may repeat the statement, so only its number goes on.
		return fmt.Errorf("chq: ClickHouse refused the password, code %d", refused.Code)
	}
	return err
}

// grafanaPasswordStatement holds only hexadecimal text that was made here: nothing of the password can change
// what the statement says.
func grafanaPasswordStatement(in instance.Name, password []byte, salt string) string {
	h := sha256.New()
	h.Write(password)
	h.Write([]byte(salt))
	return "ALTER USER " + GrafanaUser(in) + " IDENTIFIED WITH sha256_hash BY '" + hex.EncodeToString(h.Sum(nil)) +
		"' SALT '" + salt + "'"
}
