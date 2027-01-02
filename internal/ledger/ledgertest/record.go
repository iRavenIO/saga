package ledgertest

import (
	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/vor/send"
)

// Text builds the record of an event as the sender does. An event that makes no record would refuse its act.
func Text(e send.Event) (string, error) {
	source := e.SourceID
	if source == "" {
		source = "one"
	}
	made, err := record.ServiceEvent{DeviceID: "0198c0de-0000-7000-8000-000000000001", EventID: "0198c0de-0000-7000-8000-000000000002",
		Stream: "run_01MBB47F4BDZR3XKXT1P3VH0KQ", Seq: 1, Ts: 1, SeenTs: 1, Action: e.Action, Outcome: "ok", Trust: record.TrustService,
		Source: "saga", SourceID: source, Actor: e.Actor, Targets: e.Targets, Attrs: e.Attrs}.Make()
	return string(made.Bytes), err
}
