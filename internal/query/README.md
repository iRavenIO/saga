# internal/query

The routes of the query service: traces, sessions, users, saved views, the overview, the live stream, alert rules, masks and media. It also judges the alert rules.

| File | What it does |
|---|---|
| `routes.go` | each route with its permission |
| `traces.go` | lists of traces, sessions and users, one of each, filters and cursors |
| `search.go` | the words of a search, from a body, and its route |
| `overview.go` | the step of a series and the route of the overview |
| `live.go` | the one subscription of a copy, the open streams and their bounds |
| `views.go` | saved views |
| `alert_rules.go` | list, read, make, change and delete alert rules |
| `alerts_run.go` | `Judge`: judges the rules every minute, in one copy, and tells what came of it |
| `alerts_time.go` | the time of a round, which is that of the trace store |
| `masks.go` | list, read, make, change, order, delete, try |
| `media.go` | the bytes of a stored file, and tickets for them |
| `ranges.go` | the header `Range` |
| `prompts_read.go` | a prompt for a program, from the cache or from rqlite |
| `share.go` | make, end and list the links to a trace |
| `shared.go` | what a link opens without a sign-in: the trace and its files |

## Use

```sh
curl -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"text":"to ada.lovelace@example.test"}' "$SAGA/saga/v1/masks/try"
# {"text":"to [email]"} when an email mask is enabled
```

This `curl` line was not run. The same request is made in `TestMasks_Routes`.

The routes of traces, sessions, users and views need `saga.traces.read`. Content and score comments in one trace need `saga.content.read` too, and so does the `q` of another's shared view. One trace holds at most 32 MiB of input and output; `?span=<id>` gives one span with its content. There is no limit to a caller's own calls or groups.

```sh
curl -H "Authorization: Bearer $TOKEN" "$SAGA/saga/v1/traces?status=error&tag.env=prod&limit=20"
```

This `curl` line was not run. The same requests are made in `internal/app/reading_integration_test.go`.

- A list covers the last 24 hours when it names no range, and at most `saga.keep.facts_days`. The page of one session or user covers all that is kept.
- A list refuses `q`: the words are content. `POST /saga/v1/search` takes them in its body, with the filter, and needs `saga.content.read`.
- `status=refused` passes a trace with a refused step, `status=failed` one with an error and no refusal (`status=error` any error), and `code` (several) one with a failed step of that code. `GET /saga/v1/trace-counts` counts all, failed, refused and slow for a filter.
- Each listed trace has `call`, the path of one of its calls, or null.
- A view belongs to the user of the caller, or to the key when it acts for nobody.

Read of masks needs `saga.config.read`. Make, change, delete and try need `saga.config.write`. `position` counts from 1. `PATCH` needs the `version` that was read. There are at most 50 masks. Their `config` is answered only with `saga.config.write`. A person has at most 100 views.

## Overview

`GET /saga/v1/overview?from=&to=&step=` needs `saga.traces.read`. It takes no other parameter.

- It counts spans of kind `call`: calls, `sum(credits)`, calls with status `error`, the 50th and 95th percentile of `ms`, and the 95th of `first_ms` where it is not 0.
- `top` holds at most 10 names, models and users, by number of calls, each with `value`, `calls`, `credits`, `errors`.
- Steps are of UTC. Without `step` it is the finest of minute, hour and day with at most 200 points. A `step` that gives more is refused, and so is a range of more than 200 days.
- A step without calls is present, with zeros and `null` percentiles.

## Live

`GET /saga/v1/live?<filter>` needs `saga.traces.read`. Events: `span` (the facts of one span) and `skipped` (`{"count":n}`).

- One span cannot answer a score filter, so it is refused, as `q` is. `status`, `ms` and `credits` are the span's own, not the sums of its trace; `user`, `session`, `kind` and `tags` are its own, not those of the root.
- A span that is written again is sent again.
- Bounds, chosen here: 5 streams for a caller and 200 for a copy (`429 rate_limited`), 50 events a second and 100 waiting events for a stream, 10 seconds for one write.
- The credential is checked again every 5 seconds with the verifier of `odin/pkg`. An ended token ends the stream within 5 seconds, a revoked session, user or key within about 10, a removed or changed record of a key within about 35. A changed role takes effect when the token that holds the old one ends.
- A message that cannot be read, or whose facts name another tenant, is dropped and counted in `saga_live_dropped_total`. The queue package drops an envelope of another tenant or form before that, without counting.
- When the service stops, every stream ends at once.

```sh
go test -race -count=1 -run 'Live|Overview' ./internal/query
```

## Alert rules

`/saga/v1/alert-rules` needs `saga.config.read` to read and `saga.config.write` to make, change or delete. There are at most 100 rules.

- A rule is a measure, a filter, a window, a direction and a number. It cannot ask about a person, a session or the content.
- A window is judged 2 minutes after its end, at most once, and only when no span of that time waits in the queue. A window that was missed is counted in `skipped` and not judged later.
- An alert opens when the rule held for `for_minutes`, and ends when it did not hold for as long, at least 5 minutes. A window without calls opens nothing.
- Odin is told `odin.saga.alert.raised` and `.cleared` with the rule's id and numbers. What cannot be told waits in rqlite.
- A rule that fails is tried again after 1, 2, 4 and then every 8 minutes. The others go on.
- A round tells what is decided, judges for at most 40 seconds, and tells again. The rules that waited longest come first in the next.
- While a rule cannot be judged, its `fault` is `too_much_data` or `refused`. `odin.saga.alert_rule.not_judged` tells it once, with the first failure.
- All of it goes by the time of the trace store, read once in a round. A copy whose own clock is more than 5 minutes off (`domain.Skew`) does nothing in that round, and neither does one that cannot read that time (`saga_rules_clock_off_total`, `saga_rules_no_time_total`).
- `saga_rules_judged_total` and `saga_rules_failed_total` count the judgements of a copy, `saga_rules_late_total` the rules that a round had no time for, and `saga_rules_skipped_total` the windows that were never judged.

```sh
go test -race -count=1 -run Judge ./internal/query
go test -count=1 -tags=integration -run 'Rule' ./internal/app
```

## Media

`GET /saga/v1/media/{sha256}` needs `saga.content.read`, or a ticket of that file made by `POST /saga/v1/media/{sha256}/ticket` (same permission). A ticket lasts 5 minutes; the cache holds only its hash.

- A request with a credential is judged by it alone; its ticket is not read.
- One range is honoured. Several ranges, or a header that cannot be read, get the whole file.
- 404: unknown hash, a time that has passed, a type that is not kept, or no object.
- The route counts 600 requests a minute for one caller, or for one address when there is a ticket only.
- The ticket stands in the address. The service writes no query to a log or a metric; a proxy in front of it must not either.

## Share links

A member with `saga.share` and `saga.traces.read` makes a link to one trace. Whoever has the link reads that trace without a sign-in.

```sh
curl -X POST -H "Authorization: Bearer $TOKEN" -d '{"hours":24}' "$BASE/saga/v1/traces/$TRACE/share"
# {"id":"shr_...","url":"https://.../console/shared-trace#...","expires_at":"...","content":true}
curl -X DELETE -H "Authorization: Bearer $TOKEN" "$BASE/saga/v1/traces/$TRACE/share"   # ends every link to the trace
curl -H "Authorization: Bearer $TOKEN" "$BASE/saga/v1/shares"                          # who shared what
```

- The address is given once. The database holds the SHA-256 of its token.
- `hours` is at most the setting `saga.share.hours`, and never more than 168. One caller has at most 100 links that work.
- The link shows the trace as it was when the link was made, and the content only when its maker could read content.
- Ids of users, groups, keys, clients, sessions and the installation become `[id]`, in texts too. Names that people wrote stay.
- An unknown link, an ended one and one whose trace is gone get the same `404 trace_not_found`.
- Each request asks the database. So an ended link is dead on every copy at once.
- 60 requests a minute for one address and 1,200 for all together. One copy sends 8 traces and 64 files at once, of which 2 and 16 for one link.
- An answer that is not taken within 2 minutes is cut off.
- The token stands in the address. The service writes no path to a log or a metric; a proxy in front of it must not either.

## Depends on

`store`, `chq`, `domain`, `content`, `odin/pkg/authz`, `cache`, `credential`, `httpx`, and an object store (`odin/pkg/blob`). `app` registers it.

## Rules

- `try` stores and logs nothing. It is never registered as idempotent, because that keeps the answer.
- A refused body is answered without any word of it.
- Every route is in `openapi.yaml`.

## Test

```sh
go test -count=1 -tags=integration -run 'Masks|Filter_|Trace_|Sessions|Users|Views|Read_|List_|Query_' ./internal/app
go test -count=1 -tags=integration -run 'Media|Ticket' ./internal/app
go test -count=1 -tags=integration -run 'Share' ./internal/app
```

## Not finished

The export of traces. No page of the panel shows a shared trace yet.
