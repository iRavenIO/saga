package domain

import "github.com/iRavenIO/odin/pkg/errs"

// The codes that more than one service of Saga answers, or that name a rule of this package.
func init() {
	errs.Register("trace_not_found", 404, "There is no such trace, or the caller may not see it.")
	errs.Register("content_not_kept", 409, "The action needs content, and none is kept.")
	errs.Register("span_invalid", 400, "A span breaks a rule. The details name the span, the field and the rule.")
	errs.Register("media_type_refused", 415, "Files of this type are not kept.")
	errs.Register("media_too_large", 413, "The file is larger than the installation keeps.")
	errs.Register("prompt_not_found", 404, "There is no such prompt, version or label.")
	errs.Register("evals_key_missing", 409, "Saga has no key for its own calls, or the gateway refuses it.")
	errs.Register("in_use", 409, "Something else still uses it. The details say what.")
	errs.Register("groups_not_ready", 503, "The items of the dataset do not have their groups yet. Ask again in a minute.")
	errs.Register("held_out_seen", 409, "An experiment has run items of this part. Make a new dataset to keep a part aside.")
	errs.Register("held_out_fixed", 409, "The held-out part of a dataset stays as it was named.")
	errs.Register("held_out_mixed", 409, "An experiment takes either exactly the held-out part or nothing of it.")
	errs.Register("not_comparable", 400, "The experiments differ in more than their target, or are not finished. The details say in what.")
	errs.Register("score_not_comparable", 400, "Scores of this config have no order, so no version is better by them.")
	errs.Register("ceiling_reached", 429, "The ceiling of the key for evaluations is reached.")
	errs.Register("upstream_error", 502, "The model did not give an answer that can be used.")
}
