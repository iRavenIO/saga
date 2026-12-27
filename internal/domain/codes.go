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
	errs.Register("ceiling_reached", 429, "The ceiling of the key for evaluations is reached.")
	errs.Register("upstream_error", 502, "The model did not give an answer that can be used.")
}
