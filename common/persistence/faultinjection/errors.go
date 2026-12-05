package faultinjection

var ruleErrorNames = []string{"ShardOwnershipLost", "DeadlineExceeded", "Timeout", "ExecuteAndTimeout", "ResourceExhausted", "Unavailable"}

type afterExecutionError struct {
	err error
}

// AfterExecution marks an error to be injected only if the persistence method succeeds.
func AfterExecution(err error) error {
	if err == nil {
		return nil
	}
	return &afterExecutionError{err: err}
}

func (e *afterExecutionError) Error() string {
	return e.err.Error()
}

func (e *afterExecutionError) Unwrap() error {
	return e.err
}

// RuleErrors returns the errors that a failpoint rule can name, by the names of the YAML config.
// Each call returns new errors.
func RuleErrors() map[string]error {
	errs := make(map[string]error, len(ruleErrorNames))
	for _, name := range ruleErrorNames {
		errs[name] = namedError(name, "fault injection error injected by a failpoint rule")
	}
	return errs
}
