package domain

import (
	"fmt"

	"github.com/techorionai/constellation-platform-go/celexpr"
)

// FilterVariable is the name of the CEL variable that holds the event.
const FilterVariable = "event"

// FilterCompiler compiles the CEL filter of an endpoint. The environment has
// one variable, event, of the type map(string, dyn). The keys are the
// CloudEvent attributes (id, source, type, subject, time as a timestamp,
// actor, actortype, act, acttype) and data.
type FilterCompiler struct {
	env *celexpr.Env
}

// NewFilterCompiler makes the compiler.
func NewFilterCompiler() (*FilterCompiler, error) {
	env, err := celexpr.NewEnv(celexpr.MapVar(FilterVariable))
	if err != nil {
		return nil, fmt.Errorf("make the filter environment: %w", err)
	}
	return &FilterCompiler{env: env}, nil
}

// Check compiles the expression with the default limits. A *celexpr.CompileError
// is the result for an expression that does not compile.
func (c *FilterCompiler) Check(expr string) error {
	_, err := celexpr.Compile(c.env, expr, celexpr.Limits{MaxExpressionBytes: MaxWebhookFilterBytes})
	return err
}

// Compile compiles the expression and returns the program.
func (c *FilterCompiler) Compile(expr string) (*celexpr.Program, error) {
	return celexpr.Compile(c.env, expr, celexpr.Limits{MaxExpressionBytes: MaxWebhookFilterBytes})
}
