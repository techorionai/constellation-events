package fanout

import "fmt"

// errType returns the type of an error. A log record has the type and not the
// text, because the text of an error can have data.
func errType(err error) string { return fmt.Sprintf("%T", err) }
