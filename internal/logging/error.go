// Package logging provides safe diagnostics for structured logs.
package logging

import (
	"context"
	"errors"
	"fmt"
)

// Error returns a diagnostic without formatting arbitrary error text.
// Drivers, Git and HTTP clients can include credentials or payloads even
// in the outer message of a wrapped error.
func Error(err error) string {
	var response interface{ HTTPStatus() int }
	switch {
	case errors.As(err, &response):
		return fmt.Sprintf("http %d", response.HTTPStatus())
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline exceeded"
	case errors.Is(err, context.Canceled):
		return "canceled"
	default:
		return fmt.Sprintf("%T", err)
	}
}
