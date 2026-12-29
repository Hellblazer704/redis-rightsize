package report

import (
	"io"

	"github.com/Hellblazer704/redis-rightsize/internal/analyze"
)

// HTML is implemented next.
func HTML(w io.Writer, r *analyze.Result) error { return nil }
