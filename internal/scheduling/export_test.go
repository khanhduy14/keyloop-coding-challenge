package scheduling

import "context"

// SetBeforeInsert lets external tests in this directory (package
// scheduling_test) inject a callback between candidate selection and insert.
// Files ending in _test.go are never compiled into the production binary.
func SetBeforeInsert(s *Service, fn func(ctx context.Context)) { s.beforeInsert = fn }
