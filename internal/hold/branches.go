package hold

import "strings"

// OtherQueueUses reports whether a different managed queue still references
// this staging branch, or uses the branch as its target.
func (s *Store) OtherQueueUses(q Queue, branch string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for other, batches := range s.batches {
		if other == q || !strings.EqualFold(other.Owner, q.Owner) || !strings.EqualFold(other.Repo, q.Repo) {
			continue
		}
		if _, active := batches[branch]; active || other.Base == branch {
			return true
		}
	}
	return false
}
