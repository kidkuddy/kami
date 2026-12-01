package engine

import (
	"encoding/json"
	"os"
	"regexp"
	"sort"
	"strings"
	"time"

	"kami/internal/state"
)

// Archiving keeps the live namespace small. Every write rewrites the whole namespace dump and commits
// it, and finished runs were 96% of it (1,618 of 1,663 runs, 9.2 MB, on 1 Dec 2026). A run tree whose
// runs are all finished, the newest more than KAMI_ARCHIVE_AFTER ago (default 72h, "off" disables),
// moves with its contracts and Auras to the "<ns>-archive" namespace, and so do pinned workflows no
// live run uses. The daemon archives a minute after boot and daily; `kami archive` does it on demand.
// `kami run show` still finds an archived run; nothing else needs one.

// ArchiveSummary is what an archive pass moved.
type ArchiveSummary struct {
	Runs      int `json:"runs"`
	Contracts int `json:"contracts"`
	Defs      int `json:"defs"`
}

func archiveAfter() time.Duration {
	v := strings.TrimSpace(os.Getenv("KAMI_ARCHIVE_AFTER"))
	if v == "off" {
		return 0
	}
	if d, err := time.ParseDuration(v); err == nil {
		return d
	}
	return 72 * time.Hour
}

// armArchive schedules the next pass: soon after boot, then daily.
func (e *Engine) armArchive(in time.Duration) {
	if e.Archive == nil || archiveAfter() == 0 {
		return
	}
	e.setTimer("archive", now().Add(in), func() {
		e.archiveLocked(archiveAfter())
		e.armArchive(24 * time.Hour)
	})
}

// ArchiveRuns archives run trees finished more than age ago (see above).
func (e *Engine) ArchiveRuns(age time.Duration) (*ArchiveSummary, error) {
	if e.Archive == nil {
		return nil, uerr("UNAVAILABLE", "this daemon has no archive namespace")
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.archiveLocked(age)
}

func (e *Engine) archiveLocked(age time.Duration) (*ArchiveSummary, error) {
	cutoff := now().Add(-age)
	move := map[string]bool{}
	for _, r := range e.runs {
		if r.Parent != "" && e.runs[r.Parent] != nil {
			continue // judged with its root
		}
		tree := e.leaseTree([]*Run{r})
		done := true
		for _, x := range tree {
			if !Terminal(x.Status) || e.leased(x) || !x.Updated.Before(cutoff) {
				done = false
				break
			}
		}
		if done {
			for _, x := range tree {
				move[x.ID] = true
			}
		}
	}
	sum := &ArchiveSummary{}
	if len(move) == 0 {
		return sum, nil
	}
	used := map[string]bool{}
	for id, r := range e.runs {
		if !move[id] {
			used[r.DefHash] = true
		}
	}
	var ids, defs []string
	for id := range move {
		ids = append(ids, id)
	}
	for h := range e.defs {
		if !used[h] {
			defs = append(defs, h)
		}
	}
	sort.Strings(ids)
	sort.Strings(defs)
	if err := e.Mem.MoveRuns(e.Archive, ids, defs); err != nil {
		e.event(nil, "runs.archive_failed", map[string]any{"error": err.Error()})
		return nil, err
	}
	for _, id := range ids {
		delete(e.runs, id)
		delete(e.auras, id)
	}
	for id, c := range e.contracts {
		if move[c.RunID] {
			delete(e.contracts, id)
			sum.Contracts++
		}
	}
	for _, h := range defs {
		delete(e.defs, h)
	}
	sum.Runs, sum.Defs = len(ids), len(defs)
	e.event(nil, "runs.archived", map[string]any{"runs": sum.Runs, "contracts": sum.Contracts, "defs": sum.Defs, "older_than": age.String()})
	return sum, nil
}

var runPrefix = regexp.MustCompile(`^[0-9a-z]{1,26}$`)

// archivedView is ShowRun for a run that is no longer live: its doc, contracts and children from
// the archive, its events from the log.
func (e *Engine) archivedView(id string) (*RunView, error) {
	if e.Archive == nil || !runPrefix.MatchString(id) {
		return nil, ErrNotFound
	}
	raw, cs, kids, err := e.Archive.ArchivedRun(id)
	if err != nil {
		if e, ok := err.(*state.Error); ok && e.Code == "NOT_FOUND" { // no archive namespace yet
			return nil, ErrNotFound
		}
		return nil, err
	}
	if raw == nil {
		return nil, ErrNotFound
	}
	v := &RunView{Run: &Run{}, Archived: true}
	if err := json.Unmarshal(raw, v.Run); err != nil {
		return nil, err
	}
	for _, c := range cs {
		x := &Contract{}
		if json.Unmarshal(c, x) == nil {
			v.Contracts = append(v.Contracts, ContractView{Contract: x})
		}
	}
	for _, k := range kids {
		x := &Run{}
		if json.Unmarshal(k, x) == nil {
			v.Children = append(v.Children, brief(x))
		}
	}
	sort.Slice(v.Children, func(i, j int) bool { return v.Children[i].ID < v.Children[j].ID })
	return v, nil
}
