package engine

import (
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"kami/internal/eventbus"
	"kami/internal/kamui"
	"kami/internal/state"
)

// A lease hands runs to another Kami daemon (the night worker) and takes them back. Both sides
// use the same pair: LeaseOut writes a bundle and parks the runs here (step kind "leased": nothing
// moves them, their contracts cannot be answered here); LeaseIn loads a bundle and resumes its
// runs through boot recovery. A bundle is a directory: lease.json plus runs/<id>/ (step dirs).
// ponytail: a bundle is a plain directory; the caller moves it between hosts (scp/rsync).

// KLeased is the step kind of a run handed to another daemon.
const KLeased = "leased"

var (
	safeID   = regexp.MustCompile(`^[0-9a-z]{26}$`) // NewID's shape
	safeName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]*$`)
)

// Bundle is what crosses between daemons.
type Bundle struct {
	From      string           `json:"from"`
	Created   time.Time        `json:"created_at"`
	Runs      []*Run           `json:"runs"`
	Contracts []*Contract      `json:"contracts"`
	Auras     []*Aura          `json:"auras,omitempty"`
	Defs      []state.Def      `json:"defs"`
	Events    []eventbus.Event `json:"events,omitempty"` // what the runs did here since they were leased in
}

// LeaseSummary is what LeaseOut and LeaseIn report.
type LeaseSummary struct {
	Dir     string   `json:"dir"`
	Runs    []string `json:"runs"`
	Active  []string `json:"active"` // not finished: parked here (out) or resumed here (in)
	Events  int      `json:"events"`
	Origin  string   `json:"origin,omitempty"`
	Skipped []string `json:"skipped,omitempty"`
}

func (e *Engine) leased(r *Run) bool { return r != nil && r.Step != nil && r.Step.Kind == KLeased }

func leasedErr(r *Run) error {
	return uerr("CONFLICT", "run %s is leased to another daemon; `kami lease in` its bundle first", r.ID)
}

// leaseTree is roots plus every run below them.
func (e *Engine) leaseTree(roots []*Run) []*Run {
	in := map[string]bool{}
	for _, r := range roots {
		in[r.ID] = true
	}
	for changed := true; changed; { // ponytail: fixpoint over all runs; trees are shallow
		changed = false
		for id, r := range e.runs {
			if !in[id] && r.Parent != "" && in[r.Parent] {
				in[id], changed = true, true
			}
		}
	}
	out := make([]*Run, 0, len(in))
	for id := range in {
		out = append(out, e.runs[id])
	}
	slices.SortFunc(out, func(a, b *Run) int { return strings.Compare(a.ID, b.ID) })
	return out
}

// LeaseOut writes ids (and their child runs) to dir and parks them here. A run with a process
// running, a probe in flight, an agent mid-step or a resolver running is refused: lease it while it waits.
func (e *Engine) LeaseOut(ids []string, dir string, withEvents bool) (*LeaseSummary, error) {
	if !filepath.IsAbs(dir) {
		return nil, uerr("USAGE", "the bundle dir must be an absolute path")
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	var roots []*Run
	for _, id := range ids {
		r, err := e.findRun(id)
		if err != nil {
			return nil, err
		}
		roots = append(roots, r)
	}
	if len(roots) == 0 {
		return nil, uerr("USAGE", "name at least one run")
	}
	runs := e.leaseTree(roots)
	set := map[string]bool{}
	for _, r := range runs {
		set[r.ID] = true
	}
	for _, r := range runs {
		if e.leased(r) {
			return nil, leasedErr(r)
		}
		if Terminal(r.Status) {
			continue
		}
		st := r.Step
		switch {
		case e.procs[r.ID] != nil, st != nil && st.probing, st != nil && st.Kind == kamui.KAgent && st.Phase != "done":
			return nil, uerr("CONFLICT", "run %s is busy in %s: lease it while it waits", r.ID, r.State)
		case st != nil && st.Kind == kamui.KSpawn:
			for _, c := range st.Children {
				if !set[c] {
					return nil, uerr("CONFLICT", "run %s waits on child %s, which is not in the lease", r.ID, c)
				}
			}
		}
		for _, c := range e.contracts {
			if c.RunID == r.ID && c.resolving {
				return nil, uerr("CONFLICT", "run %s has a resolver running on contract %s: lease it after", r.ID, c.ID)
			}
		}
	}

	host, _ := os.Hostname()
	b := &Bundle{From: host, Created: now(), Runs: runs}
	for _, c := range e.contracts {
		if set[c.RunID] {
			b.Contracts = append(b.Contracts, c)
		}
	}
	slices.SortFunc(b.Contracts, func(a, c *Contract) int { return strings.Compare(a.ID, c.ID) })
	hashes := map[string]bool{}
	for _, r := range runs {
		b.Auras = append(b.Auras, e.auras[r.ID]...)
		if w := e.defs[r.DefHash]; w != nil && !hashes[w.Hash] {
			hashes[w.Hash] = true
			b.Defs = append(b.Defs, state.Def{Hash: w.Hash, Kekkai: r.Kekkai, Workflow: r.Workflow, Entry: w.Entry, Files: w.Files})
		}
		if withEvents {
			evs, err := e.leaseEvents(r.ID)
			if err != nil {
				return nil, err
			}
			b.Events = append(b.Events, evs...)
		}
	}
	raw, err := json.MarshalIndent(b, "", " ") // before parking: the bundle carries each run's real step
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	for _, r := range runs {
		if err := copyTree(e.runDir(r), filepath.Join(dir, "runs", r.ID)); err != nil {
			return nil, err
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "lease.json"), raw, 0o600); err != nil {
		return nil, err
	}

	sum := &LeaseSummary{Dir: dir, Events: len(b.Events), Origin: host}
	for _, r := range runs {
		sum.Runs = append(sum.Runs, r.ID)
		if Terminal(r.Status) {
			continue
		}
		sum.Active = append(sum.Active, r.ID)
		e.stopTimer("run:" + r.ID)
		e.stopTimer("hb:" + r.ID)
		for _, c := range e.contracts {
			if c.RunID == r.ID && c.Status == "open" {
				e.stopTimer("contract:" + c.ID)
				c.Status = KLeased // off the open lists (and POWER's buttons) until the bundle comes back
				e.saveContract(c, "leased")
			}
		}
		r.Step, r.Status = &StepState{Kind: KLeased, Phase: "waiting"}, StWaiting
		e.saveRun(r, "leased")
		e.event(r, "lease.out", map[string]any{"dir": dir, "state": r.State})
	}
	return sum, nil
}

// leaseEvents: run's events after its last lease.in here (all of them when it never came in).
func (e *Engine) leaseEvents(run string) ([]eventbus.Event, error) {
	evs, err := e.Bus.Since(0, eventbus.Filter{Run: run}, 1<<30)
	if err != nil {
		return nil, err
	}
	for i := len(evs) - 1; i >= 0; i-- {
		if evs[i].Type == "lease.in" {
			return evs[i+1:], nil
		}
	}
	return evs, nil
}

// LeaseIn loads the bundle in dir and resumes its runs here. maps rewrite paths ("FROM=TO", e.g.
// the other host's home) in runs, contracts, Auras and events. A run that exists here and is not
// leased out is refused unless force: two daemons must never both own a run. acceptDefs lets the
// bundle pin workflow versions this daemon has not seen: the night worker takes them from the
// control plane; the control plane never takes code back.
func (e *Engine) LeaseIn(dir string, maps []string, force, acceptDefs bool) (*LeaseSummary, error) {
	if !filepath.IsAbs(dir) {
		return nil, uerr("USAGE", "the bundle dir must be an absolute path")
	}
	raw, err := os.ReadFile(filepath.Join(dir, "lease.json"))
	if err != nil {
		return nil, uerr("INVALID", "no bundle in %s: %v", dir, err)
	}
	var b Bundle
	if err := json.Unmarshal(raw, &b); err != nil {
		return nil, uerr("INVALID", "lease.json: %v", err)
	}
	var pairs []string
	for _, m := range maps {
		from, to, ok := strings.Cut(m, "=")
		if !ok || from == "" {
			return nil, uerr("USAGE", "--map wants FROM=TO, got %q", m)
		}
		pairs = append(pairs, from, to)
	}
	if len(pairs) > 0 { // ponytail: plain string replace over the JSON; paths are the only thing that differs
		rep := strings.NewReplacer(pairs...)
		remap := func(v any) {
			raw, _ := json.Marshal(v)
			json.Unmarshal([]byte(rep.Replace(string(raw))), v)
		}
		for _, r := range b.Runs {
			remap(r)
		}
		for _, c := range b.Contracts {
			remap(c)
		}
		for _, a := range b.Auras {
			remap(a)
		}
		for i := range b.Events {
			remap(&b.Events[i])
		}
	}

	// A bundle comes from another host: its ids become paths (runs/<id>) and its kekkai names pick
	// the config and scripts a run executes, so they must be plain names.
	for _, r := range b.Runs {
		if !safeID.MatchString(r.ID) || (r.Parent != "" && !safeID.MatchString(r.Parent)) || !safeName.MatchString(r.Kekkai) {
			return nil, uerr("INVALID", "bundle run %q (parent %q, kekkai %q): not a valid id or kekkai name", r.ID, r.Parent, r.Kekkai)
		}
		if _, err := os.Stat(filepath.Join(e.Home, "kekkai", r.Kekkai)); err != nil {
			return nil, uerr("INVALID", "bundle run %s is in kekkai %q, which does not exist here", r.ID, r.Kekkai)
		}
	}

	e.mu.Lock()
	defer e.mu.Unlock()
	for _, r := range b.Runs {
		if here := e.runs[r.ID]; here != nil && !e.leased(here) && !force {
			if Terminal(here.Status) && Terminal(r.Status) {
				continue // already back
			}
			return nil, uerr("CONFLICT", "run %s is owned here (%s in %s), not leased out: refusing to overwrite it (--force)", r.ID, here.Status, here.State)
		}
	}
	for _, d := range b.Defs {
		if e.defs[d.Hash] != nil {
			continue
		}
		if !acceptDefs { // workflow code is the code runs execute: a returning bundle runs on what this daemon pinned itself
			return nil, uerr("INVALID", "bundle brings workflow %s/%s %s, which is not pinned here (--accept-defs takes it)", d.Kekkai, d.Workflow, d.Hash)
		}
		w, err := kamui.Load(d.Entry, kamui.BundleReader(d.Files))
		if err != nil {
			return nil, uerr("INVALID", "pinned workflow %s/%s does not load here: %v", d.Kekkai, d.Workflow, err)
		}
		if w.Hash != d.Hash { // the hash is over the files: a bundle cannot pin other code under a known hash
			return nil, uerr("INVALID", "pinned workflow %s/%s: files hash to %s, bundle says %s", d.Kekkai, d.Workflow, w.Hash, d.Hash)
		}
		if err := e.Mem.SaveDef(d.Hash, d.Kekkai, d.Workflow, d.Entry, d.Files); err != nil {
			return nil, err
		}
		e.defs[d.Hash] = w
	}
	// r.State names step dirs (runs/<id>/<state>.<visit>.<attempt>): it must be a state of the run's pinned workflow.
	// A run's kekkai picks the scripts and resolvers its workflow runs: it must be the kekkai (and
	// workflow) its definition was pinned under here, not whatever the bundle says.
	owner := map[string][2]string{}
	if rows, err := e.Mem.Query("SELECT hash, kekkai, workflow FROM defs"); err == nil {
		for _, row := range rows {
			h, _ := row["hash"].(string)
			k, _ := row["kekkai"].(string)
			w, _ := row["workflow"].(string)
			owner[h] = [2]string{k, w}
		}
	} else {
		return nil, err
	}
	byID := map[string]*Run{}
	for _, r := range b.Runs {
		if w := e.defs[r.DefHash]; w == nil || w.States[r.State] == nil || !safeName.MatchString(r.State) {
			return nil, uerr("INVALID", "bundle run %s: state %q is not in its pinned workflow %s", r.ID, r.State, r.DefHash)
		}
		if o := owner[r.DefHash]; o != [2]string{r.Kekkai, r.Workflow} {
			return nil, uerr("INVALID", "bundle run %s says %s/%s, but its workflow %s is pinned here as %s/%s", r.ID, r.Kekkai, r.Workflow, r.DefHash, o[0], o[1])
		}
		if holdStates[r.State] && !Terminal(r.Status) && r.Step != nil && r.Step.Kind != "paused" {
			// a hold acts on entering a state: one already in it (a merge wait) would resume here and do it
			return nil, uerr("INVALID", "bundle run %s is already in %s, which this daemon holds: keep it where it is", r.ID, r.State)
		}
		byID[r.ID] = r
	}
	for _, c := range b.Contracts {
		r := byID[c.RunID]
		if !safeID.MatchString(c.ID) || r == nil {
			return nil, uerr("INVALID", "bundle contract %q: not a valid id, or its run %q is not in the bundle", c.ID, c.RunID)
		}
		if old := e.contracts[c.ID]; old != nil && old.RunID != c.RunID {
			return nil, uerr("CONFLICT", "bundle contract %s belongs to run %s here, not %s", c.ID, old.RunID, c.RunID)
		}
		e.contractPolicy(c, r)
	}

	sum := &LeaseSummary{Dir: dir, Origin: b.From}
	in := map[string]bool{}
	for _, r := range b.Runs {
		if here := e.runs[r.ID]; here != nil && !e.leased(here) && !force && Terminal(here.Status) {
			sum.Skipped = append(sum.Skipped, r.ID)
			continue
		}
		in[r.ID] = true
		if err := copyTree(filepath.Join(dir, "runs", r.ID), e.runDir(r)); err != nil {
			return nil, err
		}
	}
	for _, c := range b.Contracts {
		if in[c.RunID] {
			if old := e.contracts[c.ID]; old != nil {
				e.stopTimer("contract:" + c.ID)
			}
			e.contracts[c.ID] = c
			e.saveContract(c, "leased in")
		}
	}
	for _, a := range b.Auras {
		if !in[a.RunID] || slices.ContainsFunc(e.auras[a.RunID], func(x *Aura) bool { return x.Step == a.Step && x.Seq == a.Seq }) {
			continue
		}
		if err := e.Mem.AddAura(a.RunID, a.Step, a.Seq, a.Created.Format(time.RFC3339Nano), a); err == nil {
			e.auras[a.RunID] = append(e.auras[a.RunID], a)
		}
	}
	for _, ev := range b.Events {
		if !in[ev.Run] {
			continue
		}
		if ev.Data == nil {
			ev.Data = map[string]any{}
		}
		if _, ok := ev.Data["origin"]; !ok {
			ev.Data["origin"] = b.From
		}
		if _, err := e.Bus.Record(ev.TS, ev.Kekkai, ev.Run, ev.Type, ev.Data); err == nil {
			sum.Events++
		}
	}
	var resume []*Run
	for _, r := range b.Runs {
		if !in[r.ID] {
			continue
		}
		if old := e.runs[r.ID]; old != nil {
			e.stopTimer("run:" + r.ID)
			e.stopTimer("hb:" + r.ID)
		}
		e.runs[r.ID] = r
		e.saveRun(r, "leased in")
		e.event(r, "lease.in", map[string]any{"dir": dir, "from": b.From, "state": r.State, "status": r.Status})
		sum.Runs = append(sum.Runs, r.ID)
		if !Terminal(r.Status) {
			resume = append(resume, r)
		}
	}
	for _, r := range resume {
		sum.Active = append(sum.Active, r.ID)
		e.recover(r)
	}
	for _, r := range b.Runs { // a child that finished over there frees a parent waiting here
		if in[r.ID] && Terminal(r.Status) && !in[r.Parent] {
			if p := e.runs[r.Parent]; p != nil && !Terminal(p.Status) && !e.leased(p) {
				e.checkChildren(p)
			}
		}
	}
	return sum, nil
}

// contractPolicy sets who may answer c, and with what command, from r's pinned workflow, the way
// the contract was opened: a bundle's own resolver, mode, lock or kekkai is never trusted.
func (e *Engine) contractPolicy(c *Contract, r *Run) {
	w := e.defs[r.DefHash]
	c.Kekkai = r.Kekkai
	switch c.Origin {
	case "state":
		st := w.States[c.Step]
		if st == nil || !st.Step.IsContract() { // not a question this workflow asks: only a human answers it
			c.Lock, c.Mode, c.Resolver = true, nil, ""
			return
		}
		s := st.Step
		c.Lock, c.Mode, c.Resolver = s.HumanOnly(), s.Mode, s.Resolver
		if c.Mode == nil && !c.Lock {
			c.Mode = w.AFK
		}
		if c.Resolver == "" && w.AFK != nil && !c.Lock {
			c.Resolver = w.AFK.Resolver
		}
	case "worker":
		c.Lock, c.Mode, c.Resolver = false, w.AFK, ""
		if w.AFK != nil {
			c.Resolver = w.AFK.Resolver
		}
	default: // engine blockers have no resolver
		c.Origin, c.Mode, c.Resolver = "engine", nil, ""
	}
	if c.Override != nil {
		c.Override.Resolver = "" // an override sets a mode, never a command
	}
}

// copyTree copies src into dst, overwriting files; a missing src copies nothing.
func copyTree(src, dst string) error {
	if _, err := os.Stat(src); os.IsNotExist(err) {
		return nil
	}
	return filepath.WalkDir(src, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(src, p)
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		if !d.Type().IsRegular() {
			return nil // ponytail: step dirs hold plain files; links and sockets are not carried
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		raw, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		return os.WriteFile(target, raw, info.Mode().Perm())
	})
}
