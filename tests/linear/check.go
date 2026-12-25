// Package linear checks recorded histories of a key-value server for
// linearizability: every operation must appear to happen at one instant between
// its call and its return, in one order that explains all results.
package linear

import (
	"cmp"
	"slices"
)

// Kind is the kind of an operation.
type Kind int

const (
	Read  Kind = iota // Got is what it returned
	Write             // sets New
	CAS               // sets New if the value is Old; Done tells whether it was
)

// Op is one operation on one key. The value "" stands for a missing key.
type Op struct {
	Kind         Kind
	Old, New     string
	Got          string
	Done         bool
	Call, Return int64
	// Unknown means that no reply came because the server was killed. The
	// operation may have happened, but only before Return.
	Unknown bool
}

// step returns the values that a key may have after op, or none if the result
// of op does not fit the value v.
func (op *Op) step(v string) []string {
	next, fits := op.New, true
	switch op.Kind {
	case Read:
		next, fits = v, op.Got == v
	case CAS:
		if v != op.Old {
			next = v
		}
		fits = op.Done == (v == op.Old)
	}
	switch {
	case op.Unknown && next != v:
		return []string{v, next}
	case op.Unknown:
		return []string{v}
	case fits:
		return []string{next}
	}
	return nil
}

type event struct {
	op         int
	match      *event // the return that belongs to a call; nil in a return
	prev, next *event
}

// Check reports whether the operations, all on one key that starts out missing,
// have a valid order. This is the search of Wing and Gong with the cache of
// Lowe: walk over the calls that could come next, take one whose result fits,
// go back when a return is reached whose operation has not been taken.
func Check(ops []Op) bool {
	type point struct {
		time int64
		ret  bool
		op   int
	}
	points := make([]point, 0, 2*len(ops))
	for i, o := range ops {
		points = append(points, point{o.Call, false, i}, point{o.Return, true, i})
	}
	// At equal times calls come first: that allows more orders, never fewer.
	slices.SortStableFunc(points, func(a, b point) int {
		if c := cmp.Compare(a.time, b.time); c != 0 {
			return c
		}
		if a.ret == b.ret {
			return 0
		}
		if b.ret {
			return -1
		}
		return 1
	})
	head := &event{op: -1}
	calls := make([]*event, len(ops))
	for last, i := head, 0; i < len(points); i++ {
		e := &event{op: points[i].op, prev: last}
		last.next = e
		last = e
		if points[i].ret {
			calls[e.op].match = e
		} else {
			calls[e.op] = e
		}
	}

	type choice struct {
		e      *event
		branch int
		before string
	}
	var stack []choice
	done := make([]byte, (len(ops)+7)/8) // the operations taken so far
	seen := map[string]bool{}
	value := ""
	at, branch := head.next, 0
	for head.next != nil {
		if at.match != nil {
			if next := ops[at.op].step(value); branch < len(next) {
				done[at.op/8] ^= 1 << (at.op % 8)
				if key := string(done) + next[branch]; !seen[key] {
					seen[key] = true
					stack = append(stack, choice{at, branch, value})
					value = next[branch]
					for _, e := range []*event{at, at.match} { // take both out of the list
						e.prev.next = e.next
						if e.next != nil {
							e.next.prev = e.prev
						}
					}
					at, branch = head.next, 0
					continue
				}
				done[at.op/8] ^= 1 << (at.op % 8)
				branch++
				continue
			}
			at, branch = at.next, 0
			continue
		}
		if len(stack) == 0 {
			return false
		}
		c := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		for _, e := range []*event{c.e.match, c.e} { // put them back
			e.prev.next = e
			if e.next != nil {
				e.next.prev = e
			}
		}
		done[c.e.op/8] ^= 1 << (c.e.op % 8)
		value, at, branch = c.before, c.e, c.branch+1
	}
	return true
}
