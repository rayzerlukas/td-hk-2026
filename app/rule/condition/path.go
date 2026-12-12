package condition

import (
	"slices"
	"strconv"
	"strings"
)

// path is the location of a JSON element inside a rule. It is a chain to the
// parent rather than a string so that the text is built only when an error
// needs it: a valid rule, however deeply nested, costs one small struct per
// element instead of a string as long as its depth.
type path struct {
	parent *path
	key    string // object key; "" for an array element
	index  int    // position in the parent array when key is ""
}

// rootPath is where a rule's condition sits in the request body.
var rootPath = &path{key: "condition"}

func (p *path) child(key string) *path {
	return &path{parent: p, key: key}
}

func (p *path) element(index int) *path {
	return &path{parent: p, index: index}
}

// String renders the path as it appears in an error, e.g. "condition.all[1].left".
func (p *path) String() string {
	var segments []string
	for at := p; at != nil; at = at.parent {
		switch {
		case at.key == "":
			segments = append(segments, "["+strconv.Itoa(at.index)+"]")
		case at.parent == nil:
			segments = append(segments, at.key)
		default:
			segments = append(segments, "."+at.key)
		}
	}
	slices.Reverse(segments)
	return strings.Join(segments, "")
}
