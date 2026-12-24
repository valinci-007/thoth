package exec

// limit stops after n rows.
type limit struct {
	child Operator
	n     int64
	seen  int64
}

func (l *limit) Open() error { l.seen = 0; return l.child.Open() }

func (l *limit) Next() (Tuple, bool, error) {
	if l.seen >= l.n {
		return Tuple{}, false, nil
	}
	l.seen++
	return l.child.Next()
}

func (l *limit) Close() error   { return l.child.Close() }
func (l *limit) Schema() Schema { return l.child.Schema() }
