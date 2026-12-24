// Package sql turns SQL text into an abstract syntax tree: a hand-written
// lexer and a recursive descent parser.
package sql

import (
	"strings"

	"thoth/internal/errs"
)

type tokKind uint8

const (
	tokEOF tokKind = iota
	tokIdent
	tokKeyword
	tokInt
	tokFloat
	tokString
	tokOp // operators and punctuation
)

type token struct {
	kind tokKind
	text string // identifiers lowercased unless quoted, keywords uppercase, strings unescaped
	pos  int    // byte offset in the source
	end  int
}

// Reserved words. Everything else (type names, COUNT, KEY, VACUUM ...) is an
// ordinary identifier that the parser recognizes in context.
var keywords = map[string]bool{}

func init() {
	for _, k := range strings.Fields(`SELECT FROM WHERE GROUP BY ORDER LIMIT JOIN INNER ON AS AND OR NOT NULL IS
		TRUE FALSE INSERT INTO VALUES UPDATE SET DELETE CREATE DROP TABLE INDEX UNIQUE PRIMARY ASC DESC
		BEGIN COMMIT ROLLBACK EXPLAIN`) {
		keywords[k] = true
	}
}

// position renders a byte offset as line and column.
func position(src string, pos int) (line, col int) {
	pos = min(pos, len(src))
	before := src[:pos]
	return strings.Count(before, "\n") + 1, pos - strings.LastIndexByte(before, '\n')
}

func syntaxError(src string, pos int, format string, args ...any) error {
	e := errs.New(errs.Syntax, format, args...)
	line, col := position(src, pos)
	e.Msg = strings.TrimSpace(e.Msg) + " at " + lineCol(line, col)
	return e
}

func isIdentStart(c byte) bool {
	return c == '_' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= 0x80
}
func isDigit(c byte) bool { return c >= '0' && c <= '9' }

// next scans one token starting at i.
func next(src string, i int) (token, error) {
	for i < len(src) {
		c := src[i]
		if c == ' ' || c == '\t' || c == '\n' || c == '\r' {
			i++
		} else if c == '-' && i+1 < len(src) && src[i+1] == '-' {
			for i < len(src) && src[i] != '\n' {
				i++
			}
		} else {
			break
		}
	}
	if i >= len(src) {
		return token{kind: tokEOF, pos: len(src), end: len(src)}, nil
	}
	start, c := i, src[i]
	switch {
	case isIdentStart(c):
		for i < len(src) && (isIdentStart(src[i]) || isDigit(src[i])) {
			i++
		}
		word := src[start:i]
		if up := strings.ToUpper(word); keywords[up] {
			return token{tokKeyword, up, start, i}, nil
		}
		return token{tokIdent, strings.ToLower(word), start, i}, nil
	case isDigit(c) || c == '.' && i+1 < len(src) && isDigit(src[i+1]):
		kind := tokInt
		for i < len(src) && isDigit(src[i]) {
			i++
		}
		if i < len(src) && src[i] == '.' {
			kind = tokFloat
			for i++; i < len(src) && isDigit(src[i]); i++ {
			}
		}
		if i < len(src) && (src[i] == 'e' || src[i] == 'E') {
			j := i + 1
			if j < len(src) && (src[j] == '+' || src[j] == '-') {
				j++
			}
			if j < len(src) && isDigit(src[j]) {
				kind = tokFloat
				for i = j; i < len(src) && isDigit(src[i]); i++ {
				}
			}
		}
		if i < len(src) && isIdentStart(src[i]) {
			return token{}, syntaxError(src, start, "malformed number %q", src[start:i+1])
		}
		return token{kind, src[start:i], start, i}, nil
	case c == '\'' || c == '"':
		var b strings.Builder
		for i++; ; i++ {
			if i >= len(src) {
				what := "string"
				if c == '"' {
					what = "quoted identifier"
				}
				return token{}, syntaxError(src, start, "unterminated %s", what)
			}
			if src[i] == c {
				if i+1 < len(src) && src[i+1] == c {
					i++
				} else {
					break
				}
			}
			b.WriteByte(src[i])
		}
		if c == '"' {
			if b.Len() == 0 {
				return token{}, syntaxError(src, start, "empty quoted identifier")
			}
			return token{tokIdent, b.String(), start, i + 1}, nil
		}
		return token{tokString, b.String(), start, i + 1}, nil
	}
	if i+1 < len(src) {
		switch two := src[i : i+2]; two {
		case "<>", "!=", "<=", ">=":
			if two == "!=" {
				two = "<>"
			}
			return token{tokOp, two, start, i + 2}, nil
		}
	}
	if strings.IndexByte("=<>+-*/(),;.", c) >= 0 {
		return token{tokOp, string(c), start, i + 1}, nil
	}
	return token{}, syntaxError(src, start, "unexpected character %q", rune(c))
}

// Split cuts SQL text at the semicolons that end statements, ignoring those
// in strings and comments. rest is the unfinished tail after the last
// semicolon (blank if there is none). It never fails: text that does not lex
// is left in rest or returned as part of a statement for the parser to
// report.
func Split(src string) (stmts []string, rest string) {
	start, i := 0, 0
	for {
		t, err := next(src, i)
		if err != nil {
			// Skip one byte of a bad character, but an unterminated quote runs
			// to the end of the text.
			j := i
			for j < len(src) && strings.IndexByte(" \t\r\n", src[j]) >= 0 {
				j++
			}
			if j < len(src) && (src[j] == '\'' || src[j] == '"') || j >= len(src) {
				return stmts, src[start:]
			}
			i = j + 1
			continue
		}
		if t.kind == tokEOF {
			rest = src[start:]
			if first, err := next(rest, 0); err == nil && first.kind == tokEOF {
				rest = ""
			}
			return stmts, rest
		}
		i = t.end
		if t.kind == tokOp && t.text == ";" {
			if s := strings.TrimSpace(src[start:t.pos]); s != "" {
				stmts = append(stmts, s)
			}
			start = i
		}
	}
}
