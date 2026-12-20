// Package javajson reads JSON with its key order kept and writes it back the
// way the Java client does. Java parses a schema with Jackson's ObjectMapper
// and registers JsonNode.toString() of the result. Text returns that string.
//
// Jackson's rules, as the Java client configures it:
//   - The output is compact. Whitespace around the top-level value is dropped,
//     and so is anything after it, which Jackson does not read.
//   - Keys keep their input order. On a duplicate key the last value wins, at
//     the position of the first.
//   - Integers print as written, except that -0 prints 0.
//   - Other numbers become a float64 and print in the layout of Java's
//     Double.toString (see AppendDouble). A value out of float64 range prints
//     as the string "Infinity" or "-Infinity".
//   - Strings escape only '"', '\' and control characters (see AppendString).
//     A surrogate escape without a partner reads as '?' in a value and is an
//     error in a key.
//   - Nesting deeper than 1000 is an error. So is an integer of more than 1000
//     digits, or another number of more than 1002 characters, signs not
//     counted. These are Jackson's default read limits.
package javajson

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"math"
	"strconv"
	"strings"
)

// Kind is the type of a Value.
type Kind uint8

// The kinds of JSON value.
const (
	Null Kind = iota
	Bool
	Number
	String
	Array
	Object
)

// Value is a parsed JSON value.
type Value struct {
	Kind Kind
	Bool bool
	// Text is the literal of a Number as written, or the decoded String.
	Text    string
	Items   []Value
	Members []Member
}

// Member is one key of an Object. The keys of an Object are unique.
type Member struct {
	Key   string
	Value Value
}

// Jackson's default StreamReadConstraints, as measured with the Java client.
const (
	maxDepth      = 1000
	maxIntDigits  = 1000
	maxFloatChars = 1002
)

var errTooLarge = errors.New("javajson: value exceeds Jackson's read limits")

// Text returns the text that Jackson's JsonNode.toString() gives for text.
func Text(text string) (string, error) {
	v, err := Parse(text)
	if err != nil {
		return "", err
	}
	return string(AppendValue(nil, v)), nil
}

// Parse reads the first JSON value of text. Text after it is not read.
//
// A \u escape of a surrogate without a partner reads as '?' in a string
// value (see AppendString). In an object key it is an error, as in Jackson.
func Parse(text string) (Value, error) {
	text, badKeys := replaceLoneSurrogates(text)
	dec := json.NewDecoder(strings.NewReader(text))
	dec.UseNumber()
	return parse(dec, badKeys, 0)
}

var errLoneSurrogateKey = errors.New("javajson: surrogate without a partner in an object key")

// replaceLoneSurrogates rewrites each \u escape of a surrogate without a
// partner, inside a JSON string, as \u003F. encoding/json would decode it as
// U+FFFD. A string that really holds U+FFFD could not be told apart from it.
// The text keeps its length. The set holds the offset just past each key that
// had such an escape, which is where the decoder is after it reads that key.
func replaceLoneSurrogates(text string) (string, map[int64]bool) {
	var out []byte
	var badKeys map[int64]bool
	inString, lone := false, false
	for i := 0; i < len(text); i++ {
		switch c := text[i]; {
		case !inString:
			inString = c == '"'
		case c == '"':
			inString = false
			if lone && isKey(text, i+1) {
				if badKeys == nil {
					badKeys = map[int64]bool{}
				}
				badKeys[int64(i+1)] = true
			}
			lone = false
		case c == '\\':
			n, isLone := escapeAt(text, i)
			if isLone {
				if out == nil {
					out = []byte(text)
				}
				copy(out[i:], `\u003F`)
				lone = true
			}
			i += n - 1
		}
	}
	if out == nil {
		return text, nil
	}
	return string(out), badKeys
}

// isKey reports whether a colon follows the string that ends before text[i].
func isKey(text string, i int) bool {
	for ; i < len(text); i++ {
		switch text[i] {
		case ' ', '\t', '\n', '\r':
		default:
			return text[i] == ':'
		}
	}
	return false
}

// escapeAt returns the length of the escape that starts at text[i], and
// whether it is a surrogate with no partner. A high surrogate and a low
// surrogate escape in a row are one pair, 12 bytes long.
func escapeAt(text string, i int) (n int, lone bool) {
	r, ok := unicodeEscape(text, i)
	switch {
	case !ok:
		return 2, false
	case r >= 0xD800 && r <= 0xDBFF:
		if low, ok := unicodeEscape(text, i+6); ok && low >= 0xDC00 && low <= 0xDFFF {
			return 12, false
		}
		return 6, true
	case r >= 0xDC00 && r <= 0xDFFF:
		return 6, true
	}
	return 6, false
}

// unicodeEscape reads the \uXXXX escape that starts at text[i].
func unicodeEscape(text string, i int) (rune, bool) {
	if i+6 > len(text) || text[i] != '\\' || text[i+1] != 'u' {
		return 0, false
	}
	v, err := strconv.ParseUint(text[i+2:i+6], 16, 16)
	return rune(v), err == nil
}

func parse(dec *json.Decoder, badKeys map[int64]bool, depth int) (Value, error) {
	tok, err := dec.Token()
	if err == io.EOF {
		err = io.ErrUnexpectedEOF
	}
	if err != nil {
		return Value{}, err
	}
	switch t := tok.(type) {
	case nil:
		return Value{Kind: Null}, nil
	case bool:
		return Value{Kind: Bool, Bool: t}, nil
	case string:
		return Value{Kind: String, Text: t}, nil
	case json.Number:
		return number(string(t))
	}
	if depth++; depth > maxDepth {
		return Value{}, errTooLarge
	}
	v := Value{Kind: Array}
	var index map[string]int
	if tok == json.Delim('{') {
		v.Kind = Object
		index = map[string]int{}
	}
	for dec.More() {
		var key string
		if v.Kind == Object {
			k, err := dec.Token()
			if err != nil {
				return Value{}, err
			}
			if badKeys[dec.InputOffset()] {
				return Value{}, errLoneSurrogateKey
			}
			key = k.(string)
		}
		item, err := parse(dec, badKeys, depth)
		if err != nil {
			return Value{}, err
		}
		if v.Kind == Array {
			v.Items = append(v.Items, item)
		} else if i, ok := index[key]; ok {
			v.Members[i].Value = item
		} else {
			index[key] = len(v.Members)
			v.Members = append(v.Members, Member{Key: key, Value: item})
		}
	}
	if _, err := dec.Token(); err != nil {
		return Value{}, err
	}
	return v, nil
}

func number(literal string) (Value, error) {
	limit := maxIntDigits
	if isFloat(literal) {
		limit = maxFloatChars
	}
	if len(literal)-strings.Count(literal, "-")-strings.Count(literal, "+") > limit {
		return Value{}, errTooLarge
	}
	return Value{Kind: Number, Text: literal}, nil
}

func isFloat(literal string) bool {
	return strings.ContainsAny(literal, ".eE")
}

// AppendValue appends the compact Jackson text of v to dst.
func AppendValue(dst []byte, v Value) []byte {
	switch v.Kind {
	case Bool:
		return strconv.AppendBool(dst, v.Bool)
	case Number:
		return AppendNumber(dst, v.Text)
	case String:
		return AppendString(dst, v.Text)
	case Array:
		dst = append(dst, '[')
		for i, item := range v.Items {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = AppendValue(dst, item)
		}
		return append(dst, ']')
	case Object:
		dst = append(dst, '{')
		for i, m := range v.Members {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = AppendString(dst, m.Key)
			dst = append(dst, ':')
			dst = AppendValue(dst, m.Value)
		}
		return append(dst, '}')
	}
	return append(dst, "null"...)
}

// AppendNumber appends a JSON number literal as Jackson prints it. An
// integer is kept as written, except that -0 becomes 0. Any other number is
// read as a float64 and printed by AppendDouble.
func AppendNumber(dst []byte, literal string) []byte {
	if !isFloat(literal) {
		if literal == "-0" {
			literal = "0"
		}
		return append(dst, literal...)
	}
	// On overflow ParseFloat returns an infinity, and on underflow a zero,
	// as Java's Double.parseDouble does.
	f, _ := strconv.ParseFloat(literal, 64)
	return AppendDouble(dst, f)
}

// AppendDouble appends f as Jackson prints a double. A finite value prints
// the shortest digits that read back as f, laid out as Double.toString lays
// them out. That is plain decimal with a fraction digit from 1e-3 up to but
// not including 1e7. Outside that range it is scientific notation, as in 1.0E7.
// Other values print as the quoted string "Infinity", "-Infinity" or "NaN".
//
// Java 17 prints extra digits for a few values, such as 9.999999999999999E22
// for 1e23. Java 19 and later print the shortest digits, as this does.
func AppendDouble(dst []byte, f float64) []byte {
	switch {
	case math.IsInf(f, 1):
		return append(dst, `"Infinity"`...)
	case math.IsInf(f, -1):
		return append(dst, `"-Infinity"`...)
	case math.IsNaN(f):
		return append(dst, `"NaN"`...)
	case f == 0 && math.Signbit(f):
		return append(dst, "-0.0"...)
	case f == 0:
		return append(dst, "0.0"...)
	}
	if f < 0 {
		dst = append(dst, '-')
		f = -f
	}
	digits, exp := shortestDigits(f)
	switch {
	case exp > 0 && exp < 8:
		// digits.digits
		n := min(len(digits), exp)
		dst = append(dst, digits[:n]...)
		if n < exp {
			dst = append(dst, strings.Repeat("0", exp-n)...)
			return append(dst, ".0"...)
		}
		dst = append(dst, '.')
		if n < len(digits) {
			return append(dst, digits[n:]...)
		}
		return append(dst, '0')
	case exp <= 0 && exp > -3:
		dst = append(dst, "0."...)
		dst = append(dst, strings.Repeat("0", -exp)...)
		return append(dst, digits...)
	}
	dst = append(dst, digits[0], '.')
	if len(digits) > 1 {
		dst = append(dst, digits[1:]...)
	} else {
		dst = append(dst, '0')
	}
	dst = append(dst, 'E')
	return strconv.AppendInt(dst, int64(exp-1), 10)
}

// shortestDigits returns the digits of f and e, where f = 0.digits * 10^e.
func shortestDigits(f float64) (digits []byte, exp int) {
	// The form is d.ddde+XX, or de+XX when there is one digit.
	buf := strconv.AppendFloat(make([]byte, 0, 32), f, 'e', -1, 64)
	mantissa, exponent, _ := bytes.Cut(buf, []byte{'e'})
	e, _ := strconv.Atoi(string(exponent))
	digits = mantissa[:1]
	if len(mantissa) > 2 {
		digits = append(digits, mantissa[2:]...)
	}
	return digits, e + 1
}

// AppendString appends s as a quoted JSON string, escaped as Jackson does.
// Only '"', '\' and control characters below U+0020 are escaped. The short
// forms \b, \t, \n, \f and \r are used where they exist. Other control
// characters print as \u00XX with upper-case hex. DEL, '/' and every
// non-ASCII character, U+2028 included, are written as they are.
//
// s is UTF-8, which cannot hold a lone surrogate. Java's UTF-8 encoding writes
// one as '?', and Parse reads a lone surrogate escape as '?' to match.
func AppendString(dst []byte, s string) []byte {
	const hex = "0123456789ABCDEF"
	dst = append(dst, '"')
	for i := 0; i < len(s); i++ {
		switch c := s[i]; c {
		case '"', '\\':
			dst = append(dst, '\\', c)
		case '\b':
			dst = append(dst, '\\', 'b')
		case '\t':
			dst = append(dst, '\\', 't')
		case '\n':
			dst = append(dst, '\\', 'n')
		case '\f':
			dst = append(dst, '\\', 'f')
		case '\r':
			dst = append(dst, '\\', 'r')
		default:
			if c < 0x20 {
				dst = append(dst, '\\', 'u', '0', '0', hex[c>>4], hex[c&0xF])
			} else {
				dst = append(dst, c)
			}
		}
	}
	return append(dst, '"')
}
