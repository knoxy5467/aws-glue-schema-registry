package javajson

import (
	"bufio"
	"math"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// javaRow is one input and the text that the Java client registered for it.
// The java column was written by SchemaTextRunner (serializer/testdata/javatext)
// on Java 17. It is empty where Java rejected the input as malformed JSON.
type javaRow struct {
	name string
	in   string
	java string
}

// numberRows are integers, the decimal and E layouts of Double.toString and
// their boundaries, and values out of float64 range.
var numberRows = []javaRow{
	{in: `0`, java: `0`},
	{in: `-0`, java: `0`},
	{in: `1`, java: `1`},
	{in: `-1`, java: `-1`},
	{in: `123`, java: `123`},
	{in: `2147483648`, java: `2147483648`},
	{in: `9223372036854775807`, java: `9223372036854775807`},
	{in: `9223372036854775808`, java: `9223372036854775808`},
	{in: `-9223372036854775809`, java: `-9223372036854775809`},
	{in: `100000000000000000000000`, java: `100000000000000000000000`},
	{in: `0.0`, java: `0.0`},
	{in: `-0.0`, java: `-0.0`},
	{in: `1.0`, java: `1.0`},
	{in: `1.50`, java: `1.5`},
	{in: `0.1`, java: `0.1`},
	{in: `0.10`, java: `0.1`},
	{in: `0.3`, java: `0.3`},
	{in: `100.0`, java: `100.0`},
	{in: `1e2`, java: `100.0`},
	{in: `1E2`, java: `100.0`},
	{in: `1e+2`, java: `100.0`},
	{in: `1e-2`, java: `0.01`},
	{in: `1e0`, java: `1.0`},
	{in: `2e0`, java: `2.0`},
	{in: `-0e0`, java: `-0.0`},
	{in: `0e10`, java: `0.0`},
	{in: `1e6`, java: `1000000.0`},
	{in: `9999999.0`, java: `9999999.0`},
	{in: `9999999.999`, java: `9999999.999`},
	{in: `9999999.9999999999`, java: `1.0E7`},
	{in: `10000000.0`, java: `1.0E7`},
	{in: `1e7`, java: `1.0E7`},
	{in: `-1e7`, java: `-1.0E7`},
	{in: `12345678.9`, java: `1.23456789E7`},
	{in: `0.001`, java: `0.001`},
	{in: `-0.001`, java: `-0.001`},
	{in: `0.00099`, java: `9.9E-4`},
	{in: `0.0009999999999999999`, java: `9.999999999999998E-4`},
	{in: `0.0001`, java: `1.0E-4`},
	{in: `1E-7`, java: `1.0E-7`},
	{in: `1.0E21`, java: `1.0E21`},
	{in: `1e22`, java: `1.0E22`},
	{in: `0.1234567890123456789`, java: `0.12345678901234568`},
	{in: `123456789012345678901234567890.5`, java: `1.2345678901234568E29`},
	{in: `1.7976931348623157e308`, java: `1.7976931348623157E308`},
	{in: `1.7976931348623158e308`, java: `1.7976931348623157E308`},
	{in: `1.7976931348623159e308`, java: `"Infinity"`},
	{in: `1e308`, java: `1.0E308`},
	{in: `1e309`, java: `"Infinity"`},
	{in: `-1e309`, java: `"-Infinity"`},
	{in: `1e400`, java: `"Infinity"`},
	{in: `-1e400`, java: `"-Infinity"`},
	{in: `1e99999`, java: `"Infinity"`},
	{in: `2.2250738585072014E-308`, java: `2.2250738585072014E-308`},
	{in: `2.225073858507201E-308`, java: `2.225073858507201E-308`},
	{in: `2e-324`, java: `0.0`},
	{in: `1e-324`, java: `0.0`},
	{in: `1e-400`, java: `0.0`},
	{in: `-1e-400`, java: `-0.0`},
	{in: `1e-99999`, java: `0.0`},
	{in: `-1.5e-10`, java: `-1.5E-10`},
	{in: `123e-20`, java: `1.23E-18`},
	{in: `1.18575755E-316`, java: `1.18575755E-316`},
	{in: `9.007199254740993E15`, java: `9.007199254740992E15`},
	{in: `2.0E-3`, java: `0.002`},
	{in: `1.0E-5`, java: `1.0E-5`},
	{in: `5.0E-5`, java: `5.0E-5`},
	{in: `4.35E-4`, java: `4.35E-4`},
	{in: `1.1E-3`, java: `0.0011`},
	{in: `1e-323`, java: `1.0E-323`},
	{in: `1e-322`, java: `1.0E-322`},
}

// stringRows are every control character, the short escapes, characters that
// Jackson writes as they are, and escaped keys.
var stringRows = []javaRow{
	{in: `"\u0000"`, java: `"\u0000"`},
	{in: `"\u0001"`, java: `"\u0001"`},
	{in: `"\u0002"`, java: `"\u0002"`},
	{in: `"\u0003"`, java: `"\u0003"`},
	{in: `"\u0004"`, java: `"\u0004"`},
	{in: `"\u0005"`, java: `"\u0005"`},
	{in: `"\u0006"`, java: `"\u0006"`},
	{in: `"\u0007"`, java: `"\u0007"`},
	{in: `"\u0008"`, java: `"\b"`},
	{in: `"\u0009"`, java: `"\t"`},
	{in: `"\u000a"`, java: `"\n"`},
	{in: `"\u000b"`, java: `"\u000B"`},
	{in: `"\u000c"`, java: `"\f"`},
	{in: `"\u000d"`, java: `"\r"`},
	{in: `"\u000e"`, java: `"\u000E"`},
	{in: `"\u000f"`, java: `"\u000F"`},
	{in: `"\u0010"`, java: `"\u0010"`},
	{in: `"\u0011"`, java: `"\u0011"`},
	{in: `"\u0012"`, java: `"\u0012"`},
	{in: `"\u0013"`, java: `"\u0013"`},
	{in: `"\u0014"`, java: `"\u0014"`},
	{in: `"\u0015"`, java: `"\u0015"`},
	{in: `"\u0016"`, java: `"\u0016"`},
	{in: `"\u0017"`, java: `"\u0017"`},
	{in: `"\u0018"`, java: `"\u0018"`},
	{in: `"\u0019"`, java: `"\u0019"`},
	{in: `"\u001a"`, java: `"\u001A"`},
	{in: `"\u001b"`, java: `"\u001B"`},
	{in: `"\u001c"`, java: `"\u001C"`},
	{in: `"\u001d"`, java: `"\u001D"`},
	{in: `"\u001e"`, java: `"\u001E"`},
	{in: `"\u001f"`, java: `"\u001F"`},
	{in: `"\u007f"`, java: "\"\x7f\""},
	{in: `"\u0080"`, java: "\"\u0080\""},
	{in: `"\u009f"`, java: "\"\u009f\""},
	{in: `"\u00a0"`, java: "\"\u00a0\""},
	{in: `"\u2028"`, java: "\"\u2028\""},
	{in: `"\u2029"`, java: "\"\u2029\""},
	{in: `"\ufeff"`, java: "\"\ufeff\""},
	{in: `"\uffff"`, java: "\"\uffff\""},
	{in: `"\ud83d\ude00"`, java: `"😀"`},
	{in: `"\u002f"`, java: `"/"`},
	{in: `"\u005c"`, java: `"\\"`},
	{in: `"\u0022"`, java: `"\""`},
	{in: `"\u003c\u003e\u0026\u0027"`, java: `"<>&'"`},
	{in: `"\u0061\u0000\u0062"`, java: `"a\u0000b"`},
	{in: `"\u0063\u0061\u0066\u00e9"`, java: `"café"`},
	{in: `"\b\t\n\f\r"`, java: `"\b\t\n\f\r"`},
	{in: `"\/"`, java: `"/"`},
	{in: `"\u001F\u001f"`, java: `"\u001F\u001F"`},
	{in: "\"\x7f\u2028é😀\"", java: "\"\x7f\u2028é😀\""},
	{in: `"\ud800"`, java: `"?"`},
	{in: `"\udc00x"`, java: `"?x"`},
	{in: `"\ud83dA"`, java: `"?A"`},
	{in: `"\ud800\u0041"`, java: `"?A"`},
	{in: `"\ud83d\ud83d\ude00"`, java: `"?😀"`},
	{in: `"\ud83d\ud83d"`, java: `"??"`},
	{in: `"\ude00\ud83d"`, java: `"??"`},
	{in: `"a\udbffb\udfff"`, java: `"a?b?"`},
	{in: `"\uD83D\uDE00\uDE00"`, java: `"😀?"`},
	{in: `"\uDBFF\uDC00"`, java: "\"\U0010FC00\""},
	{in: `"\uDBFF\udfff\uD800"`, java: "\"\U0010FFFF?\""},
	{in: `"\\ud800"`, java: `"\\ud800"`},
	{in: `"\ufffd\ud800\ufffd"`, java: "\"\ufffd?\ufffd\""},
	{in: `["\ud800","x"]`, java: `["?","x"]`},
	{in: `{"k":"v\udc00"}`, java: `{"k":"v?"}`},
	{in: `{"k\ud83d\ude00":"\ud800"}`, java: `{"k😀":"?"}`},
	// Jackson rejects a lone surrogate in an object key.
	{name: "lone high surrogate in a key", in: `{"k\ud800":"v"}`},
	{name: "lone low surrogate in a key", in: `{"a":1,"b\udc00":2}`},
	{name: "lone surrogate in a key before the colon", in: `{"\ud800" : 1}`},
	{name: "lone surrogate in a nested key", in: `{"k":{"\ud800":"x"}}`},
	{name: "lone surrogate in a key after the value", in: `{} {"\ud800":1}`, java: `{}`},
	{in: `{"\u0001k\"":"v"}`, java: `{"\u0001k\"":"v"}`},
}

// limitRows are Jackson's read limits, text around the value and duplicate keys.
var limitRows = []javaRow{
	{name: "array depth 1000", in: nest("[", "", "]", 1000), java: nest("[", "", "]", 1000)},
	{name: "array depth 1001", in: nest("[", "", "]", 1001), java: ""},
	{name: "object depth 1000", in: nest(`{"a":`, "1", "}", 1000), java: nest(`{"a":`, "1", "}", 1000)},
	{name: "object depth 1001", in: nest(`{"a":`, "1", "}", 1001), java: ""},
	{name: "integer of 1000 digits", in: ones(1000), java: ones(1000)},
	{name: "integer of 1001 digits", in: ones(1001), java: ""},
	{name: "negative integer of 1000 digits", in: "-" + ones(1000), java: "-" + ones(1000)},
	{name: "negative integer of 1001 digits", in: "-" + ones(1001), java: ""},
	{name: "fraction of 1002 chars", in: "1." + ones(1000), java: `1.1111111111111112`},
	{name: "fraction of 1003 chars", in: "1." + ones(1001), java: ""},
	{name: "negative fraction of 1002 chars", in: "-1." + ones(1000), java: `-1.1111111111111112`},
	{name: "negative fraction of 1003 chars", in: "-1." + ones(1001), java: ""},
	{name: "exponent of 1002 chars", in: "1e" + strings.Repeat("0", 999) + "1", java: `10.0`},
	{name: "exponent of 1003 chars", in: "1e" + strings.Repeat("0", 1000) + "1", java: ""},
	{name: "signed exponent of 1002 chars", in: ones(998) + ".1e-1", java: `"Infinity"`},
	{name: "signed exponent of 1003 chars", in: ones(999) + ".1e-1", java: ""},
	{name: "plus exponent of 1002 chars", in: ones(999) + "e+10", java: `"Infinity"`},
	{name: "plus exponent of 1003 chars", in: ones(1000) + "e+10", java: ""},
	{name: "two signs, 1002 chars", in: "-" + ones(999) + "e-10", java: `"-Infinity"`},
	{name: "leading whitespace", in: " \t\r\n{}", java: `{}`},
	{name: "text after the value", in: `{} x`, java: `{}`},
	{name: "second value", in: `{}{}`, java: `{}`},
	{name: "unmatched bracket after the value", in: `{}]`, java: `{}`},
	{name: "text after a number", in: `1 x`, java: `1`},
	{name: "scalar", in: ` true `, java: `true`},
	{name: "byte order mark", in: "\ufeff{}", java: ""},
	{name: "NaN", in: `NaN`, java: ""},
	{name: "comment", in: `{/*c*/}`, java: ""},
	{name: "duplicate key with another type", in: `{"a":{"x":1},"a":[1]}`, java: `{"a":[1]}`},
}

func nest(open, inner, closing string, depth int) string {
	return strings.Repeat(open, depth) + inner + strings.Repeat(closing, depth)
}

func ones(n int) string { return strings.Repeat("1", n) }

func TestText_MatchesJava(t *testing.T) {
	for _, table := range []struct {
		name string
		rows []javaRow
	}{{"number", numberRows}, {"string", stringRows}, {"limit", limitRows}} {
		t.Run(table.name, func(t *testing.T) {
			for _, row := range table.rows {
				name := row.name
				if name == "" {
					name = row.in
				}
				t.Run(name, func(t *testing.T) {
					got, err := Text(row.in)
					switch {
					case row.java == "":
						assert.Error(t, err)
					default:
						require.NoError(t, err)
						assert.Equal(t, row.java, got)
					}
				})
			}
		})
	}
}

// Java returns its own text unchanged, checked with the runner for every row
// above. Go must do the same.
func TestText_JavaTextIsUnchanged(t *testing.T) {
	for _, rows := range [][]javaRow{numberRows, stringRows, limitRows} {
		for _, row := range rows {
			if row.java == "" {
				continue
			}
			name := row.name
			if name == "" {
				name = row.java
			}
			t.Run(name, func(t *testing.T) {
				got, err := Text(row.java)
				require.NoError(t, err)
				assert.Equal(t, row.java, got)
			})
		}
	}
}

func TestParse_KeepsKeyOrder(t *testing.T) {
	v, err := Parse(`{"b":1,"a":2,"b":3}`)
	require.NoError(t, err)
	require.Equal(t, Object, v.Kind)
	require.Len(t, v.Members, 2)
	assert.Equal(t, "b", v.Members[0].Key)
	assert.Equal(t, "3", v.Members[0].Value.Text)
	assert.Equal(t, "a", v.Members[1].Key)
}

// double17Rows reads testdata/double17.txt. A line holds a row name, then the
// bits of a double in hex, then the text of Java 17.
func double17Rows(t *testing.T) []double17Row {
	t.Helper()
	file, err := os.Open("testdata/double17.txt")
	require.NoError(t, err)
	defer file.Close()
	var rows []double17Row
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		require.Len(t, fields, 3, line)
		bits, err := strconv.ParseUint(fields[1], 16, 64)
		require.NoError(t, err, line)
		rows = append(rows, double17Row{name: fields[0], f: math.Float64frombits(bits), java: fields[2]})
	}
	require.NoError(t, scanner.Err())
	require.NotEmpty(t, rows)
	return rows
}

type double17Row struct {
	name string
	f    float64
	java string
}

func TestAppendDouble_MatchesJava17(t *testing.T) {
	for _, row := range double17Rows(t) {
		t.Run(row.name, func(t *testing.T) {
			assert.Equal(t, row.java, string(AppendDouble(nil, row.f)))
		})
	}
}

// A schema that Java wrote reads back to the same text.
func TestText_Java17DoubleIsUnchanged(t *testing.T) {
	for _, row := range double17Rows(t) {
		t.Run(row.name, func(t *testing.T) {
			got, err := Text(row.java)
			require.NoError(t, err)
			assert.Equal(t, row.java, got)
		})
	}
}
