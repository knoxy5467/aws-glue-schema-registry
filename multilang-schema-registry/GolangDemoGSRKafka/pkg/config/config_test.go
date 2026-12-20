package config

import (
	"bufio"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
)

// writeProps writes content to a new properties file and returns its path.
func writeProps(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "gsr.properties")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// The validation oracle is set algebra over the inputs. A defect is a reason
// to reject, and the error holds exactly the phrases of the defects.
func TestValidate_Matrix(t *testing.T) {
	brokers := []struct {
		name, in string
		want     []string
	}{
		{"one", "a:1", []string{"a:1"}},
		{"two-with-spaces", "a:1, b:2 ", []string{"a:1", "b:2"}},
		{"empty", "", nil},
		{"comma", ",", nil},
		{"spaces-and-commas", " , ,", nil},
		{"trailing-comma", "a:1,", []string{"a:1"}},
	}
	topics := []struct{ name, user, order string }{
		{"distinct", "users", "orders"},
		{"order-empty", "users", ""},
		{"same", "users", "users"},
		{"user-empty", "", "orders"},
		{"both-empty", "", ""},
	}
	for _, b := range brokers {
		for _, p := range topics {
			t.Run("brokers="+b.name+"/topics="+p.name, func(t *testing.T) {
				cell := "brokers=" + b.name + "/topics=" + p.name
				cfg := NewConfig(b.in, p.user, p.order, "gsr.properties")
				if !slices.Equal(cfg.Kafka.Brokers, b.want) {
					t.Errorf("%s: brokers = %q, want %q", cell, cfg.Kafka.Brokers, b.want)
				}
				phrases := map[string]bool{
					"-brokers":                     len(b.want) == 0,
					"-user-topic cannot be empty":  p.user == "",
					"-order-topic cannot be empty": p.order == "",
					"own topic":                    p.user != "" && p.user == p.order,
				}
				err := cfg.Validate()
				anyDefect := false
				for phrase, defect := range phrases {
					anyDefect = anyDefect || defect
					if has := err != nil && strings.Contains(err.Error(), phrase); has != defect {
						t.Errorf("%s: Validate() = %v, phrase %q present is %v, want %v", cell, err, phrase, has, defect)
					}
				}
				if (err != nil) != anyDefect {
					t.Errorf("%s: Validate() = %v, want an error exactly when a defect exists (%v)", cell, err, anyDefect)
				}
			})
		}
	}
}

// loadOutcome is what loading a file gives: the settings, or an error that
// names a line (errLine above 0). errText is the exact text after the line.
type loadOutcome struct {
	settings map[string]string
	errLine  int
	errText  string
}

// checkLoad writes content to a properties file, loads it and compares the
// result with want, the outcome of java.util.Properties.load
// (ConfigurationFileReader.java:26).
func checkLoad(t *testing.T, cell, content string, want loadOutcome) {
	t.Helper()
	path := writeProps(t, content)
	got, err := LoadGSRConfig(path)
	if want.errLine > 0 {
		prefix := fmt.Sprintf("GSR config %s line %d: ", path, want.errLine)
		if err == nil || err.Error() != prefix+want.errText {
			t.Errorf("%s: LoadGSRConfig() = %v, settings %q, want an error that starts with %q and ends with %q", cell, err, got, prefix, want.errText)
		}
		return
	}
	if err != nil {
		t.Fatalf("%s: LoadGSRConfig() = %v", cell, err)
	}
	if !maps.Equal(got, want.settings) {
		t.Errorf("%s: settings = %q, want %q", cell, got, want.settings)
	}
}

// grammarCases are the line kinds of the properties grammar. The line sits
// between the settings a=1 and z=26 and adds the settings in want. Java keeps
// the white space at the end of a value, and a line without a separator is a
// key with an empty value.
var grammarCases = []struct {
	name, line string
	want       map[string]string
}{
	{"hash-comment", "# k=v", nil},
	{"bang-comment", "! k=v", nil},
	{"blank", "", nil},
	{"spaces-only", "   ", nil},
	{"key-value", "k=v", map[string]string{"k": "v"}},
	{"spaced", " k = v ", map[string]string{"k": "v "}},
	{"dotted-key-spaced", "  registry.name = default-registry ", map[string]string{"registry.name": "default-registry "}},
	{"value-with-equals", "k=a=b", map[string]string{"k": "a=b"}},
	{"empty-value", "k=", map[string]string{"k": ""}},
	{"colon", "k: v", map[string]string{"k": "v"}},
	{"space-separator", "k v", map[string]string{"k": "v"}},
	{"space-ends-the-key", "k b=c", map[string]string{"k": "b=c"}},
	{"no-separator", "k", map[string]string{"k": ""}},
	{"empty-key", "=v", map[string]string{"": "v"}},
}

func TestLoadGSRConfig_Grammar(t *testing.T) {
	for _, c := range grammarCases {
		for _, ending := range []struct{ name, eol string }{{"lf", "\n"}, {"crlf", "\r\n"}, {"cr", "\r"}} {
			cell := "line=" + c.name + "/ending=" + ending.name
			t.Run(cell, func(t *testing.T) {
				t.Parallel()
				content := "a=1" + ending.eol + c.line + ending.eol + "z=26" + ending.eol
				settings := map[string]string{"a": "1", "z": "26"}
				maps.Copy(settings, c.want)
				checkLoad(t, cell, content, loadOutcome{settings: settings})
			})
		}
	}
}

func TestLoadGSRConfig_ErrorLine(t *testing.T) {
	rows := []struct {
		name, content string
		line          int
	}{
		{"first-line", "k=\\u12\na=1\n", 1},
		{"after-comments-and-blanks", "a=1\n# c\n\n! c\nk=\\u12\nz=26\n", 5},
		{"last-line-without-newline", "a=1\nk=\\u12", 2},
		{"continued-line-reports-its-first-line", "a=1\nk=\\\n\\u12\n", 2},
		{"short-unicode-escape", "a=1\nk=\\u12\n", 2},
		{"non-hex-unicode-escape", "a=1\nk=\\uZZZZ\n", 2},
		{"bad-escape-in-key", "a=1\n\\u12=v\n", 2},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			t.Parallel()
			checkLoad(t, r.name, r.content, loadOutcome{errLine: r.line, errText: `malformed \u escape`})
		})
	}
}

func TestLoadGSRConfig_Files(t *testing.T) {
	rows := []struct {
		name, content string
		want          map[string]string
	}{
		{"duplicate-key-last-wins", "k=1\nk=2\n", map[string]string{"k": "2"}},
		{"continuation-joins-lines", "k=a\\\n   b\n", map[string]string{"k": "ab"}},
		{"continuation-line-is-not-a-comment", "k=a\\\n# b\n", map[string]string{"k": "a# b"}},
		{"continuation-ends-at-a-blank-line", "k=a\\\n\nj=1\n", map[string]string{"k": "a", "j": "1"}},
		{"continuation-at-end-of-file", "k=a\\", map[string]string{"k": "a"}},
		{"even-backslashes-do-not-continue", "k=a\\\\\nj=b\n", map[string]string{"k": "a\\", "j": "b"}},
		{"escaped-separators", "key\\:with\\:colons=value\\=with\\=equals\n", map[string]string{"key:with:colons": "value=with=equals"}},
		{"unicode-and-control-escapes", "k=\\u0041\\tB\n", map[string]string{"k": "A\tB"}},
		{"newline-return-formfeed-escapes", "k=a\\nb\\rc\\fd\n", map[string]string{"k": "a\nb\rc\fd"}},
		{"colon-after-equals-stays-in-value", "k=a:b\n", map[string]string{"k": "a:b"}},
		// Java reads each byte as one ISO-8859-1 character, so the three bytes
		// of a UTF-8 byte order mark are three characters of the first key.
		{"bom-bytes-are-three-characters-of-the-first-key", "\xef\xbb\xbfregion=us-east-1\n", map[string]string{"\u00ef\u00bb\u00bfregion": "us-east-1"}},
		{"utf8-bytes-are-one-character-each", "k=\xc3\xa9\n", map[string]string{"k": "\u00c3\u00a9"}},
		{"unicode-escape-gives-the-character", "k=\\u00e9\n", map[string]string{"k": "\u00e9"}},
		{"surrogate-pair-escape-gives-one-character", "k=\\uD83D\\uDE00\n", map[string]string{"k": "\U0001F600"}},
		{"escaped-trailing-space-stays", "k=v\\ \n", map[string]string{"k": "v "}},
		{"escaped-space-in-key", "a\\ b=c\n", map[string]string{"a b": "c"}},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			t.Parallel()
			checkLoad(t, r.name, r.content, loadOutcome{settings: r.want})
		})
	}

	t.Run("missing-file", func(t *testing.T) {
		_, err := LoadGSRConfig(filepath.Join(t.TempDir(), "missing.properties"))
		if err == nil || !strings.HasPrefix(err.Error(), "open GSR config: ") || !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("missing-file: LoadGSRConfig() = %v, want an open error that wraps ErrNotExist", err)
		}
	})

	t.Run("line-over-64-KiB", func(t *testing.T) {
		_, err := LoadGSRConfig(writeProps(t, "k="+strings.Repeat("x", 64*1024)+"\n"))
		if err == nil || !strings.HasPrefix(err.Error(), "read GSR config: ") || !errors.Is(err, bufio.ErrTooLong) {
			t.Errorf("line-over-64-KiB: LoadGSRConfig() = %v, want a read error that wraps ErrTooLong", err)
		}
	})
}

// The configuration that the commands pass to the library must pass its own
// validation, or no serializer or deserializer can be built from it.
func TestProtobufConfiguration(t *testing.T) {
	descriptor := (&wrapperspb.StringValue{}).ProtoReflect().Descriptor()
	gsrConfigs := []struct {
		name string
		in   map[string]string
	}{
		{"nil", nil},
		{"empty", map[string]string{}},
		{"populated", map[string]string{"region": "us-east-1"}},
	}
	for _, g := range gsrConfigs {
		for _, withDescriptor := range []bool{false, true} {
			cell := fmt.Sprintf("gsrConfig=%s/descriptor=%v", g.name, withDescriptor)
			t.Run(cell, func(t *testing.T) {
				var want = descriptor
				if !withDescriptor {
					want = nil
				}
				cfg := ProtobufConfiguration(g.in, want)

				if err := cfg.Validate(); err != nil {
					t.Fatalf("%s: Validate() = %v", cell, err)
				}
				if !maps.Equal(cfg.GsrConfig, g.in) {
					t.Errorf("%s: GsrConfig = %v, want %v", cell, cfg.GsrConfig, g.in)
				}
				if cfg.ProtobufMessageDescriptor != want {
					t.Errorf("%s: descriptor = %v, want %v", cell, cfg.ProtobufMessageDescriptor, want)
				}
				if cfg.DataFormat != common.DataFormatProtobuf {
					t.Errorf("%s: DataFormat = %v, want %v", cell, cfg.DataFormat, common.DataFormatProtobuf)
				}
			})
		}
	}
}
