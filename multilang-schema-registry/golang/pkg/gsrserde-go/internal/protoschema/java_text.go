package protoschema

import (
	"regexp"
	"strings"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/types/descriptorpb"
)

// Wire 7.0.1 prints three forms the text parser rejects. javaTextFixes
// rewrites them, so text that parses is never changed.
var (
	// An extension option name without parentheses, as metadata.metadata_key = "k".
	bareOptionName = regexp.MustCompile(
		`^(\s*|\s*(?:(?:optional|required|repeated) )?[\w.]+ \w+ = \d+ \[)([A-Za-z_]\w*)((?:\.[A-Za-z_]\w*)+) = `)
	// A bytes default without quotes, as [default = \001\377], already C-escaped.
	bytesField    = regexp.MustCompile(`^(\s*(?:(?:optional|required) )?bytes \w+ = \d+ \[)(.*)$`)
	defaultOption = regexp.MustCompile(`^(\s*default = )(.*?)(\];)?$`)
	optionsEnd    = regexp.MustCompile(`^\s*\];$`)
	// Option php_generic_services, which descriptorpb does not model. Its line
	// is blanked, so line numbers stay the same, and its value returned.
	phpGenericServices = regexp.MustCompile(`^option php_generic_services = (true|false);$`)
)

// PHPGenericServicesField is the number of php_generic_services in FileOptions,
// a field the Go descriptor types leave unmodeled.
const PHPGenericServicesField = 42

// fieldOptionNames holds the names of the FieldOptions fields. A dotted
// option name that starts with one of them is not an extension.
var fieldOptionNames = func() map[string]bool {
	names := map[string]bool{}
	fields := (&descriptorpb.FieldOptions{}).ProtoReflect().Descriptor().Fields()
	for i := 0; i < fields.Len(); i++ {
		names[string(fields.Get(i).Name())] = true
	}
	return names
}()

func javaTextFixes(text string) (string, *bool) {
	lines := strings.Split(text, "\n")
	changed := false
	inBytesOptions := false
	var php *bool
	for i, line := range lines {
		fixed := line
		if m := phpGenericServices.FindStringSubmatch(fixed); m != nil {
			v := m[1] == "true"
			php = &v
			fixed = ""
		}
		if m := bareOptionName.FindStringSubmatchIndex(fixed); m != nil && !fieldOptionNames[fixed[m[4]:m[5]]] {
			fixed = fixed[:m[4]] + "(" + fixed[m[4]:m[7]] + ")" + fixed[m[7]:]
		}
		if m := bytesField.FindStringSubmatch(fixed); m != nil {
			inBytesOptions = m[2] == ""
			fixed = m[1] + quoteDefault(m[2])
		} else if inBytesOptions {
			if optionsEnd.MatchString(fixed) {
				inBytesOptions = false
			} else {
				fixed = quoteDefault(fixed)
			}
		}
		if fixed != line {
			lines[i] = fixed
			changed = true
		}
	}
	if !changed {
		return text, php
	}
	return strings.Join(lines, "\n"), php
}

// quoteDefault quotes the value of a bare default option. Wire prints the
// default of a bytes field last, so the value runs to the end of the options.
func quoteDefault(s string) string {
	m := defaultOption.FindStringSubmatch(s)
	if m == nil || strings.HasPrefix(m[2], `"`) {
		return s
	}
	return m[1] + `"` + m[2] + `"` + m[3]
}

// setPHPGenericServices sets php_generic_services on the file options as an
// unknown field, which is how a compiled Go descriptor holds it.
func setPHPGenericServices(file *descriptorpb.FileDescriptorProto, value bool) {
	if file.Options == nil {
		file.Options = &descriptorpb.FileOptions{}
	}
	options := file.Options.ProtoReflect()
	raw := protowire.AppendTag(options.GetUnknown(), PHPGenericServicesField, protowire.VarintType)
	options.SetUnknown(protowire.AppendVarint(raw, protowire.EncodeBool(value)))
}
