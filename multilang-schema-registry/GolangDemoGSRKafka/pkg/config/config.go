package config

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"unicode/utf16"

	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
)

type Config struct {
	Kafka KafkaConfig
	AWS   AWSConfig
}

type KafkaConfig struct {
	Brokers    []string
	UserTopic  string
	OrderTopic string
}

type AWSConfig struct {
	Region     string
	ConfigPath string
}

func NewConfig(brokers, userTopic, orderTopic, configPath string) *Config {
	return &Config{
		Kafka: KafkaConfig{
			Brokers:    parseBrokers(brokers),
			UserTopic:  userTopic,
			OrderTopic: orderTopic,
		},
		AWS: AWSConfig{
			ConfigPath: configPath,
		},
	}
}

// Validate reports a setting that no command can run with. A command calls it
// before it opens a connection or creates a topic.
func (c *Config) Validate() error {
	var errs []error
	if len(c.Kafka.Brokers) == 0 {
		errs = append(errs, errors.New("no Kafka broker given: -brokers needs at least one host:port"))
	}
	if c.Kafka.UserTopic == "" {
		errs = append(errs, errors.New("-user-topic cannot be empty"))
	}
	if c.Kafka.OrderTopic == "" {
		errs = append(errs, errors.New("-order-topic cannot be empty"))
	}
	if c.Kafka.UserTopic != "" && c.Kafka.UserTopic == c.Kafka.OrderTopic {
		errs = append(errs, fmt.Errorf("-user-topic and -order-topic are both %q; each message type needs its own topic", c.Kafka.UserTopic))
	}
	return errors.Join(errs...)
}

// LoadGSRConfig reads a properties file into the map that the GSR
// configuration takes as its string settings. It reads the grammar of
// java.util.Properties.load, which is how the Java client reads the same file.
// A key ends at the first unescaped =, : or white space, and the rest of the
// line after the separator is the value. Blank lines and lines that start with
// # or ! are skipped. A line that ends in a backslash continues on the next
// line. The backslash escapes of Java are read: \:, \=, \\, \t, \n, \r, \f
// and \uXXXX. Java reads the file as ISO-8859-1, so each byte is one
// character. The three bytes of a UTF-8 byte order mark become U+00EF U+00BB
// U+00BF in the first key. A non-ASCII character in a file needs a \uXXXX
// escape. A \u escape without four hex digits is an error, as in Java.
func LoadGSRConfig(path string) (map[string]string, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open GSR config: %w", err)
	}
	defer file.Close()

	settings := make(map[string]string)
	scanner := bufio.NewScanner(file)
	scanner.Split(scanPropertiesLines)
	lineNumber := 0
	next := func() (string, bool) {
		if !scanner.Scan() {
			return "", false
		}
		lineNumber++
		return strings.TrimLeft(scanner.Text(), propertiesSpace), true
	}
	for {
		line, ok := next()
		if !ok {
			break
		}
		if line == "" || line[0] == '#' || line[0] == '!' {
			continue
		}
		first := lineNumber
		for endsInContinuation(line) {
			more, ok := next()
			if !ok {
				line = line[:len(line)-1]
				break
			}
			line = line[:len(line)-1] + more
		}
		key, value, err := parseSetting(line)
		if err != nil {
			return nil, fmt.Errorf("GSR config %s line %d: %w", path, first, err)
		}
		settings[key] = value
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("read GSR config: %w", err)
	}
	return settings, nil
}

// propertiesSpace holds the white space of a properties file, which is the
// space, the tab and the form feed and nothing else.
const propertiesSpace = " \t\f"

// scanPropertiesLines splits at \n, \r and \r\n, the line ends of a Java
// properties file.
func scanPropertiesLines(data []byte, atEOF bool) (int, []byte, error) {
	i := bytes.IndexAny(data, "\r\n")
	switch {
	case i < 0 && atEOF && len(data) > 0:
		return len(data), data, nil
	case i < 0, data[i] == '\r' && i+1 == len(data) && !atEOF:
		return 0, nil, nil
	case data[i] == '\r' && i+1 < len(data) && data[i+1] == '\n':
		return i + 2, data[:i], nil
	}
	return i + 1, data[:i], nil
}

// endsInContinuation reports whether line ends in an odd number of backslashes.
func endsInContinuation(line string) bool {
	n := 0
	for i := len(line) - 1; i >= 0 && line[i] == '\\'; i-- {
		n++
	}
	return n%2 == 1
}

// parseSetting splits one logical line as Properties.load does and reads the
// escapes in the key and the value. The key ends at the first unescaped =, :
// or white space. White space around the separator is skipped, and one = or :
// in it ends the separator. The rest of the line is the value, trailing white
// space included. A line with no separator is a key with an empty value.
func parseSetting(line string) (key, value string, err error) {
	end, escaped := 0, false
	for ; end < len(line); end++ {
		c := line[end]
		if !escaped && strings.IndexByte("=:"+propertiesSpace, c) >= 0 {
			break
		}
		escaped = c == '\\' && !escaped
	}
	rest := strings.TrimLeft(line[end:], propertiesSpace)
	if rest != "" && (rest[0] == '=' || rest[0] == ':') {
		rest = strings.TrimLeft(rest[1:], propertiesSpace)
	}
	if key, err = unescape(line[:end]); err != nil {
		return "", "", err
	}
	value, err = unescape(rest)
	return key, value, err
}

// unescape reads the backslash escapes of a Java properties file. A backslash
// before any other character stands for that character, and a backslash at the
// end is dropped. Each byte outside an escape is one character, as in Java,
// and the result is decoded from UTF-16 code units, as a Java string is.
func unescape(s string) (string, error) {
	var out []uint16
	for i := 0; i < len(s); i++ {
		if s[i] != '\\' {
			out = append(out, uint16(s[i]))
			continue
		}
		if i++; i == len(s) {
			break
		}
		switch s[i] {
		case 't':
			out = append(out, '\t')
		case 'n':
			out = append(out, '\n')
		case 'r':
			out = append(out, '\r')
		case 'f':
			out = append(out, '\f')
		case 'u':
			if i+5 > len(s) {
				return "", errors.New(`malformed \u escape`)
			}
			code, err := strconv.ParseUint(s[i+1:i+5], 16, 16)
			if err != nil {
				return "", errors.New(`malformed \u escape`)
			}
			out = append(out, uint16(code))
			i += 4
		default:
			out = append(out, uint16(s[i]))
		}
	}
	return string(utf16.Decode(out)), nil
}

// ProtobufConfiguration builds the GSR configuration for protobuf messages.
// The descriptor is optional. A deserializer uses it to build messages of one
// type, and a serializer takes the type from each message.
func ProtobufConfiguration(gsrConfig map[string]string, messageDescriptor protoreflect.MessageDescriptor) *common.Configuration {
	configMap := map[string]interface{}{
		common.DataFormatTypeKey: common.DataFormatProtobuf,
		common.GSRConfigPathKey:  gsrConfig,
	}
	if messageDescriptor != nil {
		configMap[common.ProtobufMessageDescriptorKey] = messageDescriptor
	}
	return common.NewConfiguration(configMap)
}

// parseBrokers splits comma-separated broker string and trims whitespace
func parseBrokers(brokers string) []string {
	parts := strings.Split(brokers, ",")
	result := make([]string, 0, len(parts))
	for _, part := range parts {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			result = append(result, trimmed)
		}
	}
	return result
}
