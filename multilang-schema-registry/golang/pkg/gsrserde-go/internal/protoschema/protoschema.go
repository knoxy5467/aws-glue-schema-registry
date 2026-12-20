// Package protoschema parses protobuf schema text registered with the Glue
// Schema Registry and caches the result.
//
// A schema is either .proto source text or a base64-encoded
// FileDescriptorProto. Messages are numbered the way the Java library numbers
// them. A breadth-first walk visits the top-level messages and their nested
// messages. The list is then sorted by full name. The position in that sorted
// list is the message index carried on the wire.
package protoschema

import (
	"encoding/base64"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/jhump/protoreflect/desc"
	"github.com/jhump/protoreflect/desc/protoparse"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
)

//lint:file-ignore SA1019 Proto text parsing uses jhump.

// DefaultCacheSize is the number of parsed schemas the shared cache keeps. It
// matches the bound of the descriptor cache in the Java library.
const DefaultCacheSize = 200

// Entry is a parsed schema with its message index table.
type Entry struct {
	// File is the parsed file descriptor.
	File *desc.FileDescriptor

	// text is the schema definition the entry was parsed from.
	text     string
	messages []*desc.MessageDescriptor
	byName   map[string]uint32

	// linkErr is set on an entry that holds only the message index. The text
	// imports a file outside the supported set, or it does not parse to the
	// messages of the file it was printed from. File is nil then.
	linkErr error
	names   []string

	nativeOnce  sync.Once
	nativeFiles *protoregistry.Files

	// evicted is set when the LRU drops the entry.
	evicted atomic.Bool
}

// Len returns the number of messages in the schema.
func (e *Entry) Len() int { return len(e.byName) }

// Names returns the message full names in index order.
func (e *Entry) Names() []string {
	if e.linkErr != nil {
		return append([]string(nil), e.names...)
	}
	names := make([]string, len(e.messages))
	for i, m := range e.messages {
		names[i] = m.GetFullyQualifiedName()
	}
	return names
}

// IndexOf returns the wire index of the message with the given full name.
func (e *Entry) IndexOf(fullName string) (uint32, bool) {
	i, ok := e.byName[fullName]
	return i, ok
}

// ByIndex returns the message at the given wire index.
func (e *Entry) ByIndex(index uint32) (*desc.MessageDescriptor, bool) {
	if uint64(index) >= uint64(len(e.messages)) {
		return nil, false
	}
	return e.messages[index], true
}

// ByName returns the message with the given full name.
func (e *Entry) ByName(fullName string) (*desc.MessageDescriptor, bool) {
	i, ok := e.byName[fullName]
	if !ok || e.linkErr != nil {
		return nil, false
	}
	return e.messages[i], true
}

// MessageDescriptor returns the message with the given full name as a
// protoreflect descriptor for building dynamic messages.
//
// The parser's descriptors resolve field presence from the file features on
// every call, which slows each dynamic decode. The schema is converted with
// protodesc once, on first use. If the conversion fails, the parser's own
// descriptor is returned.
func (e *Entry) MessageDescriptor(fullName string) (protoreflect.MessageDescriptor, bool) {
	i, ok := e.byName[fullName]
	if !ok || e.linkErr != nil {
		return nil, false
	}
	e.nativeOnce.Do(func() { e.nativeFiles = nativeFiles(e.File) })
	if e.nativeFiles != nil {
		if d, err := e.nativeFiles.FindDescriptorByName(protoreflect.FullName(fullName)); err == nil {
			if m, ok := d.(protoreflect.MessageDescriptor); ok {
				return m, true
			}
		}
	}
	return e.messages[i].UnwrapMessage(), true
}

// nativeFiles converts the file and the files it imports with protodesc. It
// returns nil when any of them cannot be converted.
func nativeFiles(file *desc.FileDescriptor) *protoregistry.Files {
	files := new(protoregistry.Files)
	done := map[string]bool{}
	var add func(f *desc.FileDescriptor) bool
	add = func(f *desc.FileDescriptor) bool {
		if done[f.GetName()] {
			return true
		}
		for _, dep := range f.GetDependencies() {
			if !add(dep) {
				return false
			}
		}
		converted, err := protodesc.NewFile(f.AsFileDescriptorProto(), files)
		if err != nil {
			return false
		}
		if err := files.RegisterFile(converted); err != nil {
			return false
		}
		done[f.GetName()] = true
		return true
	}
	if !add(file) {
		return nil
	}
	return files
}

func newEntry(text string, file *desc.FileDescriptor) *Entry {
	var all []*desc.MessageDescriptor
	queue := append([]*desc.MessageDescriptor(nil), file.GetMessageTypes()...)
	for len(queue) > 0 {
		m := queue[0]
		queue = queue[1:]
		all = append(all, m)
		queue = append(queue, m.GetNestedMessageTypes()...)
	}
	sort.SliceStable(all, func(i, j int) bool {
		return all[i].GetFullyQualifiedName() < all[j].GetFullyQualifiedName()
	})
	byName := make(map[string]uint32, len(all))
	for i, m := range all {
		byName[m.GetFullyQualifiedName()] = uint32(i)
	}
	return &Entry{File: file, text: text, messages: all, byName: byName}
}

// newIndexEntry returns an entry that holds only the message index of file.
// Get returns linkErr for it.
func newIndexEntry(text string, file *descriptorpb.FileDescriptorProto, linkErr error) *Entry {
	names := MessageNames(file)
	byName := make(map[string]uint32, len(names))
	for i, name := range names {
		byName[name] = uint32(i)
	}
	return &Entry{text: text, byName: byName, linkErr: linkErr, names: names}
}

// MessageNames returns the full names of the messages in file in wire index
// order. The order is the one newEntry builds from a linked file.
func MessageNames(file *descriptorpb.FileDescriptorProto) []string {
	type pending struct {
		prefix  string
		message *descriptorpb.DescriptorProto
	}
	prefix := ""
	if file.GetPackage() != "" {
		prefix = file.GetPackage() + "."
	}
	var queue []pending
	for _, m := range file.GetMessageType() {
		queue = append(queue, pending{prefix, m})
	}
	var names []string
	for len(queue) > 0 {
		p := queue[0]
		queue = queue[1:]
		name := p.prefix + p.message.GetName()
		names = append(names, name)
		for _, nested := range p.message.GetNestedType() {
			queue = append(queue, pending{name + ".", nested})
		}
	}
	sort.Strings(names)
	return names
}

// parseUnlinked returns the descriptor of a schema without resolving its
// imports. It reads both the text and the base64 form.
func parseUnlinked(schemaDefinition string) (*descriptorpb.FileDescriptorProto, error) {
	if data, err := base64.StdEncoding.DecodeString(schemaDefinition); err == nil {
		var fdProto descriptorpb.FileDescriptorProto
		if err := proto.Unmarshal(data, &fdProto); err != nil {
			return nil, err
		}
		return &fdProto, nil
	}
	text, _ := javaTextFixes(schemaDefinition)
	parser := protoparse.Parser{Accessor: importAccessor(schemaFileName, text)}
	files, err := parser.ParseFilesButDoNotLink(schemaFileName)
	if err != nil {
		return nil, err
	}
	if len(files) == 0 {
		return nil, errors.New("no file produced")
	}
	return files[0], nil
}

// Parse turns a registered schema definition into a file descriptor.
//
// Input that is valid base64 is a serialized FileDescriptorProto. A failure to
// unmarshal or link it is never retried as text, because the text parser's
// syntax error would hide the real cause. Other input is .proto text, which
// includes the text the Java client writes. Both forms resolve imports from
// the supported set. An import outside it matches ErrUnsupportedImport, and
// so does a field of a type from descriptor.proto.
func Parse(schemaDefinition string) (*desc.FileDescriptor, error) {
	if data, err := base64.StdEncoding.DecodeString(schemaDefinition); err == nil {
		var fdProto descriptorpb.FileDescriptorProto
		if err := proto.Unmarshal(data, &fdProto); err != nil {
			return nil, fmt.Errorf("unmarshal FileDescriptorProto: %w", err)
		}
		return LinkFile(&fdProto)
	}
	file, err := parseText(schemaDefinition)
	// The accessor reports every file outside the supported set as missing.
	if err != nil && errors.Is(err, os.ErrNotExist) {
		return nil, &importError{err}
	}
	if err != nil {
		return nil, err
	}
	if err := rejectDescriptorTypes(file); err != nil {
		return nil, err
	}
	return file, nil
}

// parseText parses .proto text, including the text the Java client registers.
func parseText(schemaDefinition string) (*desc.FileDescriptor, error) {
	text, phpGenericServices := javaTextFixes(schemaDefinition)
	file, err := parseFixedText(text)
	if err != nil || phpGenericServices == nil {
		return file, err
	}
	fdProto := proto.Clone(file.AsFileDescriptorProto()).(*descriptorpb.FileDescriptorProto)
	setPHPGenericServices(fdProto, *phpGenericServices)
	return linkWithDependencies(fdProto, file.GetDependencies())
}

func parseFixedText(schemaDefinition string) (*desc.FileDescriptor, error) {
	parser := protoparse.Parser{
		ImportPaths:      []string{},
		InferImportPaths: true,
		Accessor:         importAccessor(schemaFileName, schemaDefinition),
	}
	files, err := parser.ParseFiles(schemaFileName)
	if err != nil {
		if strings.Contains(err.Error(), explicitMapEntryError) {
			return parseWithExplicitMapEntries(schemaDefinition)
		}
		return nil, fmt.Errorf("parse .proto text: %w", err)
	}
	if len(files) == 0 {
		return nil, errors.New("parse .proto text: no file produced")
	}
	return files[0], nil
}

// schemaFileName is the name the schema text is parsed under.
const schemaFileName = "schema.proto"

// frontSlots is the number of front slots. It must be a power of two.
const frontSlots = 8

// frontRefreshMask makes about one front hit in 64 refresh the LRU recency.
// Without it a schema served from a front slot would be evicted as idle.
const frontRefreshMask = 63

// Cache is a bounded cache of parsed schemas keyed by schema text. It is safe
// for concurrent use. An LRU lookup hashes the whole text under a lock. The
// front slots skip that for recent entries, and evicted entries leave them.
type Cache struct {
	entries *lru.Cache[string, *Entry]
	front   [frontSlots]atomic.Pointer[Entry]

	// beforePublish runs after an entry was found or added in the LRU and
	// before it goes into a front slot. Tests set it to evict in that window.
	beforePublish func()
}

// NewCache returns a cache that holds at most size schemas.
func NewCache(size int) *Cache {
	if size < 1 {
		size = DefaultCacheSize
	}
	c := &Cache{}
	entries, err := lru.NewWithEvict(size, func(_ string, e *Entry) { c.dropFront(e) })
	if err != nil {
		// lru.NewWithEvict fails only for a non-positive size, which is excluded above.
		panic(err)
	}
	c.entries = entries
	return c
}

// frontIndex picks the front slot for a schema text from its length and two
// bytes. It reads no more than that, so its cost does not depend on the size.
func frontIndex(text string) int {
	n := len(text)
	if n == 0 {
		return 0
	}
	return (n ^ int(text[n-1])<<2 ^ int(text[n/2])<<4) & (frontSlots - 1)
}

// dropFront marks e as evicted and removes it from the front slots.
func (c *Cache) dropFront(e *Entry) {
	e.evicted.Store(true)
	for i := range c.front {
		c.front[i].CompareAndSwap(e, nil)
	}
}

// publish stores e in the slot unless the LRU has dropped it. The eviction
// sets the flag before it clears the slots. Either this check sees the flag
// and clears the slot, or the eviction runs after the store and clears it.
func (c *Cache) publish(slot *atomic.Pointer[Entry], e *Entry) {
	if c.beforePublish != nil {
		c.beforePublish()
	}
	slot.Store(e)
	if e.evicted.Load() {
		slot.CompareAndSwap(e, nil)
	}
}

// Get returns the parsed schema for the given text, parsing it on first use.
// Failures are not cached, except an import outside the supported set.
func (c *Cache) Get(schemaDefinition string) (*Entry, error) {
	e, err := c.GetIndex(schemaDefinition)
	if err != nil {
		return nil, err
	}
	if e.linkErr != nil {
		return nil, e.linkErr
	}
	return e, nil
}

// GetIndex is Get for callers that need only the message index. It also
// returns an entry for text that imports a file outside the supported set.
// The Java encoder writes such records, because it indexes the compiled
// descriptor and never links the text. File is nil on such an entry.
func (c *Cache) GetIndex(schemaDefinition string) (*Entry, error) {
	slot := &c.front[frontIndex(schemaDefinition)]
	if e := slot.Load(); e != nil && e.text == schemaDefinition {
		if rand.Uint32()&frontRefreshMask == 0 { //nolint:gosec // sampling, not a security use
			c.entries.Get(schemaDefinition)
		}
		return e, nil
	}
	if e, ok := c.entries.Get(schemaDefinition); ok {
		c.publish(slot, e)
		return e, nil
	}
	var e *Entry
	file, err := Parse(schemaDefinition)
	switch {
	case err == nil:
		e = newEntry(schemaDefinition, file)
	case errors.Is(err, ErrUnsupportedImport):
		unlinked, uerr := parseUnlinked(schemaDefinition)
		if uerr != nil {
			return nil, err
		}
		e = newIndexEntry(schemaDefinition, unlinked, err)
	default:
		return nil, err
	}
	if prev, ok, _ := c.entries.PeekOrAdd(schemaDefinition, e); ok {
		e = prev
	}
	c.publish(slot, e)
	return e, nil
}

// AddIndex caches the message index of text, taken from the compiled file it
// was printed from, as the Java encoder takes it. When the text parses to the
// same messages, the entry also serves Get. Otherwise Get returns the error.
func (c *Cache) AddIndex(text string, file *descriptorpb.FileDescriptorProto) {
	if e := c.front[frontIndex(text)].Load(); e != nil && e.text == text {
		return
	}
	if _, ok := c.entries.Get(text); ok {
		return
	}
	e := newIndexEntry(text, file, nil)
	parsed, err := Parse(text)
	if err == nil {
		if p := newEntry(text, parsed); slices.Equal(p.Names(), e.names) {
			e = p
		} else {
			err = fmt.Errorf("parse .proto text: messages %v differ from the compiled file's %v", p.Names(), e.names)
		}
	}
	e.linkErr = err
	c.entries.PeekOrAdd(text, e)
}

// Len returns the number of cached schemas.
func (c *Cache) Len() int { return c.entries.Len() }

var shared = NewCache(DefaultCacheSize)

// Lookup returns the parsed schema for the given text from the shared cache.
func Lookup(schemaDefinition string) (*Entry, error) {
	return shared.Get(schemaDefinition)
}

// LookupIndex returns the message index for the given text from the shared
// cache. See Cache.GetIndex.
func LookupIndex(schemaDefinition string) (*Entry, error) {
	return shared.GetIndex(schemaDefinition)
}

// AddIndex caches the message index of text in the shared cache. See
// Cache.AddIndex.
func AddIndex(text string, file *descriptorpb.FileDescriptorProto) {
	shared.AddIndex(text, file)
}

// explicitMapEntryError is the parser's complaint about a hand-written
// map_entry option.
const explicitMapEntryError = "map_entry option should not be set explicitly"

// parseWithExplicitMapEntries parses text that writes a map field the way the
// Java library does. Java emits a nested entry message with
// `option map_entry = true` and a repeated field of that message. The text
// parser rejects the option. So each option line is dropped, the text is
// parsed, and the option is set again on the entry messages it came from.
func parseWithExplicitMapEntries(schemaDefinition string) (*desc.FileDescriptor, error) {
	stripped, entries := stripMapEntryOptions(schemaDefinition)
	if stripped == schemaDefinition {
		return nil, fmt.Errorf("parse .proto text: %s", explicitMapEntryError)
	}
	parser := protoparse.Parser{
		ImportPaths:      []string{},
		InferImportPaths: true,
		Accessor:         importAccessor(schemaFileName, stripped),
	}
	files, err := parser.ParseFiles(schemaFileName)
	if err != nil {
		return nil, fmt.Errorf("parse .proto text: %w", err)
	}
	if len(files) == 0 {
		return nil, errors.New("parse .proto text: no file produced")
	}

	fdProto := proto.Clone(files[0].AsFileDescriptorProto()).(*descriptorpb.FileDescriptorProto)
	for _, fullName := range entries {
		parent, message := findMessage(fdProto, fullName)
		if message == nil {
			return nil, fmt.Errorf("parse .proto text: map entry message %s not found", fullName)
		}
		if err := checkMapEntry(parent, message, fullName); err != nil {
			return nil, fmt.Errorf("parse .proto text: %s: %w", explicitMapEntryError, err)
		}
		if message.Options == nil {
			message.Options = &descriptorpb.MessageOptions{}
		}
		message.Options.MapEntry = proto.Bool(true)
	}
	return linkWithDependencies(fdProto, files[0].GetDependencies())
}

// stripMapEntryOptions blanks the `option map_entry = true;` and
// `option map_entry = false;` statements that sit directly in a message. It
// returns the full names of the messages that had the true form. A false
// option is the default, so the message stays an ordinary message.
// The text keeps its length and its lines, so parser errors still point at
// the right place. A statement is read from tokens, not from lines, so
// comments, strings and one-line blocks do not change what it finds.
func stripMapEntryOptions(text string) (string, []string) {
	type block struct{ kind, name string }
	var (
		pkg     string
		stack   []block
		entries []string
		stmt    []mapToken
	)
	out := []byte(text)
	for _, tok := range scanMapTokens(text) {
		switch tok.text {
		case "{":
			b := block{kind: "other"}
			if len(stmt) >= 2 {
				switch stmt[0].text {
				case "message", "enum", "oneof", "service", "extend":
					b = block{stmt[0].text, stmt[1].text}
				}
			}
			stack = append(stack, b)
			stmt = stmt[:0]
		case "}":
			if len(stack) > 0 {
				stack = stack[:len(stack)-1]
			}
			stmt = stmt[:0]
		case ";":
			words := make([]string, len(stmt))
			for i, t := range stmt {
				words[i] = t.text
			}
			switch {
			case len(stmt) == 2 && words[0] == "package":
				pkg = words[1]
			case len(words) == 4 && slices.Equal(words[:3], []string{"option", "map_entry", "="}) && (words[3] == "true" || words[3] == "false"):
				if len(stack) > 0 && stack[len(stack)-1].kind == "message" {
					if words[3] == "true" {
						var names []string
						for _, b := range stack {
							if b.kind == "message" {
								names = append(names, b.name)
							}
						}
						if pkg != "" {
							names = append([]string{pkg}, names...)
						}
						entries = append(entries, strings.Join(names, "."))
					}
					for i := stmt[0].start; i <= tok.start; i++ {
						if out[i] != '\n' {
							out[i] = ' '
						}
					}
				}
			}
			stmt = stmt[:0]
		default:
			stmt = append(stmt, tok)
		}
	}
	return string(out), entries
}

// mapToken is a word or a punctuation mark of the schema text, with the
// offset of its first byte.
type mapToken struct {
	text  string
	start int
}

// scanMapTokens splits the text into words, strings and single punctuation
// marks. It skips white space and both comment forms. A string is one token.
func scanMapTokens(text string) []mapToken {
	var tokens []mapToken
	for i := 0; i < len(text); {
		c := text[i]
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			i++
		case strings.HasPrefix(text[i:], "//"):
			for i < len(text) && text[i] != '\n' {
				i++
			}
		case strings.HasPrefix(text[i:], "/*"):
			end := strings.Index(text[i+2:], "*/")
			if end < 0 {
				return tokens
			}
			i += end + 4
		case c == '"' || c == '\'':
			start := i
			for i++; i < len(text) && text[i] != c; i++ {
				if text[i] == '\\' {
					i++
				}
			}
			i = min(i+1, len(text))
			tokens = append(tokens, mapToken{text[start:i], start})
		case c == '_' || c == '.' || c >= '0' && c <= '9' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z':
			start := i
			for i < len(text) && (text[i] == '_' || text[i] == '.' || text[i] >= '0' && text[i] <= '9' ||
				text[i] >= 'a' && text[i] <= 'z' || text[i] >= 'A' && text[i] <= 'Z') {
				i++
			}
			tokens = append(tokens, mapToken{text[start:i], start})
		default:
			tokens = append(tokens, mapToken{text[i : i+1], i})
			i++
		}
	}
	return tokens
}

// checkMapEntry reports why message cannot be the entry of a map field. An
// entry is nested in the message that holds the map. It has exactly a singular
// key = 1 of an integral, bool or string type and a singular value = 2. A
// repeated message field of the parent must name it.
func checkMapEntry(parent, message *descriptorpb.DescriptorProto, fullName string) error {
	if parent == nil {
		return fmt.Errorf("%s is not nested in a message", fullName)
	}
	fields := message.GetField()
	if len(fields) != 2 ||
		fields[0].GetName() != "key" || fields[0].GetNumber() != 1 ||
		fields[1].GetName() != "value" || fields[1].GetNumber() != 2 {
		return fmt.Errorf("%s is not a key and value pair", fullName)
	}
	if len(message.GetNestedType()) > 0 || len(message.GetEnumType()) > 0 || len(message.GetOneofDecl()) > 0 {
		return fmt.Errorf("%s has members besides key and value", fullName)
	}
	key, value := fields[0], fields[1]
	if key.GetLabel() != descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL || !legalMapKeyType(key.GetType()) {
		return fmt.Errorf("%s has a key that cannot be a map key", fullName)
	}
	if value.GetLabel() != descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL ||
		value.GetType() == descriptorpb.FieldDescriptorProto_TYPE_GROUP {
		return fmt.Errorf("%s has a value that cannot be a map value", fullName)
	}
	for _, field := range parent.GetField() {
		if field.GetLabel() == descriptorpb.FieldDescriptorProto_LABEL_REPEATED &&
			field.GetType() == descriptorpb.FieldDescriptorProto_TYPE_MESSAGE &&
			field.GetTypeName() == "."+fullName {
			return nil
		}
	}
	return fmt.Errorf("no repeated field of %s uses %s", parent.GetName(), fullName)
}

// legalMapKeyType reports whether a map may use the type as its key.
func legalMapKeyType(t descriptorpb.FieldDescriptorProto_Type) bool {
	switch t {
	case descriptorpb.FieldDescriptorProto_TYPE_DOUBLE,
		descriptorpb.FieldDescriptorProto_TYPE_FLOAT,
		descriptorpb.FieldDescriptorProto_TYPE_BYTES,
		descriptorpb.FieldDescriptorProto_TYPE_MESSAGE,
		descriptorpb.FieldDescriptorProto_TYPE_GROUP,
		descriptorpb.FieldDescriptorProto_TYPE_ENUM:
		return false
	}
	return true
}

// findMessage returns the message with the given full name and the message it
// is nested in. Both are nil when the name is not in the file. The parent is
// nil for a top-level message.
func findMessage(file *descriptorpb.FileDescriptorProto, fullName string) (parent, message *descriptorpb.DescriptorProto) {
	prefix := file.GetPackage()
	if prefix != "" {
		prefix += "."
	}
	var walk func(prefix string, parent *descriptorpb.DescriptorProto, messages []*descriptorpb.DescriptorProto) (*descriptorpb.DescriptorProto, *descriptorpb.DescriptorProto)
	walk = func(prefix string, parent *descriptorpb.DescriptorProto, messages []*descriptorpb.DescriptorProto) (*descriptorpb.DescriptorProto, *descriptorpb.DescriptorProto) {
		for _, m := range messages {
			name := prefix + m.GetName()
			if name == fullName {
				return parent, m
			}
			if p, found := walk(name+".", m, m.GetNestedType()); found != nil {
				return p, found
			}
		}
		return nil, nil
	}
	return walk(prefix, nil, file.GetMessageType())
}
