package protoschema

import (
	"embed"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"

	"github.com/jhump/protoreflect/desc"
	"github.com/jhump/protoreflect/desc/protoparse"
	"google.golang.org/protobuf/types/descriptorpb"
)

//lint:file-ignore SA1019 Proto text parsing uses jhump.

//go:embed deps
var depsFS embed.FS

// supportedImportsHint names the imports a schema can use. It ends the error
// for an import that cannot be resolved.
const supportedImportsHint = "supported imports are the protobuf well-known types, google/type/*.proto, " +
	"additionalTypes/decimal.proto, metadata/metadata.proto and wire/extensions.proto"

// ErrUnsupportedImport matches the error for a schema that imports a file
// outside the supported set.
var ErrUnsupportedImport = errors.New("import outside the supported set")

// importError keeps the message of err and also matches ErrUnsupportedImport.
type importError struct{ err error }

func (e *importError) Error() string        { return e.err.Error() }
func (e *importError) Unwrap() error        { return e.err }
func (e *importError) Is(target error) bool { return target == ErrUnsupportedImport }

// descriptorFileName is a file Java does not link, so its types are undefined.
const descriptorFileName = "google/protobuf/descriptor.proto"

// rejectDescriptorTypes returns an error that matches ErrUnsupportedImport
// when a field, extensions included, has a type from descriptor.proto. Java
// cannot link such a schema either. Extending an options message is fine.
func rejectDescriptorTypes(file *desc.FileDescriptor) error {
	var fields []*desc.FieldDescriptor
	fields = append(fields, file.GetExtensions()...)
	queue := file.GetMessageTypes()
	for len(queue) > 0 {
		m := queue[0]
		queue = append(queue[1:], m.GetNestedMessageTypes()...)
		fields = append(fields, m.GetFields()...)
		fields = append(fields, m.GetNestedExtensions()...)
	}
	for _, f := range fields {
		var typeFile, typeName string
		switch {
		case f.GetMessageType() != nil:
			typeFile, typeName = f.GetMessageType().GetFile().GetName(), f.GetMessageType().GetFullyQualifiedName()
		case f.GetEnumType() != nil:
			typeFile, typeName = f.GetEnumType().GetFile().GetName(), f.GetEnumType().GetFullyQualifiedName()
		}
		if typeFile == descriptorFileName {
			return &importError{fmt.Errorf("field %s: %q is not defined: %s", f.GetFullyQualifiedName(), "."+typeName, supportedImportsHint)}
		}
	}
	return nil
}

// importAccessor serves the schema under the given file name and every
// supported import. Any other file does not exist.
func importAccessor(name, text string) func(string) (io.ReadCloser, error) {
	return func(path string) (io.ReadCloser, error) {
		if path == name {
			return io.NopCloser(strings.NewReader(text)), nil
		}
		if data, err := depsFS.ReadFile("deps/" + path); err == nil {
			return io.NopCloser(strings.NewReader(string(data))), nil
		}
		return nil, os.ErrNotExist
	}
}

var (
	supportedMu    sync.Mutex
	supportedFiles = map[string]*desc.FileDescriptor{}
)

// supportedFile returns the descriptor of a supported import. Descriptors are
// immutable once built, so they are shared between schemas.
func supportedFile(name string) (*desc.FileDescriptor, error) {
	supportedMu.Lock()
	defer supportedMu.Unlock()
	if file, ok := supportedFiles[name]; ok {
		return file, nil
	}
	parser := protoparse.Parser{
		ImportPaths: []string{},
		Accessor:    importAccessor("", ""),
	}
	files, err := parser.ParseFiles(name)
	if err != nil || len(files) != 1 {
		return nil, &importError{fmt.Errorf("import %q cannot be resolved: %s", name, supportedImportsHint)}
	}
	supportedFiles[name] = files[0]
	return files[0], nil
}

// LinkFile builds a file descriptor from a FileDescriptorProto. The imports of
// the file are resolved from the supported set, as the Java library does, and
// the files they import in turn come along. An import outside that set is an
// error that names the import.
func LinkFile(root *descriptorpb.FileDescriptorProto) (*desc.FileDescriptor, error) {
	deps := make([]*desc.FileDescriptor, 0, len(root.GetDependency()))
	for _, name := range root.GetDependency() {
		dep, err := supportedFile(name)
		if err != nil {
			return nil, fmt.Errorf("create file descriptor: %w", err)
		}
		deps = append(deps, dep)
	}
	file, err := linkWithDependencies(root, deps)
	if err != nil {
		return nil, err
	}
	if err := rejectDescriptorTypes(file); err != nil {
		return nil, err
	}
	return file, nil
}

// linkWithDependencies links root against deps and everything deps import. The
// files go in as a set with each file after the files it imports and the root
// last.
func linkWithDependencies(root *descriptorpb.FileDescriptorProto, deps []*desc.FileDescriptor) (*desc.FileDescriptor, error) {
	set := desc.ToFileDescriptorSet(deps...)
	set.File = append(set.File, root)
	file, err := desc.CreateFileDescriptorFromSet(set)
	if err != nil {
		return nil, fmt.Errorf("create file descriptor: %w", err)
	}
	return file, nil
}
