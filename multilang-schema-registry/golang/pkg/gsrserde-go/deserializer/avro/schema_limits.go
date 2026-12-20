package avro

import (
	"fmt"
	"reflect"

	hambaavro "github.com/hamba/avro/v2"
)

// inspectSchema walks a parsed schema. It reports whether the schema declares
// an array and returns ErrZeroWidthArrayItems for an array whose items occupy
// no bytes.
func inspectSchema(schema hambaavro.Schema) (bool, error) {
	w := schemaWalk{visited: map[string]struct{}{}}
	err := w.walk(schema)
	return w.containsArray, err
}

type schemaWalk struct {
	visited       map[string]struct{}
	containsArray bool
}

func (w *schemaWalk) walk(schema hambaavro.Schema) error {
	switch s := schema.(type) {
	case *hambaavro.RecordSchema:
		if _, seen := w.visited[s.FullName()]; seen {
			return nil
		}
		w.visited[s.FullName()] = struct{}{}
		for _, f := range s.Fields() {
			if err := w.walk(f.Type()); err != nil {
				return err
			}
		}
	case *hambaavro.RefSchema:
		return w.walk(s.Schema())
	case *hambaavro.ArraySchema:
		w.containsArray = true
		if zeroWidth(s.Items(), map[string]struct{}{}) {
			return fmt.Errorf("%w: items of type %s", ErrZeroWidthArrayItems, s.Items().String())
		}
		return w.walk(s.Items())
	case *hambaavro.MapSchema:
		return w.walk(s.Values())
	case *hambaavro.UnionSchema:
		for _, t := range s.Types() {
			if err := w.walk(t); err != nil {
				return err
			}
		}
	}
	return nil
}

// zeroWidth reports whether a value of the schema encodes to zero bytes.
// Unions, enums, arrays and maps always carry at least one byte. active holds
// the records on the current path.
func zeroWidth(schema hambaavro.Schema, active map[string]struct{}) bool {
	switch s := schema.(type) {
	case *hambaavro.NullSchema:
		return true
	case *hambaavro.FixedSchema:
		return s.Size() == 0
	case *hambaavro.RefSchema:
		return zeroWidth(s.Schema(), active)
	case *hambaavro.RecordSchema:
		if _, on := active[s.FullName()]; on {
			return false
		}
		active[s.FullName()] = struct{}{}
		defer delete(active, s.FullName())
		for _, f := range s.Fields() {
			if !zeroWidth(f.Type(), active) {
				return false
			}
		}
		return true
	}
	return false
}

// checkArrayLengths returns ErrNegativeArrayLength when the decoded value
// holds a slice of negative length. It follows pointers, interfaces, slices,
// arrays, maps and exported struct fields.
func checkArrayLengths(v reflect.Value) error {
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface:
		if v.IsNil() {
			return nil
		}
		return checkArrayLengths(v.Elem())
	case reflect.Slice:
		n := v.Len()
		if n < 0 {
			return ErrNegativeArrayLength
		}
		if !mayHoldSlice(v.Type().Elem()) {
			return nil
		}
		for i := 0; i < n; i++ {
			if err := checkArrayLengths(v.Index(i)); err != nil {
				return err
			}
		}
	case reflect.Array:
		if !mayHoldSlice(v.Type().Elem()) {
			return nil
		}
		for i := 0; i < v.Len(); i++ {
			if err := checkArrayLengths(v.Index(i)); err != nil {
				return err
			}
		}
	case reflect.Map:
		if !mayHoldSlice(v.Type().Elem()) {
			return nil
		}
		iter := v.MapRange()
		for iter.Next() {
			if err := checkArrayLengths(iter.Value()); err != nil {
				return err
			}
		}
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			if !v.Type().Field(i).IsExported() {
				continue
			}
			if err := checkArrayLengths(v.Field(i)); err != nil {
				return err
			}
		}
	}
	return nil
}

// mayHoldSlice reports whether a value of type t can contain a slice.
func mayHoldSlice(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Bool, reflect.String, reflect.Int, reflect.Int8, reflect.Int16,
		reflect.Int32, reflect.Int64, reflect.Uint, reflect.Uint8, reflect.Uint16,
		reflect.Uint32, reflect.Uint64, reflect.Float32, reflect.Float64:
		return false
	}
	return true
}
