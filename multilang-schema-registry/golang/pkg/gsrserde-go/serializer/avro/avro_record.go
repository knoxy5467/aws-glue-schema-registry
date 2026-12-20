// Copyright 2020 Amazon.com, Inc. or its affiliates.
// Licensed under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package avro

import "fmt"

// AvroRecord holds an Avro schema text and a Go value. Read them with Schema
// and Data. A closure holds both, because fmt prints a func as an address under
// every verb. A string or pointer field would leak.
type AvroRecord struct {
	read func() (schema string, data interface{})
}

// NewAvroRecord creates a new AvroRecord with the given schema and data
func NewAvroRecord(schema string, data interface{}) *AvroRecord {
	return &AvroRecord{read: func() (string, interface{}) { return schema, data }}
}

// Schema returns the Avro schema JSON text. A nil or zero record returns "".
func (r *AvroRecord) Schema() string {
	if r == nil || r.read == nil {
		return ""
	}
	schema, _ := r.read()
	return schema
}

// Data returns the Go value that is encoded or was decoded. A nil or zero
// record returns nil.
func (r *AvroRecord) Data() interface{} {
	if r == nil || r.read == nil {
		return nil
	}
	_, data := r.read()
	return data
}

// String describes the record without its schema or data, so that logging a
// record does not write customer values to a log. It reports the schema length
// and the Go type of the data.
func (r *AvroRecord) String() string {
	if r == nil {
		return "AvroRecord(nil)"
	}
	return fmt.Sprintf("AvroRecord{schemaLength: %d, dataType: %T}", len(r.Schema()), r.Data())
}

// Format writes the String form for every verb, %#v included. It covers a
// record held directly, through a pointer, or in a slice, a map or a struct
// field. None of them prints the schema or the data.
func (r AvroRecord) Format(f fmt.State, _ rune) {
	fmt.Fprint(f, (&r).String())
}
