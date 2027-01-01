package cli

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"reflect"
	"strings"
	"text/template"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// Output formats (-f/--format). Empty is the human layout; "json" is JSON;
// anything else is a Go template, run once per item for lists, with the
// same field names as the JSON (e.g. -f '{{.jobId}} {{.state}}').
const formatJSON = "json"

// machine says output is for programs: no live redrawing, no progress lines.
func (a *app) machine() bool { return a.format != "" }

// emit prints v in the chosen format; human prints the human layout. A
// slice is a list: a JSON array, or one template line per item.
func (a *app) emit(w io.Writer, v any, human func() error) error {
	switch a.format {
	case "":
		return human()
	case formatJSON:
		data, err := plain(v)
		if err != nil {
			return err
		}
		b, err := json.MarshalIndent(data, "", "  ")
		if err != nil {
			return err
		}
		_, err = fmt.Fprintln(w, string(b))
		return err
	}
	tmpl, err := a.template()
	if err != nil {
		return err
	}
	data, err := plain(v)
	if err != nil {
		return err
	}
	items := []any{data}
	if list, ok := data.([]any); ok {
		items = list
	}
	for _, item := range items {
		var buf bytes.Buffer
		if err := tmpl.Execute(&buf, item); err != nil {
			return errorf("--format: %v", err)
		}
		if !bytes.HasSuffix(buf.Bytes(), []byte("\n")) {
			buf.WriteByte('\n')
		}
		if _, err := w.Write(buf.Bytes()); err != nil {
			return err
		}
	}
	return nil
}

// line formats one item of a stream: compact JSON (one object per line,
// for jq and friends) or the template. The human layout is the caller's.
func (a *app) line(v any) (string, error) {
	data, err := plain(v)
	if err != nil {
		return "", err
	}
	if a.format == formatJSON {
		b, err := json.Marshal(data)
		return string(b), err
	}
	tmpl, err := a.template()
	if err != nil {
		return "", err
	}
	var buf bytes.Buffer
	if err := tmpl.Execute(&buf, data); err != nil {
		return "", errorf("--format: %v", err)
	}
	return strings.TrimSuffix(buf.String(), "\n"), nil
}

func (a *app) template() (*template.Template, error) {
	tmpl, err := template.New("format").Funcs(template.FuncMap{
		"json": func(x any) (string, error) {
			b, err := json.Marshal(x)
			return string(b), err
		},
		"join": strings.Join,
	}).Parse(a.format)
	if err != nil {
		return nil, errorf("--format: %v", err)
	}
	return tmpl, nil
}

// plain turns v into maps, slices and scalars with JSON's field names.
// Protobuf messages use protojson (enum names, camelCase fields), so JSON
// and templates see the same names.
func plain(v any) (any, error) {
	if m, ok := v.(proto.Message); ok {
		b, err := protojson.MarshalOptions{EmitUnpopulated: true}.Marshal(m)
		if err != nil {
			return nil, err
		}
		var out any
		return out, json.Unmarshal(b, &out)
	}
	rv := reflect.ValueOf(v)
	if rv.Kind() == reflect.Slice && rv.Type().Elem().Kind() != reflect.Uint8 {
		out := make([]any, rv.Len())
		for i := range out {
			var err error
			if out[i], err = plain(rv.Index(i).Interface()); err != nil {
				return nil, err
			}
		}
		return out, nil
	}
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	var out any
	return out, json.Unmarshal(b, &out)
}
