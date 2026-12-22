// Package params parses string-to-string recommender parameter maps into typed
// Go structs using `param` struct tags.
//
// Each exported struct field with a `param` tag is populated from the matching
// key in the map. Untagged fields are ignored, except anonymous (embedded)
// struct fields, which are traversed recursively.
//
// Supported field types (and pointers or slices thereof):
//   - string, bool
//   - int, int8, int16, int32, int64
//   - uint, uint8, uint16, uint32, uint64
//   - float32, float64
//   - time.Duration
//   - resource.Quantity (k8s.io/apimachinery/pkg/api/resource)
//   - any type whose pointer implements encoding.TextUnmarshaler (e.g. big.Rat)
//
// Slice fields parse comma-separated values. Leading and trailing whitespace is
// trimmed from values; missing or whitespace-only values are treated as unset.
//
// Struct tag format:
//
//	`param:"<name>[,<option>...]"`
//
// Supported options:
//   - optional: parameter may be omitted (otherwise required). When omitted,
//     the field keeps its existing value unless a default is configured.
//   - default=<val>: value to use when the parameter is omitted (implies
//     optional).
//   - allowpercent: on float fields, also accept percentage strings such as
//     "20%" (parsed as 0.2).
//   - min=<val>, max=<val>: inclusive lower/upper bounds (ordered types only).
//   - gt=<val>, lt=<val>: exclusive lower/upper bounds (ordered types only).
//   - oneof=<v1|v2|...>: restrict value to one of the listed choices.
package params

import (
	"cmp"
	"encoding"
	"errors"
	"fmt"
	"maps"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/resource"
)

const tagKey = "param"

var (
	durationType        = reflect.TypeFor[time.Duration]()
	quantityType        = reflect.TypeFor[resource.Quantity]()
	textUnmarshalerType = reflect.TypeFor[encoding.TextUnmarshaler]()
)

// Parse fills a pointer to a struct containing typed parameters given a
// user-provided string-to-string map.
//
// It validates the struct definition and all parameter values before modifying
// params, so params is left unchanged if an error is returned. Unknown keys in
// paramsMap are rejected.
func Parse(params any, paramsMap map[string]string) error {
	if params == nil {
		return errors.New("params must be a non-nil pointer to a struct")
	}
	rv := reflect.ValueOf(params)
	if rv.Kind() != reflect.Pointer || rv.IsNil() || rv.Elem().Kind() != reflect.Struct {
		return errors.New("params must be a non-nil pointer to a struct")
	}

	structVal := rv.Elem()
	specs, err := collectFields(structVal)
	if err != nil {
		return err
	}

	known := make(map[string]bool, len(specs))
	for _, spec := range specs {
		known[spec.name] = true
	}
	for _, key := range slices.Sorted(maps.Keys(paramsMap)) {
		if !known[key] {
			return fmt.Errorf("unknown parameter %q", key)
		}
	}

	type assignment struct {
		target reflect.Value
		value  reflect.Value
	}
	assignments := make([]assignment, 0, len(specs))

	for _, spec := range specs {
		raw, exists := paramsMap[spec.name]
		raw = strings.TrimSpace(raw)
		if !exists || raw == "" {
			if spec.hasDefault {
				assignments = append(assignments, assignment{target: spec.fieldVal, value: spec.defaultVal})
				continue
			}
			if spec.optional {
				continue
			}
			return fmt.Errorf("missing required parameter %q", spec.name)
		}

		val, err := spec.parseAndValidate(raw)
		if err != nil {
			return err
		}
		assignments = append(assignments, assignment{target: spec.fieldVal, value: val})
	}

	for _, a := range assignments {
		a.target.Set(a.value)
	}
	return nil
}

type fieldSpec struct {
	fieldName    string
	fieldVal     reflect.Value
	fieldType    reflect.Type
	isPtr        bool
	isSlice      bool
	elemType     reflect.Type
	codec        typeCodec
	name         string
	optional     bool
	allowPercent bool
	hasDefault   bool
	defaultVal   reflect.Value
	lower        *boundSpec
	upper        *boundSpec
	oneOf        []allowedValue
	oneOfRaw     []string
}

type boundSpec struct {
	raw       string
	val       any
	exclusive bool
}

type allowedValue struct {
	raw string
	val any
}

type typeCodec struct {
	ordered bool
	isFloat bool
	parse   func(raw string, allowPercent bool) (any, error)
	compare func(a, b any) int
	equal   func(a, b any) bool
}

func collectFields(structVal reflect.Value) ([]*fieldSpec, error) {
	seen := make(map[string]string)
	var specs []*fieldSpec
	if err := walkStruct(structVal, seen, &specs); err != nil {
		return nil, err
	}
	return specs, nil
}

func walkStruct(structVal reflect.Value, seen map[string]string, out *[]*fieldSpec) error {
	t := structVal.Type()
	for i := range t.NumField() {
		sf := t.Field(i)
		fv := structVal.Field(i)

		tag, hasTag := sf.Tag.Lookup(tagKey)
		if !hasTag {
			if sf.Anonymous && sf.Type.Kind() == reflect.Struct {
				if err := walkStruct(fv, seen, out); err != nil {
					return err
				}
			}
			continue
		}
		if !sf.IsExported() {
			return fmt.Errorf("invalid struct tag on field %s: field must be exported", sf.Name)
		}

		spec, err := buildFieldSpec(sf, fv, tag)
		if err != nil {
			return err
		}
		if prevField, dup := seen[spec.name]; dup {
			return fmt.Errorf("invalid struct tag on field %s: duplicate parameter name %q (already used by %s)", sf.Name, spec.name, prevField)
		}
		seen[spec.name] = sf.Name
		*out = append(*out, spec)
	}
	return nil
}

func buildFieldSpec(sf reflect.StructField, fv reflect.Value, tag string) (*fieldSpec, error) {
	parts := strings.Split(tag, ",")
	name := parts[0]
	if name == "" || strings.ContainsAny(name, " \t\n\r") {
		return nil, fmt.Errorf("invalid struct tag on field %s: invalid parameter name %q", sf.Name, parts[0])
	}

	spec := &fieldSpec{
		fieldName: sf.Name,
		fieldVal:  fv,
		fieldType: sf.Type,
		name:      name,
	}

	baseType := sf.Type
	if baseType.Kind() == reflect.Pointer {
		spec.isPtr = true
		baseType = baseType.Elem()
	}
	if baseType.Kind() == reflect.Slice {
		spec.isSlice = true
		baseType = baseType.Elem()
	}
	spec.elemType = baseType

	codec, err := codecFor(baseType)
	if err != nil {
		return nil, fmt.Errorf("invalid struct tag on field %s: %w", sf.Name, err)
	}
	spec.codec = codec

	var defaultRaw string
	var hasDefault bool
	var minRaw, maxRaw, gtRaw, ltRaw string
	var hasMin, hasMax, hasGt, hasLt bool
	var oneOfRaw string
	var hasOneOf bool
	seenOpts := make(map[string]bool)

	for _, opt := range parts[1:] {
		if opt == "" {
			return nil, fmt.Errorf("invalid struct tag on field %s: empty tag option", sf.Name)
		}
		key, val, hasEq := strings.Cut(opt, "=")
		if seenOpts[key] {
			return nil, fmt.Errorf("invalid struct tag on field %s: duplicate option %q", sf.Name, key)
		}
		seenOpts[key] = true

		switch key {
		case "optional":
			if hasEq {
				return nil, fmt.Errorf("invalid struct tag on field %s: option %q does not take a value", sf.Name, key)
			}
			spec.optional = true
		case "allowpercent":
			if hasEq {
				return nil, fmt.Errorf("invalid struct tag on field %s: option %q does not take a value", sf.Name, key)
			}
			if !codec.isFloat {
				return nil, fmt.Errorf("invalid struct tag on field %s: option %q is only supported on float fields", sf.Name, key)
			}
			spec.allowPercent = true
		case "default":
			if !hasEq || val == "" {
				return nil, fmt.Errorf("invalid struct tag on field %s: option %q requires a value", sf.Name, key)
			}
			hasDefault = true
			defaultRaw = val
			spec.optional = true
		case "min":
			if !hasEq || val == "" {
				return nil, fmt.Errorf("invalid struct tag on field %s: option %q requires a value", sf.Name, key)
			}
			hasMin = true
			minRaw = val
		case "max":
			if !hasEq || val == "" {
				return nil, fmt.Errorf("invalid struct tag on field %s: option %q requires a value", sf.Name, key)
			}
			hasMax = true
			maxRaw = val
		case "gt":
			if !hasEq || val == "" {
				return nil, fmt.Errorf("invalid struct tag on field %s: option %q requires a value", sf.Name, key)
			}
			hasGt = true
			gtRaw = val
		case "lt":
			if !hasEq || val == "" {
				return nil, fmt.Errorf("invalid struct tag on field %s: option %q requires a value", sf.Name, key)
			}
			hasLt = true
			ltRaw = val
		case "oneof":
			if !hasEq || val == "" {
				return nil, fmt.Errorf("invalid struct tag on field %s: option %q requires a value", sf.Name, key)
			}
			hasOneOf = true
			oneOfRaw = val
		default:
			return nil, fmt.Errorf("invalid struct tag on field %s: unknown option %q", sf.Name, key)
		}
	}

	if hasMin && hasGt {
		return nil, fmt.Errorf("invalid struct tag on field %s: cannot specify both \"min\" and \"gt\"", sf.Name)
	}
	if hasMax && hasLt {
		return nil, fmt.Errorf("invalid struct tag on field %s: cannot specify both \"max\" and \"lt\"", sf.Name)
	}
	if (hasMin || hasMax || hasGt || hasLt) && !codec.ordered {
		return nil, fmt.Errorf("invalid struct tag on field %s: bounds are not supported on type %s", sf.Name, baseType)
	}

	if hasMin {
		v, err := codec.parse(minRaw, spec.allowPercent)
		if err != nil {
			return nil, fmt.Errorf("invalid struct tag on field %s: invalid min %q: %w", sf.Name, minRaw, err)
		}
		spec.lower = &boundSpec{raw: minRaw, val: v, exclusive: false}
	}
	if hasGt {
		v, err := codec.parse(gtRaw, spec.allowPercent)
		if err != nil {
			return nil, fmt.Errorf("invalid struct tag on field %s: invalid gt %q: %w", sf.Name, gtRaw, err)
		}
		spec.lower = &boundSpec{raw: gtRaw, val: v, exclusive: true}
	}
	if hasMax {
		v, err := codec.parse(maxRaw, spec.allowPercent)
		if err != nil {
			return nil, fmt.Errorf("invalid struct tag on field %s: invalid max %q: %w", sf.Name, maxRaw, err)
		}
		spec.upper = &boundSpec{raw: maxRaw, val: v, exclusive: false}
	}
	if hasLt {
		v, err := codec.parse(ltRaw, spec.allowPercent)
		if err != nil {
			return nil, fmt.Errorf("invalid struct tag on field %s: invalid lt %q: %w", sf.Name, ltRaw, err)
		}
		spec.upper = &boundSpec{raw: ltRaw, val: v, exclusive: true}
	}

	if spec.lower != nil && spec.upper != nil {
		c := codec.compare(spec.lower.val, spec.upper.val)
		if c > 0 || (c == 0 && (spec.lower.exclusive || spec.upper.exclusive)) {
			return nil, fmt.Errorf("invalid struct tag on field %s: lower bound %q conflicts with upper bound %q", sf.Name, spec.lower.raw, spec.upper.raw)
		}
	}

	if hasOneOf {
		if codec.equal == nil {
			return nil, fmt.Errorf("invalid struct tag on field %s: oneof is not supported on type %s", sf.Name, baseType)
		}
		choices := strings.Split(oneOfRaw, "|")
		spec.oneOf = make([]allowedValue, 0, len(choices))
		spec.oneOfRaw = make([]string, 0, len(choices))
		for _, choice := range choices {
			if choice == "" {
				return nil, fmt.Errorf("invalid struct tag on field %s: empty choice in oneof %q", sf.Name, oneOfRaw)
			}
			v, err := codec.parse(choice, spec.allowPercent)
			if err != nil {
				return nil, fmt.Errorf("invalid struct tag on field %s: invalid oneof choice %q: %w", sf.Name, choice, err)
			}
			spec.oneOf = append(spec.oneOf, allowedValue{raw: choice, val: v})
			spec.oneOfRaw = append(spec.oneOfRaw, choice)
		}
	}

	if hasDefault {
		v, err := spec.parseAndValidate(defaultRaw)
		if err != nil {
			return nil, fmt.Errorf("invalid struct tag on field %s: invalid default %q: %w", sf.Name, defaultRaw, err)
		}
		spec.hasDefault = true
		spec.defaultVal = v
	}

	return spec, nil
}

func (s *fieldSpec) parseAndValidate(raw string) (reflect.Value, error) {
	if s.isSlice {
		parts := strings.Split(raw, ",")
		sliceVal := reflect.MakeSlice(reflect.SliceOf(s.elemType), len(parts), len(parts))
		for i, part := range parts {
			item := strings.TrimSpace(part)
			if item == "" {
				return reflect.Value{}, fmt.Errorf("invalid parameter %q: empty item in list %q", s.name, raw)
			}
			elem, err := s.parseSingle(item)
			if err != nil {
				return reflect.Value{}, err
			}
			sliceVal.Index(i).Set(elem)
		}
		return s.wrapIfPtr(sliceVal), nil
	}

	elem, err := s.parseSingle(raw)
	if err != nil {
		return reflect.Value{}, err
	}
	return s.wrapIfPtr(elem), nil
}

func (s *fieldSpec) wrapIfPtr(val reflect.Value) reflect.Value {
	if !s.isPtr {
		return val
	}
	ptr := reflect.New(val.Type())
	ptr.Elem().Set(val)
	return ptr
}

func (s *fieldSpec) parseSingle(raw string) (reflect.Value, error) {
	parsed, err := s.codec.parse(raw, s.allowPercent)
	if err != nil {
		return reflect.Value{}, fmt.Errorf("invalid parameter %q: %w", s.name, err)
	}
	if err := s.validateValue(raw, parsed); err != nil {
		return reflect.Value{}, err
	}
	return reflect.ValueOf(parsed).Convert(s.elemType), nil
}

func (s *fieldSpec) validateValue(raw string, val any) error {
	if s.lower != nil {
		c := s.codec.compare(val, s.lower.val)
		if s.lower.exclusive && c <= 0 {
			return fmt.Errorf("parameter %q: must be > %s, got %q", s.name, s.lower.raw, raw)
		}
		if !s.lower.exclusive && c < 0 {
			return fmt.Errorf("parameter %q: must be >= %s, got %q", s.name, s.lower.raw, raw)
		}
	}
	if s.upper != nil {
		c := s.codec.compare(val, s.upper.val)
		if s.upper.exclusive && c >= 0 {
			return fmt.Errorf("parameter %q: must be < %s, got %q", s.name, s.upper.raw, raw)
		}
		if !s.upper.exclusive && c > 0 {
			return fmt.Errorf("parameter %q: must be <= %s, got %q", s.name, s.upper.raw, raw)
		}
	}
	if len(s.oneOf) > 0 {
		matched := false
		for _, allowed := range s.oneOf {
			if s.codec.equal(val, allowed.val) {
				matched = true
				break
			}
		}
		if !matched {
			return fmt.Errorf("parameter %q: must be one of [%s], got %q", s.name, strings.Join(s.oneOfRaw, ", "), raw)
		}
	}
	return nil
}

func codecFor(t reflect.Type) (typeCodec, error) {
	switch t {
	case durationType:
		return typeCodec{
			ordered: true,
			parse: func(raw string, _ bool) (any, error) {
				return time.ParseDuration(raw)
			},
			compare: func(a, b any) int {
				return cmp.Compare(a.(time.Duration), b.(time.Duration))
			},
			equal: func(a, b any) bool {
				return a.(time.Duration) == b.(time.Duration)
			},
		}, nil
	case quantityType:
		return typeCodec{
			ordered: true,
			parse: func(raw string, _ bool) (any, error) {
				return resource.ParseQuantity(raw)
			},
			compare: func(a, b any) int {
				qa, qb := a.(resource.Quantity), b.(resource.Quantity)
				return qa.Cmp(qb)
			},
			equal: func(a, b any) bool {
				qa, qb := a.(resource.Quantity), b.(resource.Quantity)
				return qa.Cmp(qb) == 0
			},
		}, nil
	}

	if reflect.PointerTo(t).Implements(textUnmarshalerType) {
		var eq func(a, b any) bool
		if t.Comparable() {
			eq = func(a, b any) bool { return a == b }
		}
		return typeCodec{
			parse: func(raw string, _ bool) (any, error) {
				ptr := reflect.New(t)
				if err := ptr.Interface().(encoding.TextUnmarshaler).UnmarshalText([]byte(raw)); err != nil {
					return nil, err
				}
				return ptr.Elem().Interface(), nil
			},
			equal: eq,
		}, nil
	}

	switch t.Kind() {
	case reflect.String:
		return typeCodec{
			parse: func(raw string, _ bool) (any, error) {
				return raw, nil
			},
			equal: func(a, b any) bool {
				return a.(string) == b.(string)
			},
		}, nil

	case reflect.Bool:
		return typeCodec{
			parse: func(raw string, _ bool) (any, error) {
				return strconv.ParseBool(raw)
			},
			equal: func(a, b any) bool {
				return a.(bool) == b.(bool)
			},
		}, nil

	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		bits := t.Bits()
		return typeCodec{
			ordered: true,
			parse: func(raw string, _ bool) (any, error) {
				return strconv.ParseInt(raw, 10, bits)
			},
			compare: func(a, b any) int {
				return cmp.Compare(a.(int64), b.(int64))
			},
			equal: func(a, b any) bool {
				return a.(int64) == b.(int64)
			},
		}, nil

	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		bits := t.Bits()
		return typeCodec{
			ordered: true,
			parse: func(raw string, _ bool) (any, error) {
				return strconv.ParseUint(raw, 10, bits)
			},
			compare: func(a, b any) int {
				return cmp.Compare(a.(uint64), b.(uint64))
			},
			equal: func(a, b any) bool {
				return a.(uint64) == b.(uint64)
			},
		}, nil

	case reflect.Float32, reflect.Float64:
		bits := t.Bits()
		return typeCodec{
			ordered: true,
			isFloat: true,
			parse: func(raw string, allowPercent bool) (any, error) {
				return parseFloat(raw, bits, allowPercent)
			},
			compare: func(a, b any) int {
				return cmp.Compare(a.(float64), b.(float64))
			},
			equal: func(a, b any) bool {
				return a.(float64) == b.(float64)
			},
		}, nil

	default:
		return typeCodec{}, fmt.Errorf("unsupported parameter type %s", t)
	}
}

func parseFloat(raw string, bits int, allowPercent bool) (float64, error) {
	isPct := false
	numStr := raw
	if allowPercent && strings.HasSuffix(raw, "%") {
		isPct = true
		numStr = strings.TrimSuffix(raw, "%")
		if numStr == "" || strings.TrimSpace(numStr) != numStr {
			return 0, fmt.Errorf("invalid percentage %q", raw)
		}
	}

	parseBits := bits
	if isPct {
		parseBits = 64
	}
	v, err := strconv.ParseFloat(numStr, parseBits)
	if err != nil {
		return 0, err
	}
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, fmt.Errorf("must be a finite number, got %q", raw)
	}
	if isPct {
		v /= 100
		if bits == 32 {
			f32 := float32(v)
			if math.IsInf(float64(f32), 0) {
				return 0, fmt.Errorf("value %q out of range for float32", raw)
			}
			v = float64(f32)
		}
	}
	return v, nil
}
