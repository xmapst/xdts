package config

import (
	"errors"
	"fmt"
	"math"
	"reflect"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
)

// bootstrapFields validates the resource type and translates spec before
// defaults are applied.
func (c *Config) bootstrapFields(document map[string]any) (map[string]any, *metav1.KindMeta, error) {
	var typeMeta *metav1.KindMeta
	for key := range document {
		if key != "apiVersion" && key != "kind" && key != "spec" {
			return nil, typeMeta, fmt.Errorf("unknown versioned bootstrap field %q", key)
		}
	}
	version, ok := document["apiVersion"].(string)
	if !ok || version != corev1alpha1.APIVersion {
		return nil, typeMeta, errors.New("unsupported bootstrap apiVersion")
	}
	kind, ok := document["kind"].(string)
	if !ok || kind != corev1alpha1.KindManagerConfiguration && kind != corev1alpha1.KindNodeConfiguration {
		return nil, typeMeta, errors.New("unsupported bootstrap kind")
	}
	spec, ok := document["spec"].(map[string]any)
	if !ok {
		return nil, typeMeta, errors.New("bootstrap spec must be an object")
	}
	schema := (&corev1alpha1.ManagerConfigurationSpec{}).ProtoReflect().Descriptor()
	if kind == corev1alpha1.KindNodeConfiguration {
		schema = (&corev1alpha1.NodeConfigurationSpec{}).ProtoReflect().Descriptor()
	}
	fields, err := c.translateBootstrapSpec(spec, schema, "spec")
	if err != nil {
		return nil, typeMeta, err
	}
	return fields, &metav1.KindMeta{ApiVersion: version, Kind: kind}, nil
}

func (c *Config) translateBootstrapSpec(document map[string]any, schema protoreflect.MessageDescriptor, path string) (map[string]any, error) {
	fields := schema.Fields()
	result := make(map[string]any, len(document))
	for key, value := range document {
		field := fields.ByJSONName(key)
		if field == nil {
			return nil, fmt.Errorf("unknown bootstrap field %q", path+"."+key)
		}
		valid := false
		switch field.Kind() {
		case protoreflect.MessageKind:
			child, ok := value.(map[string]any)
			if !ok {
				return nil, fmt.Errorf("%s must be an object", path+"."+key)
			}
			var err error
			value, err = c.translateBootstrapSpec(child, field.Message(), path+"."+key)
			if err != nil {
				return nil, err
			}
			valid = true
		case protoreflect.StringKind:
			if field.IsList() {
				list := reflect.ValueOf(value)
				valid = list.Kind() == reflect.Slice
				if valid {
					for i := range list.Len() {
						if _, ok := list.Index(i).Interface().(string); !ok {
							valid = false
							break
						}
					}
				}
				if !valid {
					return nil, fmt.Errorf("%s must be a list of strings", path+"."+key)
				}
			} else {
				_, valid = value.(string)
			}
		case protoreflect.BoolKind:
			_, valid = value.(bool)
		case protoreflect.Int64Kind:
			number := reflect.ValueOf(value)
			if number.IsValid() {
				switch number.Kind() {
				case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
					valid = number.Int() >= math.MinInt && number.Int() <= math.MaxInt
				case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
					valid = number.Uint() <= math.MaxInt
				case reflect.Float64:
					f := number.Float()
					valid = !math.IsInf(f, 0) && !math.IsNaN(f) && math.Trunc(f) == f && f >= math.MinInt && f < math.MaxInt
				default:
				}
			}
		default:
		}
		if !valid {
			return nil, fmt.Errorf("%s must be a %s", path+"."+key, field.Kind())
		}
		configKey, ok := proto.GetExtension(field.Options(), corev1alpha1.E_ConfigKey).(string)
		if !ok || configKey == "" {
			return nil, fmt.Errorf("unknown bootstrap field %q", path+"."+key)
		}
		result[configKey] = value
	}
	return result, nil
}
