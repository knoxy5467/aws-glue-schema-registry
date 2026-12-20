package gsrserde

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The Java library resolves classes by name through these keys. LoadConfigFromMap
// accepts them, including values Java rejects, and changes nothing. The
// className keys are read by common.NewConfiguration, not by core.
func TestLoadConfigFromMap_JavaOnlyClassResolutionKeysIgnored(t *testing.T) {
	useTestRegion(t)
	base := map[string]string{
		ConfigKeyRegion: "us-east-1",
	}
	baseline, err := LoadConfigFromMap(base)
	require.NoError(t, err)

	javaOnly := map[string]map[string]string{
		"enabled with a bare wildcard": {
			"jsonClassNameResolutionEnabled": "true",
			"jsonClassNameAllowlist":         "*",
			"protobufClassNameAllowlist":     "*",
		},
		"disabled with class names": {
			"jsonClassNameResolutionEnabled": "false",
			"jsonClassNameAllowlist":         "com.example.*,com.example.Car",
			"protobufClassNameAllowlist":     "com.example.Message",
		},
		"empty values": {
			"jsonClassNameResolutionEnabled": "",
			"jsonClassNameAllowlist":         "",
			"protobufClassNameAllowlist":     "",
		},
		"not a boolean": {
			"jsonClassNameResolutionEnabled": "maybe",
		},
	}
	for name, extra := range javaOnly {
		t.Run(name, func(t *testing.T) {
			configMap := map[string]string{}
			for k, v := range base {
				configMap[k] = v
			}
			for k, v := range extra {
				configMap[k] = v
			}
			got, err := LoadConfigFromMap(configMap)
			require.NoError(t, err)

			// aws.Config holds function values, so compare the rest.
			want, have := *baseline, *got
			want.AWSConfig, have.AWSConfig = aws.Config{}, aws.Config{}
			assert.Equal(t, want, have)
			assert.Equal(t, baseline.AWSConfig.Region, got.AWSConfig.Region)
		})
	}
}
