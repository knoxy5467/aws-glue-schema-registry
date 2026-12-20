package gsrserde

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const assumedAccessKey = "ASIAIOSFODNN7ASSUME"

const assumeRoleResponse = `<AssumeRoleResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">
<AssumeRoleResult>
<Credentials><AccessKeyId>` + assumedAccessKey + `</AccessKeyId><SecretAccessKey>assumed-secret</SecretAccessKey>
<SessionToken>assumed-token</SessionToken><Expiration>2099-01-01T00:00:00Z</Expiration></Credentials>
<AssumedRoleUser><AssumedRoleId>AROAEXAMPLE:session-1</AssumedRoleId>
<Arn>arn:aws:sts::123456789012:assumed-role/go-test/session-1</Arn></AssumedRoleUser>
</AssumeRoleResult>
<ResponseMetadata><RequestId>request-1</RequestId></ResponseMetadata>
</AssumeRoleResponse>`

// stsRecorder is a fake STS endpoint. It keeps the AssumeRole form and the
// Authorization header of each call.
type stsRecorder struct {
	mu    sync.Mutex
	forms []url.Values
	auth  []string
}

func (s *stsRecorder) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	form, _ := url.ParseQuery(string(body))
	s.mu.Lock()
	s.forms = append(s.forms, form)
	s.auth = append(s.auth, r.Header.Get("Authorization"))
	s.mu.Unlock()
	w.Header().Set("Content-Type", "text/xml")
	_, _ = w.Write([]byte(assumeRoleResponse))
}

// The assume-role settings must change the credentials that the Glue client
// signs with. The environment holds other credentials, so a role that is not
// applied shows up as the wrong access key.
func TestConfig_AssumeRoleArn_GlueCallsUseRoleCredentials(t *testing.T) {
	useTestRegion(t)
	sts := &stsRecorder{}
	stsServer := httptest.NewServer(sts)
	defer stsServer.Close()
	t.Setenv("AWS_ENDPOINT_URL_STS", stsServer.URL)

	glueCalls := &glueRecorder{}
	glueServer := httptest.NewServer(glueCalls)
	defer glueServer.Close()

	cfg, err := LoadConfigFromMap(map[string]string{
		ConfigKeyAssumeRoleArn:         "arn:aws:iam::123456789012:role/go-test",
		ConfigKeyAssumeRoleSessionName: "session-1",
		ConfigKeyEndpoint:              glueServer.URL,
	})
	require.NoError(t, err)

	creds, err := cfg.AWSConfig.Credentials.Retrieve(context.Background())
	require.NoError(t, err)
	assert.Equal(t, assumedAccessKey, creds.AccessKeyID)
	assert.Equal(t, "assumed-token", creds.SessionToken)

	sts.mu.Lock()
	require.Len(t, sts.forms, 1)
	assert.Equal(t, "AssumeRole", sts.forms[0].Get("Action"))
	assert.Equal(t, "arn:aws:iam::123456789012:role/go-test", sts.forms[0].Get("RoleArn"))
	assert.Equal(t, "session-1", sts.forms[0].Get("RoleSessionName"))
	assert.Contains(t, sts.auth[0], "Credential=AKIDEXAMPLE/", "the role is assumed with the base credentials")
	sts.mu.Unlock()

	_ = callGetSchemaVersion(glue.NewFromConfig(cfg.AWSConfig))
	headers := glueCalls.headers()
	require.NotEmpty(t, headers)
	assert.Contains(t, headers[0], "Credential="+assumedAccessKey+"/")
}

// startSTS starts a fake STS endpoint and points the SDK at it.
func startSTS(t *testing.T) *stsRecorder {
	t.Helper()
	sts := &stsRecorder{}
	srv := httptest.NewServer(sts)
	t.Cleanup(srv.Close)
	t.Setenv("AWS_ENDPOINT_URL_STS", srv.URL)
	return sts
}

const testRoleArn = "arn:aws:iam::123456789012:role/go-test"

// The role and the session name give four cells. With a role the session name
// is the given one, or the default, and STS is called once with it. Without a
// role the name keeps the raw value, STS is never called, and the environment
// credentials stay.
func TestConfig_AssumeRoleSettings(t *testing.T) {
	for _, role := range []string{"absent", "set"} {
		for _, session := range []string{"absent", "session-1"} {
			t.Run("assumeRoleArn="+role+"/assumeRoleSessionName="+session, func(t *testing.T) {
				useTestRegion(t)
				sts := startSTS(t)
				in := map[string]string{}
				wantSession := ""
				if session != "absent" {
					in[ConfigKeyAssumeRoleSessionName], wantSession = session, session
				}
				if role == "set" {
					in[ConfigKeyAssumeRoleArn] = testRoleArn
					if wantSession == "" {
						wantSession = "aws-glue-schema-registry-go"
					}
				}
				cfg, err := LoadConfigFromMap(in)
				require.NoError(t, err)
				creds, err := cfg.AWSConfig.Credentials.Retrieve(context.Background())
				require.NoError(t, err)

				assert.Equal(t, wantSession, cfg.AssumeRoleSessionName)
				sts.mu.Lock()
				defer sts.mu.Unlock()
				if role == "absent" {
					assert.Equal(t, "AKIDEXAMPLE", creds.AccessKeyID)
					assert.Empty(t, sts.forms)
					return
				}
				assert.Equal(t, assumedAccessKey, creds.AccessKeyID)
				require.Len(t, sts.forms, 1)
				assert.Equal(t, testRoleArn, sts.forms[0].Get("RoleArn"))
				assert.Equal(t, wantSession, sts.forms[0].Get("RoleSessionName"))
			})
		}
	}
}
