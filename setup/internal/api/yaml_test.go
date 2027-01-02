package api

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func parse(t *testing.T, config string) (int, string) {
	t.Helper()
	mux := http.NewServeMux()
	NewServer(nil, nil, nil).RegisterRoutes(mux)
	server := httptest.NewServer(mux)
	defer server.Close()
	res, err := http.Post(server.URL+"/api/parse-yaml", "text/plain", strings.NewReader(config))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	return res.StatusCode, strings.TrimSpace(string(body))
}

func TestParseYAML(t *testing.T) {
	for _, test := range []struct{ name, config, expected string }{
		{"empty", "# only a comment\n", `{}`},
		{"order of the keys", "TCP: 1883\nNodeName: a\nDashboard:\n  Port: 1\n  Enabled: on\n", `{"TCP":1883,"NodeName":"a","Dashboard":{"Port":1,"Enabled":true}}`},
		{"no comment", "Zenoh:\n  Connect:\n    - \"tls/r:7447#root_ca_certificate_file=/ca.pem\" # comment\n  Allow: ['#', \"a,b/#\"]\n  Password: change#me\n",
			`{"Zenoh":{"Connect":["tls/r:7447#root_ca_certificate_file=/ca.pem"],"Allow":["#","a,b/#"],"Password":"change#me"}}`},
		{"nested lists", "ArchiveGroups:\n  - Name: Default\n    TopicFilter: [ \"#\" ]\n  - Name: Other\n", `{"ArchiveGroups":[{"Name":"Default","TopicFilter":["#"]},{"Name":"Other"}]}`},
		{"short form", "Zenoh: { Config: { scouting: { multicast: { enabled: false } } }, Connect: [] }", `{"Zenoh":{"Config":{"scouting":{"multicast":{"enabled":false}}},"Connect":[]}}`},
		{"text stays text", "a: \"on\"\nb: '12'\nc: null\nd: \"\"\n", `{"a":"on","b":"12","c":null,"d":""}`},
		{"leading zeros", "a: 08154711\nb: 0755\nc: -09\nd: 09.5\ne: 0\n", `{"a":"08154711","b":493,"c":"-09","d":9.5,"e":0}`},
		{"repeated keys", "Zenoh: { Mode: peer }\nTCP: 1883\nZenoh:\n  Mode: client\n  User: a\n  User: b\n", `{"TCP":1883,"Zenoh":{"Mode":"client","User":"b"}}`},
		{"references", "a: &x { c: 1, b: 2 }\nd: *x\ne:\n  <<: *x\n", `{"a":{"c":1,"b":2},"d":{"c":1,"b":2},"e":{"b":2,"c":1}}`},
	} {
		if status, body := parse(t, test.config); status != http.StatusOK || body != test.expected {
			t.Errorf("%s: expected %s, got %d %s", test.name, test.expected, status, body)
		}
	}
	for _, config := range []string{"a: [1", "- a\n", "a: &x [*x]\n"} {
		if status, body := parse(t, config); status != http.StatusBadRequest || body == "" {
			t.Errorf("%q: expected an error, got %d %s", config, status, body)
		}
	}
}
