package api

import (
	"encoding/json"
	"io"
	"net/http"
	"regexp"
	"strings"

	"gopkg.in/yaml.v3"
)

// handleParseYAML converts a config.yaml to JSON for the editor.
func (s *Server) handleParseYAML(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	text, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "Invalid request", http.StatusBadRequest)
		return
	}
	config, err := yamlToJSON(text)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(config)
}

func yamlToJSON(text []byte) ([]byte, error) {
	var document yaml.Node
	if err := yaml.Unmarshal(text, &document); err != nil {
		return nil, err
	}
	dropRepeatedKeys(&document)
	// This also rejects endless references, which the conversion below would not notice
	var settings map[string]interface{}
	if err := document.Decode(&settings); err != nil {
		return nil, err
	}
	if len(settings) == 0 {
		return []byte("{}"), nil
	}
	return json.Marshal(orderedNode{document.Content[0]})
}

// dropRepeatedKeys keeps only the last value of a key, as the broker does.
func dropRepeatedKeys(n *yaml.Node) {
	for _, child := range n.Content {
		dropRepeatedKeys(child)
	}
	if n.Kind != yaml.MappingNode {
		return
	}
	last := map[string]int{}
	for i := 0; i < len(n.Content); i += 2 {
		last[n.Content[i].Value] = i
	}
	content := n.Content
	n.Content = nil
	for i := 0; i < len(content); i += 2 {
		if last[content[i].Value] == i {
			n.Content = append(n.Content, content[i], content[i+1])
		}
	}
}

// The broker reads YAML 1.1, where such a value is text, for example a password. An octal number has no 8 or 9.
var textWithLeadingZero = regexp.MustCompile(`^[-+]?0[0-9]*[89][0-9]*$`)

// orderedNode becomes JSON with the keys in their original order, because config.yaml is written from it again.
type orderedNode struct{ *yaml.Node }

func (n orderedNode) MarshalJSON() ([]byte, error) {
	switch {
	case n.Kind == yaml.AliasNode:
		return json.Marshal(orderedNode{n.Alias})
	case n.Kind == yaml.SequenceNode:
		items := make([]orderedNode, len(n.Content))
		for i, item := range n.Content {
			items[i] = orderedNode{item}
		}
		return json.Marshal(items)
	case n.Kind == yaml.MappingNode && !n.hasMergeKey():
		out := []byte{'{'}
		for i := 0; i < len(n.Content); i += 2 {
			key, err := json.Marshal(n.Content[i].Value)
			if err != nil {
				return nil, err
			}
			value, err := json.Marshal(orderedNode{n.Content[i+1]})
			if err != nil {
				return nil, err
			}
			if i > 0 {
				out = append(out, ',')
			}
			out = append(append(append(out, key...), ':'), value...)
		}
		return append(out, '}'), nil
	}

	if n.Kind == yaml.ScalarNode && n.Style == 0 {
		if textWithLeadingZero.MatchString(n.Value) {
			return json.Marshal(n.Value)
		}
		// In YAML 1.1, these words are booleans
		switch strings.ToLower(n.Value) {
		case "yes", "on":
			return []byte("true"), nil
		case "no", "off":
			return []byte("false"), nil
		}
	}
	var value interface{}
	if err := n.Decode(&value); err != nil {
		return nil, err
	}
	return json.Marshal(value)
}

func (n orderedNode) hasMergeKey() bool {
	for i := 0; i < len(n.Content); i += 2 {
		if n.Content[i].ShortTag() == "!!merge" {
			return true
		}
	}
	return false
}
