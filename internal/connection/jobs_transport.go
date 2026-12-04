package connection

import (
	"fmt"
	"net/url"
)

// Jobs routes belong to the exact Kladit metrics endpoint, never a custom
// receiver or an escaped alias. Suffixes come only from fixed routes and UUIDs
// validated by callers; they are not URLs supplied by the backend.
func (c *Client) jobsEndpoint(suffix string) (string, error) {
	endpoint, err := url.Parse(c.endpoint)
	if err != nil || endpoint.Path != "/api/v1/agent/metrics" || endpoint.RawPath != "" {
		return "", fmt.Errorf("worker requires the Kladit metrics endpoint")
	}
	endpoint.Path = "/api/v1/agent/jobs/" + suffix
	return endpoint.String(), nil
}
