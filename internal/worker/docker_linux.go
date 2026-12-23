package worker

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"runtime"
	"strings"
	"time"
)

var errImageProfile = errors.New("IMAGE_PROFILE_UNSUPPORTED")
var errImageUnavailable = errors.New("IMAGE_UNAVAILABLE")

// errImageMissing is internal control flow only; its text must never reach a report or log.
var errImageMissing = errors.New("image not cached")

const pullLineLimit = 64 << 10
const pullTotalLimit = 16 << 20

// permanentImageError classifies a non-retryable Docker rejection. 408/429 and 5xx stay transient.
func permanentImageError(err error) bool {
	var rejected *dockerError
	return errors.As(err, &rejected) && rejected.status >= 400 && rejected.status < 500 && rejected.status != 408 && rejected.status != 429
}

// Docker can report registry failures in a successful HTTP response. Retry
// unknown messages within the pull budget, without returning registry text.
func pullRejected(message string) bool {
	message = strings.ToLower(message)
	for _, reason := range []string{
		"denied", "unauthorized", "forbidden", "authentication required",
		"manifest unknown", "manifest_unknown", "name unknown", "name_unknown",
		"no matching manifest", "repository does not exist", "404 not found",
	} {
		if strings.Contains(message, reason) {
			return true
		}
	}
	return false
}

type dockerClient struct{ http *http.Client }
type dockerError struct{ status int }

func (e *dockerError) Error() string { return fmt.Sprintf("DOCKER_HTTP_%d", e.status) }

func newDocker(socket string) *dockerClient {
	transport := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", socket)
	}}
	return &dockerClient{http: &http.Client{Transport: transport, Timeout: 30 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
}
func (d *dockerClient) close() { d.http.CloseIdleConnections() }

// pullClient returns a client for one background pull over the same daemon transport,
// bounded by the pull budget while every other operation keeps the default timeout.
func (d *dockerClient) pullClient(timeout time.Duration) *dockerClient {
	return &dockerClient{http: &http.Client{Transport: d.http.Transport, Timeout: timeout, CheckRedirect: d.http.CheckRedirect}}
}
func (d *dockerClient) request(ctx context.Context, method, path string, body any, result any) error {
	var payload []byte
	var err error
	if body != nil {
		payload, err = json.Marshal(body)
		if err != nil {
			return fmt.Errorf("DOCKER_REQUEST_INVALID")
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, "http://docker"+path, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("DOCKER_REQUEST_INVALID")
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := d.http.Do(req)
	if err != nil {
		return fmt.Errorf("DOCKER_UNAVAILABLE")
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return &dockerError{status: resp.StatusCode}
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, 1048577))
	if err != nil || len(data) > 1048576 {
		return fmt.Errorf("DOCKER_RESPONSE_INVALID")
	}
	if result != nil && json.Unmarshal(data, result) != nil {
		return fmt.Errorf("DOCKER_RESPONSE_INVALID")
	}
	return nil
}

func (d *dockerClient) pull(ctx context.Context, digest string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://docker/images/create?fromImage="+url.QueryEscape(digest), nil)
	if err != nil {
		return fmt.Errorf("DOCKER_REQUEST_INVALID")
	}
	resp, err := d.http.Do(req)
	if err != nil {
		return fmt.Errorf("DOCKER_UNAVAILABLE")
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return &dockerError{status: resp.StatusCode}
	}
	stream := &io.LimitedReader{R: resp.Body, N: pullTotalLimit + 1}
	scanner := bufio.NewScanner(stream)
	scanner.Buffer(nil, pullLineLimit+2)
	lines := 0
	for scanner.Scan() {
		lines++
		var message struct {
			Status      string `json:"status"`
			Error       string `json:"error"`
			ErrorDetail struct {
				Message string `json:"message"`
			} `json:"errorDetail"`
		}
		if len(scanner.Bytes()) > pullLineLimit || json.Unmarshal(scanner.Bytes(), &message) != nil {
			return fmt.Errorf("DOCKER_RESPONSE_INVALID")
		}
		if message.Error != "" || message.ErrorDetail.Message != "" {
			if pullRejected(message.Error) || pullRejected(message.ErrorDetail.Message) {
				return errImageUnavailable
			}
			return errors.New("DOCKER_PULL_FAILED")
		}
		if message.Status == "" {
			return fmt.Errorf("DOCKER_RESPONSE_INVALID")
		}
	}
	if scanner.Err() != nil || lines == 0 || stream.N == 0 {
		return fmt.Errorf("DOCKER_RESPONSE_INVALID")
	}
	return nil
}

type imageInfo struct {
	ID           string `json:"Id"`
	OS           string `json:"Os"`
	Architecture string
	Config       struct{ Volumes map[string]json.RawMessage }
}
type containerInfo struct {
	ID     string `json:"Id"`
	Image  string
	Config struct {
		Labels     map[string]string
		User       string
		WorkingDir string
		Entrypoint []string
		Cmd        []string
		Env        []string
	}
	HostConfig hostConfig
	State      struct {
		Error      string
		Status     string
		Running    bool
		StartedAt  string
		FinishedAt string
		ExitCode   int
		OOMKilled  bool
		Restarting bool
		Dead       bool
	}
}

func (d *dockerClient) inspect(ctx context.Context, name string) (*containerInfo, error) {
	var info containerInfo
	err := d.request(ctx, http.MethodGet, "/containers/"+url.PathEscape(name)+"/json", nil, &info)
	if err != nil {
		return nil, err
	}
	return &info, nil
}

// imageInspect only reads the local cache. A miss is reported as errImageMissing so the
// supervisor can pull in the background; a pull can be repeated before start intent and
// needs no host shell or registry credentials.
func (d *dockerClient) imageInspect(ctx context.Context, digest string) (imageInfo, error) {
	var info imageInfo
	err := d.request(ctx, http.MethodGet, "/images/"+url.PathEscape(digest)+"/json", nil, &info)
	if rejected, ok := err.(*dockerError); ok && rejected.status == 404 {
		return info, errImageMissing
	}
	if err != nil {
		if permanentImageError(err) {
			return info, errImageUnavailable
		}
		return info, err
	}
	if len(info.Config.Volumes) != 0 {
		return info, errImageProfile
	}
	if !imageID.MatchString(info.ID) || info.OS != "linux" || info.Architecture != runtime.GOARCH {
		return info, errImageProfile
	}
	return info, nil
}

type mount struct {
	Type        string
	Source      string
	Target      string
	ReadOnly    bool
	BindOptions bindOptions
}
type bindOptions struct {
	Propagation  string
	NonRecursive bool `json:",omitempty"`
}
type deviceRequest struct {
	Count        int
	Driver       string
	DeviceIDs    []string
	Capabilities [][]string
}
type containerConfig struct {
	Image       string
	Entrypoint  []string
	Cmd         []string
	Env         []string
	User        string
	WorkingDir  string
	Labels      map[string]string
	Healthcheck struct{ Test []string }
	Tty         bool
	HostConfig  hostConfig
}
type hostConfig struct {
	Binds             []string
	Devices           []deviceMapping
	GroupAdd          []string
	PortBindings      map[string]json.RawMessage
	PublishAllPorts   bool
	VolumesFrom       []string
	RestartPolicy     struct{ Name string }
	AutoRemove        bool
	Privileged        bool
	NetworkMode       string
	PidMode           string
	IpcMode           string
	ReadonlyRootfs    bool
	CapAdd            []string
	DeviceCgroupRules []string
	CapDrop           []string
	SecurityOpt       []string
	CPUPeriod         int64 `json:"CpuPeriod"`
	CPUQuota          int64 `json:"CpuQuota"`
	Memory            int64
	MemorySwap        int64
	PidsLimit         int64
	ShmSize           int64
	Tmpfs             map[string]string
	Mounts            []mount
	DeviceRequests    []deviceRequest
	LogConfig         struct {
		Type   string
		Config map[string]string
	}
}

type deviceMapping struct {
	PathOnHost        string
	PathInContainer   string
	CgroupPermissions string
}
