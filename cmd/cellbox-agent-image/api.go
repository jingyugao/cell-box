package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/jingyugao/cell-box/internal/guestapi"
)

var idPattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,79}$`)

func request(ctx context.Context, method, path string, input, output any) error {
	base, err := url.Parse(os.Getenv("CELLBOX_API_URL"))
	if err != nil || base.Host == "" || base.User != nil || base.RawQuery != "" || base.Fragment != "" || (base.Scheme != "https" && base.Scheme != "http") {
		return errors.New("set CELLBOX_API_URL to an HTTP(S) server URL without credentials, query or fragment")
	}
	var body bytes.Buffer
	if input != nil {
		if err := json.NewEncoder(&body).Encode(input); err != nil {
			return err
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(base.String(), "/")+"/v1/"+path, &body)
	if err != nil {
		return err
	}
	if input != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if id := os.Getenv("CELLBOX_CLIENT_ID"); id != "" {
		req.Header.Set("X-Cellbox-Client-ID", id)
	}
	if token := os.Getenv("CELLBOX_CLIENT_TOKEN"); token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	client := http.Client{Timeout: 60 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusAccepted {
		return fmt.Errorf("%s %s: HTTP %d", method, path, resp.StatusCode)
	}
	const maxResponse = 4 << 20
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxResponse+1))
	if err != nil || len(data) > maxResponse {
		return errors.New("invalid Cellbox response")
	}
	return json.Unmarshal(data, output)
}

type release struct {
	ProfileID string `json:"profileId"`
	Image     string `json:"image"`
	Revision  string `json:"harnessRevision"`
}

func importRelease(ctx context.Context, profile, target, revision string) (any, error) {
	if _, err := parseTarget(target); err != nil {
		return nil, err
	}
	if !idPattern.MatchString(profile) || !guestapi.ValidReleaseDigest(revision) {
		return nil, errors.New("invalid profile or Harness revision")
	}
	type operation struct {
		ID, Kind, TargetID, Status string
		Result                     release
	}
	var op operation
	if err := request(ctx, "POST", "harness-releases", map[string]string{"image": target, "profileId": profile}, &op); err != nil {
		return nil, err
	}
	id := op.ID
	if !idPattern.MatchString(id) {
		return nil, errors.New("invalid import operation ID")
	}
	expected := release{profile, target, revision}
	for {
		if op.ID != id || op.Kind != "harness-import" || op.TargetID != target {
			return nil, errors.New("import operation mismatch")
		}
		if op.Status != "running" {
			break
		}
		op = operation{}
		if err := request(ctx, "GET", "operations/"+id+"?waitMs=10000", nil, &op); err != nil {
			return nil, err
		}
	}
	if op.Status != "succeeded" || op.Result != expected {
		return nil, fmt.Errorf("operation %s failed or returned a mismatched release", id)
	}
	var listing struct {
		ProfileID string
		Releases  []release
	}
	if err := request(ctx, "GET", "harness-releases?profileId="+profile, nil, &listing); err != nil {
		return nil, err
	}
	for _, item := range listing.Releases {
		if listing.ProfileID == profile && item == expected {
			return expected, nil
		}
	}
	return nil, errors.New("imported release missing from profile")
}

type workload struct {
	RequestID string `json:"requestId"`
	Previous  string `json:"previousRevision"`
	Desired   string `json:"desiredRevision"`
	Active    string `json:"activeRevision"`
	State     string `json:"state"`
}

func switchRelease(ctx context.Context, box, previous, next, id string) (any, error) {
	if !idPattern.MatchString(box) || !idPattern.MatchString(id) || !guestapi.ValidReleaseDigest(previous) || !guestapi.ValidReleaseDigest(next) || previous == next {
		return nil, errors.New("expected Box ID, distinct current and target revisions, and request ID")
	}
	path := "boxes/" + box + "/workload"
	input := map[string]string{"expectedRevision": previous, "revision": next, "requestId": id}
	var status workload
	if err := request(ctx, "PUT", path, input, &status); err != nil {
		return nil, err
	}
	// A replay can return a historic success. Confirm both this request and
	// the current Box state, including the original precondition.
	for {
		if status.RequestID != id || status.Previous != previous || status.Desired != next {
			return nil, errors.New("workload request mismatch")
		}
		if status.State != "switching" && status.State != "rolling_back" {
			break
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Second):
		}
		status = workload{}
		if err := request(ctx, "GET", path+"?requestId="+id, nil, &status); err != nil {
			return nil, err
		}
	}
	if status.State != "ready" || status.Active != next {
		return nil, errors.New("requested revision did not become ready")
	}
	var current workload
	if err := request(ctx, "GET", path, nil, &current); err != nil {
		return nil, err
	}
	if current != status {
		return nil, errors.New("current workload no longer matches this request")
	}
	return current, nil
}
