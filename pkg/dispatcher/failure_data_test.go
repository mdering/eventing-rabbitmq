/*
Copyright 2026 The Knative Authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package dispatcher

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	cehttp "github.com/cloudevents/sdk-go/v2/protocol/http"
)

func TestStructuredFailureSurvivesHTTPRetriesAndDeadLetterForwarding(t *testing.T) {
	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempt := attempts.Add(1)
		w.Header().Set("Content-Type", "application/cloudevents+json")
		w.WriteHeader(http.StatusServiceUnavailable)
		fmt.Fprintf(w, `{"specversion":"1.0","id":"failure","source":"biomech-caller","type":"function.error","datacontenttype":"application/json","data":{"reason":"tracking_metadata_unavailable","detail":"Public schedule lacks valid tracking metadata","play_id":"play-1","attempt":%d}}`, attempt)
	}))
	defer server.Close()
	client, err := cloudevents.NewClientHTTP(cehttp.WithIsRetriableFunc(func(status int) bool { return status == 503 }))
	if err != nil {
		t.Fatal(err)
	}
	d := recoveryDispatcher(t)
	d.SubscriberURL, d.MaxRetries = server.URL, 3
	d.BackoffDelay = time.Millisecond
	d.DLXName = "dead-letter"
	a := &recoveryAcknowledger{}
	channel := &failedPublishChannel{ack: a}
	msg := recoveryMessage(a)
	msg.Body = []byte(`{"specversion":"1.0","source":"file-ready","id":"original-event","type":"com.phils.file.ready","playid":"play-1","gamepk":"718543","data":{"file":"original-input"}}`)
	// Inspect what would be persisted even when RabbitMQ refuses publication:
	// the original delivery must still be requeued, never acknowledged early.
	dispatchErr := d.dispatch(context.Background(), msg, client, channel)
	if dispatchErr == nil {
		t.Fatal("expected failed dead-letter publication")
	}
	if attempts.Load() != 4 || a.acks != 0 || a.nacks != 1 {
		t.Fatalf("attempts=%d acks=%d nacks=%d err=%v", attempts.Load(), a.acks, a.nacks, dispatchErr)
	}
	if channel.headers["playid"] != "play-1" || channel.headers["id"] != "original-event" {
		t.Fatalf("lost original identity: %v", channel.headers)
	}
	var response struct {
		Type string `json:"type"`
		Data struct {
			Reason  string `json:"reason"`
			Detail  string `json:"detail"`
			PlayID  string `json:"play_id"`
			Attempt int    `json:"attempt"`
		} `json:"data"`
	}
	if err := json.Unmarshal([]byte(channel.headers["knativeerrordata"].(string)), &response); err != nil {
		t.Fatal(err)
	}
	if response.Type != "function.error" || response.Data.Reason != "tracking_metadata_unavailable" || response.Data.PlayID != "play-1" || response.Data.Attempt != 4 || response.Data.Detail == "" {
		t.Fatalf("lost final failure diagnostics: %+v", response)
	}
}

func TestFailureDataBoundsAndTransportFallback(t *testing.T) {
	if got := failureData(nil, fmt.Errorf("connection reset")); !strings.Contains(got, "transport result: connection reset") {
		t.Fatal(got)
	}
	result := failureData(nil, fmt.Errorf("%s", strings.Repeat("\"", 9000)))
	var detail struct {
		Detail    string `json:"detail"`
		Truncated bool   `json:"detail_truncated"`
	}
	if len(result) > 8192 || json.Unmarshal([]byte(result), &detail) != nil || !detail.Truncated || len(detail.Detail) != 1000 {
		t.Fatalf("unbounded or invalid diagnostic: %s", result)
	}
}
