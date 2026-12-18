// Copyright 2026 Clyso GmbH
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package app

import (
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
)

func IsObjectGet(req *http.Request) bool {
	if req.Method != http.MethodGet || strings.Count(strings.Trim(req.URL.Path, "/"), "/") == 0 {
		return false
	}
	for key := range req.URL.Query() {
		if key != "versionId" && key != "partNumber" {
			return false
		}
	}
	return true
}

// CutResponses sends the full Content-Length of the first count matching
// responses, then closes the connection after the given number of body bytes.
type CutResponses struct {
	Match   func(*http.Request) bool
	Done    atomic.Int32
	matched atomic.Int32
	Count   int32
	After   int
}

func (c *CutResponses) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if !c.Match(req) || c.matched.Add(1) > c.Count {
			next.ServeHTTP(w, req)
			return
		}
		c.Done.Add(1)
		next.ServeHTTP(&cutWriter{ResponseWriter: w, left: c.After}, req)
	})
}

var errResponseCut = errors.New("response cut by the test")

type cutWriter struct {
	http.ResponseWriter
	left int
	cut  bool
}

func (w *cutWriter) Write(p []byte) (int, error) {
	if w.cut {
		return 0, errResponseCut
	}
	if len(p) <= w.left {
		w.left -= len(p)
		return w.ResponseWriter.Write(p)
	}
	n, _ := w.ResponseWriter.Write(p[:w.left])
	w.cut = true
	rc := http.NewResponseController(w.ResponseWriter)
	_ = rc.Flush()
	if conn, _, err := rc.Hijack(); err == nil {
		_ = conn.Close()
	}
	return n, errResponseCut
}

func (w *cutWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

type CountResponses struct {
	Match func(*http.Request) bool
	OK    atomic.Int32
}

func (c *CountResponses) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if !c.Match(req) {
			next.ServeHTTP(w, req)
			return
		}
		sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(sw, req)
		if sw.status == http.StatusOK {
			c.OK.Add(1)
		}
	})
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func (w *statusWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

// FailResponses answers the first count matching requests with an S3 error.
type FailResponses struct {
	Match   func(*http.Request) bool
	Code    string
	Status  int
	Done    atomic.Int32
	Count   int32
	matched atomic.Int32
}

func (f *FailResponses) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if !f.Match(req) || f.matched.Add(1) > f.Count {
			next.ServeHTTP(w, req)
			return
		}
		f.Done.Add(1)
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(f.Status)
		_, _ = w.Write([]byte("<Error><Code>" + f.Code + "</Code><Message>failed by the test</Message></Error>"))
	})
}
