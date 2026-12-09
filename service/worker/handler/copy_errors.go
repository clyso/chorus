/*
 * Copyright © 2026 Clyso GmbH
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package handler

import (
	"errors"

	mclient "github.com/minio/minio-go/v7"
)

// isNonRetryableCopyErr tells whether the copy failed because of the object itself
// (its metadata, size or key), so that a retry gets the same answer. Only these S3
// error codes count: any other error, including other 4xx, is retried.
func isNonRetryableCopyErr(err error) bool {
	var errResp mclient.ErrorResponse
	if !errors.As(err, &errResp) {
		return false
	}
	switch errResp.Code {
	case "MetadataTooLarge", "EntityTooLarge", "KeyTooLongError":
		return true
	}
	return false
}
