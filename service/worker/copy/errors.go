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

package copy

import (
	"errors"

	mclient "github.com/minio/minio-go/v7"
)

// Invalid data cannot be recovered by retrying the same object. Other
// invalid arguments, such as a missing client configuration, can change.
type invalidObjectError struct{ error }

func (e invalidObjectError) Unwrap() error { return e.error }

// IsNonRetryableErr tells whether the copy failed because of the object itself
// (its metadata, size, key or contents), so that a retry gets the same answer.
func IsNonRetryableErr(err error) bool {
	if _, ok := errors.AsType[invalidObjectError](err); ok {
		return true
	}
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
