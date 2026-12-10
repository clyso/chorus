// Copyright 2025 Clyso GmbH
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

package gen

import (
	"flag"
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

const testSeedEnv = "CHORUS_TEST_SEED"

var testSeedOverride *int64

func init() {
	flag.Func("seed", "seed for randomized tests", func(value string) error {
		if CUseTestGenSeed {
			return nil
		}
		seed, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			return err
		}
		testSeedOverride = &seed
		return nil
	})
}

var generatedTestSeed = time.Now().UnixNano()

var testSeed = sync.OnceValues(func() (int64, error) {
	return TestSeedWithDefault(generatedTestSeed)
})

// TestSeed returns the seed shared by tests that use it in the current process.
// It uses a generated default, with the same overrides as TestSeedWithDefault.
func TestSeed() (int64, error) {
	return testSeed()
}

// TestSeedWithDefault selects CTestGenSeed when CUseTestGenSeed is enabled.
// Otherwise it resolves -seed, CHORUS_TEST_SEED, then the supplied default.
func TestSeedWithDefault(defaultSeed int64) (int64, error) {
	if CUseTestGenSeed {
		return CTestGenSeed, nil
	}
	if testSeedOverride != nil {
		return *testSeedOverride, nil
	}
	if value, exists := os.LookupEnv(testSeedEnv); exists {
		seed, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("invalid %s: %w", testSeedEnv, err)
		}
		return seed, nil
	}
	return defaultSeed, nil
}

type Rnd struct {
	rnd        *rand.Rand
	boolSource int64
	boolRemain int
}

func NewRnd(seed int64) *Rnd {
	return &Rnd{
		rnd: rand.New(rand.NewSource(seed)),
	}
}

func (r *Rnd) Int64InRange(min int64, max int64) int64 {
	return r.rnd.Int63n(max-min+1) + min
}

func (r *Rnd) IntInRange(min int, max int) int {
	return r.rnd.Intn(max-min+1) + min
}

func (r *Rnd) Int64() int64 {
	return r.rnd.Int63()
}

func (r *Rnd) Read(p []byte) {
	r.rnd.Read(p)
}

func (r *Rnd) Bool() bool {
	if r.boolRemain == 0 {
		r.boolSource = r.rnd.Int63()
		r.boolRemain = 63
	}

	val := r.boolSource & 0x1
	r.boolSource >>= 1
	r.boolRemain--

	return val == 1
}

func (r *Rnd) VarLengthStringFromAlphabet(alphabet string, minLength int64, maxLength int64) string {
	resultLength := r.Int64InRange(minLength, maxLength)
	return r.StringFromAlphabet(alphabet, resultLength)
}

func (r *Rnd) VarLengthStringFromRunes(alphabet []rune, minLength int64, maxLength int64) string {
	resultLength := r.Int64InRange(minLength, maxLength)
	return r.StringFromRunes(alphabet, resultLength)
}

func (r *Rnd) StringFromAlphabet(alphabet string, resultLength int64) string {
	return r.StringFromRunes([]rune(alphabet), resultLength)
}

func (r *Rnd) StringFromRunes(alphabet []rune, resultLength int64) string {
	alphabetLenght := len(alphabet)
	var nameBuilder strings.Builder
	for i := int64(0); i < resultLength; i++ {
		nameRuneIdx := r.Int64InRange(0, int64(alphabetLenght)-1)
		nameRune := alphabet[nameRuneIdx]
		_, _ = nameBuilder.WriteRune(nameRune)
	}
	return nameBuilder.String()
}
