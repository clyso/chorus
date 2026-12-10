package gen

import (
	"bytes"
	"flag"
	"slices"
	"testing"

	"github.com/stretchr/testify/suite"
)

var legacyGinkgoSeed = flag.Int64("ginkgo.seed", generatedTestSeed, "legacy seed for generator test fixtures")

type treeSuite struct {
	suite.Suite
	seed int64
}

func TestEnv(t *testing.T) {
	suite.Run(t, new(treeSuite))
}

func (s *treeSuite) SetupSuite() {
	r := s.Require()
	seed, err := TestSeedWithDefault(*legacyGinkgoSeed)
	r.NoError(err)
	s.seed = seed
	s.T().Logf("replay with -seed=%d", seed)
}

func (s *treeSuite) TestGeneratedContentMatchesForSameSeed() {
	r := s.Require()
	objGen1 := NewCommonObjectGenerator()
	treeGen1, err := NewTreeGenerator[*GeneratedObject](
		WithRandomSeed[*GeneratedObject](s.seed),
		WithObjectGenerator[*GeneratedObject](objGen1),
	)
	r.NoError(err)

	objGen2 := NewCommonObjectGenerator()
	treeGen2, err := NewTreeGenerator[*GeneratedObject](
		WithRandomSeed[*GeneratedObject](s.seed),
		WithObjectGenerator[*GeneratedObject](objGen2),
	)
	r.NoError(err)

	tree1, err := treeGen1.Generate()
	r.NoError(err)
	tree2, err := treeGen2.Generate()
	r.NoError(err)

	depthIter1 := tree1.DepthFirstValueIterator()
	depthIter2 := tree2.DepthFirstValueIterator()

	for depthIter1.HasNext() {
		item1, err := depthIter1.Next()
		r.NoError(err)
		item2, err := depthIter2.Next()
		r.NoError(err)

		r.Equal(item1.name, item2.name)
		r.Equal(item1.fullPath, item2.fullPath)
		r.Equal(item1.contentSeed, item2.contentSeed)
		r.Equal(item1.versionCount, item2.versionCount)
		r.NotNil(item1.contentLengthRange)
		r.NotNil(item2.contentLengthRange)
		r.Equal(item1.contentLengthRange.Min, item2.contentLengthRange.Min)
		r.Equal(item1.contentLengthRange.Max, item2.contentLengthRange.Max)

		for idx, reader1 := range item1.ContentReaderIterator() {
			reader2 := item2.GetVersionContentReader(idx)
			var buffer1 bytes.Buffer
			_, err = buffer1.ReadFrom(reader1)
			r.NoError(err)

			var buffer2 bytes.Buffer
			_, err = buffer2.ReadFrom(reader2)
			r.NoError(err)

			r.Equal(buffer1, buffer2)
		}
	}

	r.False(depthIter1.HasNext())
	r.False(depthIter2.HasNext())

	item1, err := depthIter1.Next()
	r.Nil(item1)
	r.Error(err)
	item2, err := depthIter2.Next()
	r.Nil(item2)
	r.Error(err)
}

func (s *treeSuite) TestObjectVersionContentReadersAreRepeatable() {
	r := s.Require()
	objGen := NewCommonObjectGenerator()
	treeGen, err := NewTreeGenerator[*GeneratedObject](
		WithRandomSeed[*GeneratedObject](s.seed),
		WithObjectGenerator[*GeneratedObject](objGen),
		WithForceTargetDepth[*GeneratedObject](),
		WithDepthRange[*GeneratedObject](5, 5),
		WithWidthRange[*GeneratedObject](2, 5),
	)
	r.NoError(err)

	tree, err := treeGen.Generate()
	r.NoError(err)

	for item := range tree.DepthFirstValueIterator().Must() {
		for i := uint64(0); i < item.versionCount; i++ {
			reader1 := item.GetVersionContentReader(i)
			reader2 := item.GetVersionContentReader(i)

			var buffer1 bytes.Buffer
			var buffer2 bytes.Buffer

			_, err = buffer1.ReadFrom(reader1)
			r.NoError(err)
			_, err = buffer2.ReadFrom(reader2)
			r.NoError(err)

			r.Equal(buffer1.Bytes(), buffer2.Bytes())
		}
	}
}

func (s *treeSuite) TestTraversalOrdersReturnSameCollection() {
	r := s.Require()
	objGen := NewCommonObjectGenerator()
	treeGen, err := NewTreeGenerator[*GeneratedObject](
		WithObjectGenerator[*GeneratedObject](objGen),
		WithRandomSeed[*GeneratedObject](s.seed),
	)
	r.NoError(err)

	tree, err := treeGen.Generate()
	r.NoError(err)

	depthIter := tree.DepthFirstValueIterator()
	depthCollection := slices.Collect(depthIter.Must())

	widthIter := tree.WidthFirstValueIterator()
	widthCollection := slices.Collect(widthIter.Must())

	sortFunc := func(a, b *GeneratedObject) int {
		if a.fullPath == b.fullPath {
			return 0
		}
		if a.fullPath > b.fullPath {
			return -1
		}
		return 1
	}

	slices.SortFunc(depthCollection, sortFunc)
	slices.SortFunc(widthCollection, sortFunc)

	r.Equal(depthCollection, widthCollection)
}

func (s *treeSuite) TestTreePickerSelectsLeafWithoutJoints() {
	r := s.Require()
	right := &TreeNode[string]{data: "right"}
	left := &TreeNode[string]{data: "left", rightNeighbour: right}
	tree := NewTree(&TreeNode[string]{leftChild: left})
	picker := NewTreeRandomElementPicker(tree, NewRnd(s.seed))

	r.Contains([]string{left.Data(), right.Data()}, picker.RandomLeafValue())
}
