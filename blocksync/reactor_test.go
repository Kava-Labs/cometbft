package blocksync

import (
	"fmt"
	"os"
	"sort"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	dbm "github.com/cometbft/cometbft-db"

	abci "github.com/cometbft/cometbft/abci/types"
	cfg "github.com/cometbft/cometbft/config"
	"github.com/cometbft/cometbft/libs/log"
	mpmocks "github.com/cometbft/cometbft/mempool/mocks"
	"github.com/cometbft/cometbft/p2p"
	"github.com/cometbft/cometbft/proxy"
	sm "github.com/cometbft/cometbft/state"
	"github.com/cometbft/cometbft/store"
	"github.com/cometbft/cometbft/types"
	cmttime "github.com/cometbft/cometbft/types/time"
)

var config *cfg.Config

func randGenesisDoc(numValidators int, randPower bool, minPower int64) (*types.GenesisDoc, []types.PrivValidator) {
	validators := make([]types.GenesisValidator, numValidators)
	privValidators := make([]types.PrivValidator, numValidators)
	for i := 0; i < numValidators; i++ {
		val, privVal := types.RandValidator(randPower, minPower)
		validators[i] = types.GenesisValidator{
			PubKey: val.PubKey,
			Power:  val.VotingPower,
		}
		privValidators[i] = privVal
	}
	sort.Sort(types.PrivValidatorsByAddress(privValidators))

	return &types.GenesisDoc{
		GenesisTime: cmttime.Now(),
		ChainID:     config.ChainID(),
		Validators:  validators,
	}, privValidators
}

type ReactorPair struct {
	reactor *Reactor
	app     proxy.AppConns
}

func newReactor(
	t *testing.T,
	logger log.Logger,
	genDoc *types.GenesisDoc,
	privVals []types.PrivValidator,
	maxBlockHeight int64,
) ReactorPair {
	app := &testApp{}
	cc := proxy.NewLocalClientCreator(app)
	proxyApp := proxy.NewAppConns(cc, proxy.NopMetrics())
	err := proxyApp.Start()
	if err != nil {
		panic(fmt.Errorf("error start app: %w", err))
	}

	blockDB := dbm.NewMemDB()
	stateDB := dbm.NewMemDB()
	stateStore := sm.NewStore(stateDB, sm.StoreOptions{
		DiscardABCIResponses: false,
	})
	blockStore := store.NewBlockStore(blockDB)

	state, err := stateStore.LoadFromDBOrGenesisDoc(genDoc)
	if err != nil {
		panic(fmt.Errorf("error constructing state from genesis file: %w", err))
	}

	mp := &mpmocks.Mempool{}
	mp.On("Lock").Return()
	mp.On("Unlock").Return()
	mp.On("FlushAppConn", mock.Anything).Return(nil)
	mp.On("Update",
		mock.Anything,
		mock.Anything,
		mock.Anything,
		mock.Anything,
		mock.Anything,
		mock.Anything).Return(nil)

	// Make the Reactor itself.
	// NOTE we have to create and commit the blocks first because
	// pool.height is determined from the store.
	blockSync := true
	db := dbm.NewMemDB()
	stateStore = sm.NewStore(db, sm.StoreOptions{
		DiscardABCIResponses: false,
	})
	blockExec := sm.NewBlockExecutor(stateStore, log.TestingLogger(), proxyApp.Consensus(),
		mp, sm.EmptyEvidencePool{})
	if err = stateStore.Save(state); err != nil {
		panic(err)
	}

	// let's add some blocks in
	for blockHeight := int64(1); blockHeight <= maxBlockHeight; blockHeight++ {
		lastCommit := types.NewCommit(blockHeight-1, 0, types.BlockID{}, nil)
		if blockHeight > 1 {
			sigs := make([]types.CommitSig, len(privVals))
			for _, signer := range privVals {
				vote, err := types.MakeVote(blockHeight-1, state.LastBlockID, state.LastValidators,
					signer, state.ChainID, time.Now())
				require.NoError(t, err)
				sigs[vote.ValidatorIndex] = vote.CommitSig()
			}
			lastCommit = types.NewCommit(blockHeight-1, 0, state.LastBlockID, sigs)
		}

		thisBlock, err := state.MakeBlock(blockHeight, nil, lastCommit, nil, state.Validators.Proposer.Address)
		require.NoError(t, err)

		thisParts, err := thisBlock.MakePartSet(types.BlockPartSizeBytes)
		require.NoError(t, err)
		blockID := types.BlockID{Hash: thisBlock.Hash(), PartSetHeader: thisParts.Header()}

		state, _, err = blockExec.ApplyBlock(state, blockID, thisBlock)
		if err != nil {
			panic(fmt.Errorf("error apply block: %w", err))
		}

		blockStore.SaveBlock(thisBlock, thisParts, lastCommit)
	}

	bcReactor := NewReactor(state.Copy(), blockExec, blockStore, blockSync)
	bcReactor.SetLogger(logger.With("module", "blockchain"))

	return ReactorPair{bcReactor, proxyApp}
}

func TestNoBlockResponse(t *testing.T) {
	config = cfg.ResetTestRoot("blockchain_reactor_test")
	defer os.RemoveAll(config.RootDir)
	genDoc, privVals := randGenesisDoc(1, false, 30)

	maxBlockHeight := int64(65)

	reactorPairs := make([]ReactorPair, 2)

	reactorPairs[0] = newReactor(t, log.TestingLogger(), genDoc, privVals, maxBlockHeight)
	reactorPairs[1] = newReactor(t, log.TestingLogger(), genDoc, privVals, 0)

	p2p.MakeConnectedSwitches(config.P2P, 2, func(i int, s *p2p.Switch) *p2p.Switch {
		s.AddReactor("BLOCKCHAIN", reactorPairs[i].reactor)
		return s
	}, p2p.Connect2Switches)

	defer func() {
		for _, r := range reactorPairs {
			err := r.reactor.Stop()
			require.NoError(t, err)
			err = r.app.Stop()
			require.NoError(t, err)
		}
	}()

	tests := []struct {
		height   int64
		existent bool
	}{
		{maxBlockHeight + 2, false},
		{10, true},
		{1, true},
		{100, false},
	}

	for {
		if reactorPairs[1].reactor.pool.IsCaughtUp() {
			break
		}

		time.Sleep(10 * time.Millisecond)
	}

	assert.Equal(t, maxBlockHeight, reactorPairs[0].reactor.store.Height())

	for _, tt := range tests {
		block := reactorPairs[1].reactor.store.LoadBlock(tt.height)
		if tt.existent {
			assert.True(t, block != nil)
		} else {
			assert.True(t, block == nil)
		}
	}
}

func TestBadBlockStopsPeer(t *testing.T) {
	config = cfg.ResetTestRoot("blockchain_reactor_test")
	defer os.RemoveAll(config.RootDir)
	genDoc, privVals := randGenesisDoc(1, false, 30)
	otherGenDoc, otherPrivVals := randGenesisDoc(1, false, 30)
	const maxBlockHeight = int64(148)
	const otherPeer, newcomer = 3, 4

	reactors := []ReactorPair{
		newReactor(t, log.TestingLogger(), genDoc, privVals, maxBlockHeight),
		newReactor(t, log.TestingLogger(), genDoc, privVals, 0),
		newReactor(t, log.TestingLogger(), genDoc, privVals, 0),
		newReactor(t, log.TestingLogger(), otherGenDoc, otherPrivVals, maxBlockHeight),
		newReactor(t, log.TestingLogger(), genDoc, privVals, 0),
	}
	switches := p2p.MakeConnectedSwitches(config.P2P, len(reactors), func(i int, sw *p2p.Switch) *p2p.Switch {
		sw.AddReactor("BLOCKCHAIN", reactors[i].reactor)
		return sw
	}, func(switches []*p2p.Switch, i, j int) {
		if i < otherPeer && j < otherPeer {
			p2p.Connect2Switches(switches, i, j)
		}
	})
	defer func() {
		for _, sw := range switches {
			assert.NoError(t, p2p.StopTestSwitch(sw))
		}
		for _, r := range reactors {
			assert.NoError(t, r.app.Stop())
		}
	}()

	// The newcomer must actually receive blocks from the independent chain
	// before any of its own chain's peers can satisfy the same requests.
	p2p.Connect2Switches(switches, otherPeer, newcomer)
	peers := switches[newcomer].Peers()
	otherID := switches[otherPeer].NodeInfo().ID()
	require.Eventually(t, func() bool { return peers.Get(otherID) == nil }, 30*time.Second, 10*time.Millisecond)
	require.Zero(t, reactors[newcomer].reactor.store.Height())

	for i := 0; i < otherPeer; i++ {
		p2p.Connect2Switches(switches, i, newcomer)
	}
	// Block sync uses the next block's commit to verify the previous block.
	store := reactors[newcomer].reactor.store
	require.Eventually(t, func() bool { return store.Height() == maxBlockHeight-1 }, 30*time.Second, 10*time.Millisecond)
	require.Equal(t, reactors[0].reactor.store.LoadBlockMeta(maxBlockHeight-1).BlockID, store.LoadBlockMeta(maxBlockHeight-1).BlockID)
}

// A synced block's seen commit comes from the next block. Exercise the
// reactor's actual requests and retries without starting a network.
func TestBlockSyncVerifiesSeenCommit(t *testing.T) {
	previous := config
	config = cfg.TestConfig()
	t.Cleanup(func() { config = previous })
	gen, signers := randGenesisDoc(7, false, 10)
	source := newReactor(t, log.NewNopLogger(), gen, signers, 1)
	defer func() { assert.NoError(t, source.app.Stop()) }()
	first := source.reactor.store.LoadBlock(1)
	state := source.reactor.initialState
	id := state.LastBlockID

	// Five of seven equal votes establish quorum. Include a signed nil
	// precommit and an absent validator in the commit we expect to save.
	sigs := make([]types.CommitSig, len(signers))
	for i, signer := range signers[:6] {
		voteID := id
		if i == 5 {
			voteID = types.BlockID{}
		}
		vote, err := types.MakeVote(1, voteID, state.LastValidators, signer, state.ChainID, first.Time.Add(time.Second))
		require.NoError(t, err)
		sigs[i] = vote.CommitSig()
	}
	sigs[6] = types.NewCommitSigAbsent()
	commit := types.NewCommit(1, 0, id, sigs)
	require.NoError(t, state.LastValidators.VerifyCommit(state.ChainID, id, 1, commit))

	target := newReactor(t, log.NewNopLogger(), gen, signers, 0)
	defer func() { assert.NoError(t, target.app.Stop()) }()
	r := target.reactor
	p2p.NewSwitch(config.P2P, nil).AddReactor("BLOCKCHAIN", r)
	requests := make(chan BlockRequest, 16)
	r.pool.requestsCh = requests
	require.NoError(t, r.Start())
	defer func() { assert.NoError(t, r.Stop()) }()

	serve := func(peer p2p.ID, seen *types.Commit, accepted bool) {
		t.Helper()
		second, err := state.MakeBlock(2, nil, seen, nil, state.Validators.GetProposer().Address)
		require.NoError(t, err)
		require.NoError(t, second.ValidateBasic())
		// Advertise a third height so the reactor stays in block sync.
		r.pool.SetPeerRange(peer, 1, 3)
		blocks := map[int64]*types.Block{1: first, 2: second}
		timeout := time.After(10 * time.Second)
		for len(blocks) > 0 {
			select {
			case req := <-requests:
				if b := blocks[req.Height]; b != nil && req.PeerID == peer {
					r.pool.AddBlock(peer, b, b.Size())
					delete(blocks, req.Height)
				}
			case <-timeout:
				t.Fatal("did not receive both block requests")
			}
		}
		require.Eventually(t, func() bool {
			if accepted {
				return r.store.Height() > 0
			}
			return r.pool.MaxPeerHeight() == 0
		}, 5*time.Second, time.Millisecond)
	}

	for _, tc := range []struct {
		name   p2p.ID
		change func(*types.Commit)
	}{
		{"bad-nil-signature", func(c *types.Commit) { c.Signatures[5].Signature = sigs[0].Signature }},
		{"bad-nil-address", func(c *types.Commit) { c.Signatures[5].ValidatorAddress = sigs[0].ValidatorAddress }},
		{"bad-block-signature", func(c *types.Commit) { c.Signatures[4].Signature = sigs[0].Signature }},
	} {
		bad := commit.Clone()
		tc.change(bad)
		if tc.name != "bad-block-signature" {
			require.NoError(t, state.LastValidators.VerifyCommitLight(state.ChainID, id, 1, bad))
		}
		require.Error(t, state.LastValidators.VerifyCommit(state.ChainID, id, 1, bad))
		if tc.name == "bad-nil-signature" {
			// Exercise the retry with one bad peer. The other variants
			// establish the verifier's checks without making the reactor
			// test depend on three successive peer churn cycles.
			serve(tc.name, bad, false)
			require.Zero(t, r.store.Height())
			require.Nil(t, r.store.LoadSeenCommit(1))
			require.EqualValues(t, 1, r.pool.Height())
			require.Zero(t, r.pool.MaxPeerHeight())
		}
	}

	serve("good", commit, true)
	require.EqualValues(t, 2, r.pool.Height())
	require.EqualValues(t, 1, r.store.Height())
	require.Equal(t, commit.ToProto(), r.store.LoadSeenCommit(1).ToProto())
	require.Eventually(t, func() bool {
		state, err := r.blockExec.Store().Load()
		return err == nil && state.LastBlockHeight == 1
	}, 5*time.Second, time.Millisecond)
	savedState, err := r.blockExec.Store().Load()
	require.NoError(t, err)
	require.EqualValues(t, 1, savedState.LastBlockHeight)
	restarted := NewReactor(savedState, r.blockExec, r.store, true)
	require.EqualValues(t, 2, restarted.pool.Height())
	require.Equal(t, commit.ToProto(), restarted.store.LoadSeenCommit(1).ToProto())
}

type testApp struct {
	abci.BaseApplication
}

var _ abci.Application = (*testApp)(nil)

func (app *testApp) Info(req abci.RequestInfo) (resInfo abci.ResponseInfo) {
	return abci.ResponseInfo{}
}

func (app *testApp) BeginBlock(req abci.RequestBeginBlock) abci.ResponseBeginBlock {
	return abci.ResponseBeginBlock{}
}

func (app *testApp) EndBlock(req abci.RequestEndBlock) abci.ResponseEndBlock {
	return abci.ResponseEndBlock{}
}

func (app *testApp) DeliverTx(req abci.RequestDeliverTx) abci.ResponseDeliverTx {
	return abci.ResponseDeliverTx{Events: []abci.Event{}}
}

func (app *testApp) CheckTx(req abci.RequestCheckTx) abci.ResponseCheckTx {
	return abci.ResponseCheckTx{}
}

func (app *testApp) Commit() abci.ResponseCommit {
	return abci.ResponseCommit{}
}

func (app *testApp) Query(reqQuery abci.RequestQuery) (resQuery abci.ResponseQuery) {
	return
}
