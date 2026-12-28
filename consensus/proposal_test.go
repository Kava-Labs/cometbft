package consensus

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/cometbft/cometbft/crypto/tmhash"
	"github.com/cometbft/cometbft/libs/bits"
	"github.com/cometbft/cometbft/p2p"
	p2pmock "github.com/cometbft/cometbft/p2p/mock"
	cmtcons "github.com/cometbft/cometbft/proto/tendermint/consensus"
	cmtproto "github.com/cometbft/cometbft/proto/tendermint/types"
	"github.com/cometbft/cometbft/types"
)

// Observe the receiving switch's decision without competing with consensus
// for messages on peerMsgQueue.
type proposalReactor struct {
	*Reactor
	removed chan interface{}
}

func (r *proposalReactor) RemovePeer(peer p2p.Peer, reason interface{}) {
	r.Reactor.RemovePeer(peer, reason)
	r.removed <- reason
}

func TestRejectOversizedProposals(t *testing.T) {
	css, cleanup := randConsensusNet(2, "proposal_limits", newMockTickerFunc(true), newKVStore)
	t.Cleanup(cleanup)
	for _, cs := range css {
		t.Cleanup(func() { require.NoError(t, cs.eventBus.Stop()) })
		// Keep both nodes at the initial height while we send the proposal.
		cs.decideProposal = func(int64, int32) {}
	}

	cs := css[0]
	block, err := cs.createProposalBlock()
	require.NoError(t, err)
	parts, err := block.MakePartSet(types.BlockPartSizeBytes)
	require.NoError(t, err)
	id := types.BlockID{Hash: block.Hash(), PartSetHeader: parts.Header()}
	maxBytes := cs.state.ConsensusParams.Block.MaxBytes
	id.PartSetHeader.Total = uint32((maxBytes-1)/int64(types.BlockPartSizeBytes)) + 2
	proposal := types.NewProposal(cs.Height, 0, -1, id).ToProto()
	require.NoError(t, cs.privValidator.SignProposal(cs.state.ChainID, proposal))

	reactors := make([]*proposalReactor, len(css))
	switches := p2p.MakeConnectedSwitches(config.P2P, len(css), func(i int, sw *p2p.Switch) *p2p.Switch {
		reactors[i] = &proposalReactor{NewReactor(css[i], false), make(chan interface{}, 1)}
		sw.AddReactor("CONSENSUS", reactors[i])
		return sw
	}, p2p.Connect2Switches)
	for _, sw := range switches {
		t.Cleanup(func() { require.NoError(t, p2p.StopTestSwitch(sw)) })
	}
	require.True(t, switches[0].Peers().List()[0].SendEnvelope(p2p.Envelope{
		ChannelID: DataChannel,
		Message:   &cmtcons.Proposal{Proposal: *proposal},
	}))
	select {
	case reason := <-reactors[1].removed:
		require.Equal(t, ErrProposalTooManyParts, reason)
	case <-time.After(5 * time.Second):
		t.Fatal("proposal did not cause peer removal")
	}
}

// Run ReceiveEnvelope synchronously without starting consensus or gossip
// routines. This lets us check both peer state and the undrained queue.
func newProposalReceiver(t *testing.T) *Reactor {
	t.Helper()
	state, _ := randGenesisState(1, false, 10)
	state.InitialHeight = 10
	state.ConsensusParams.Block.MaxBytes = 200_000
	state.ConsensusParams.Evidence.MaxBytes = 0
	cs := NewState(config.Consensus, state, nil, nil, nil, nil)
	r := NewReactor(cs, false)
	r.BaseReactor = *p2p.NewBaseReactor("test", &p2p.BaseReactor{})
	transport := p2p.NewMultiplexTransport(nil, p2p.NodeKey{}, p2p.MConnConfig(config.P2P))
	r.SetSwitch(p2p.NewSwitch(config.P2P, transport))
	require.NoError(t, r.Start())
	t.Cleanup(func() { require.NoError(t, r.Stop()) })
	return r
}

func proposalEnvelope(peer p2p.Peer, height int64, round int32, parts uint32) p2p.Envelope {
	id := types.BlockID{
		Hash:          tmhash.Sum([]byte("block")),
		PartSetHeader: types.PartSetHeader{Total: parts, Hash: tmhash.Sum([]byte("parts"))},
	}
	p := types.NewProposal(height, round, -1, id)
	p.Signature = []byte("signature") // Signature verification belongs to consensus.
	return p2p.Envelope{ChannelID: DataChannel, Src: peer, Message: &cmtcons.Proposal{Proposal: *p.ToProto()}}
}

func TestProposalLimitsAtReactor(t *testing.T) {
	const (
		queue = iota
		ignore
		disconnect
	)
	for _, tc := range []struct {
		name     string
		height   int64
		round    int32
		parts    uint32
		waitSync bool
		want     int
	}{
		{"at limit", 10, 0, 4, false, queue},
		{"over limit", 10, 0, 5, false, disconnect},
		{"later round", 10, 2, 5, false, disconnect},
		{"delayed", 9, 0, 5, false, ignore},
		{"early", 11, 0, 5, false, ignore},
		{"early within limit", 11, 0, 4, false, queue},
		{"other height at absolute limit", 11, 0, 1600, false, ignore},
		{"other height above absolute limit", 9, 0, 1601, false, disconnect},
		{"syncing", 10, 0, 5, true, ignore},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newProposalReceiver(t)
			r.waitSync = tc.waitSync
			peer := r.InitPeer(p2pmock.NewPeer(nil))
			ps := peer.Get(types.PeerStateKey).(*PeerState)
			ps.PRS.Height, ps.PRS.Round = tc.height, tc.round
			before, err := ps.MarshalJSON()
			require.NoError(t, err)
			envelope := proposalEnvelope(peer, tc.height, tc.round, tc.parts)
			r.ReceiveEnvelope(envelope)
			require.Equal(t, tc.want != disconnect, peer.IsRunning())
			if tc.want == queue {
				require.Len(t, r.conS.peerMsgQueue, 1)
				require.Equal(t, peer.ID(), (<-r.conS.peerMsgQueue).PeerID)
				require.True(t, ps.PRS.Proposal)
				require.Equal(t, int(tc.parts), ps.PRS.ProposalBlockParts.Size())
				return
			}
			require.Empty(t, r.conS.peerMsgQueue)
			after, err := ps.MarshalJSON()
			require.NoError(t, err)
			require.Equal(t, before, after)
		})
	}
}

func TestProposalLimitsFollowState(t *testing.T) {
	r := newProposalReceiver(t)
	cs := r.conS
	peer := r.InitPeer(p2pmock.NewPeer(nil))
	ps := peer.Get(types.PeerStateKey).(*PeerState)
	ps.PRS.Height, ps.PRS.Round = 11, 0
	early := proposalEnvelope(peer, 11, 0, 5)
	r.ReceiveEnvelope(early)
	require.Empty(t, cs.peerMsgQueue)
	require.True(t, peer.IsRunning())

	// Simulate installing the state after heights 10 and 11. The higher
	// limit applies only at height 11.
	advance := func(maxBytes int64) {
		next := cs.GetState()
		next.LastBlockHeight = cs.Height
		next.ConsensusParams.Block.MaxBytes = maxBytes
		cs.LastCommit = types.NewVoteSet(next.ChainID, cs.Height, 0, cmtproto.PrecommitType, next.Validators)
		cs.updateToState(next)
	}
	advance(300_000)
	larger := cs.GetState()
	// An earlier valid-block announcement and a duplicate proposal must
	// preserve the parts already tracked for this peer.
	parts := bits.NewBitArray(5)
	parts.SetIndex(0, true)
	ps.ApplyNewValidBlockMessage(&NewValidBlockMessage{
		Height: 11, Round: 0, BlockParts: parts,
		BlockPartSetHeader: types.PartSetHeader{Total: 5, Hash: tmhash.Sum([]byte("parts"))},
	})
	r.ReceiveEnvelope(early)
	r.ReceiveEnvelope(early)
	require.Len(t, cs.peerMsgQueue, 2)
	<-cs.peerMsgQueue
	<-cs.peerMsgQueue
	require.True(t, ps.PRS.Proposal)
	require.True(t, ps.PRS.ProposalBlockParts.GetIndex(0))
	ps.PRS.ProposalPOL = bits.NewBitArray(1)
	before, err := ps.MarshalJSON()
	require.NoError(t, err)

	advance(200_000)
	cs.updateToState(larger) // an obsolete sync update must not undo the decrease
	r.ReceiveEnvelope(early)
	require.True(t, peer.IsRunning())
	require.Empty(t, cs.peerMsgQueue)
	after, err := ps.MarshalJSON()
	require.NoError(t, err)
	require.Equal(t, before, after)
	r.ReceiveEnvelope(proposalEnvelope(peer, 12, 0, 5))
	require.False(t, peer.IsRunning())
	require.Empty(t, cs.peerMsgQueue)
}

func TestProposalLimitsDoNotWaitForConsensusLock(t *testing.T) {
	r := newProposalReceiver(t)
	peer := r.InitPeer(p2pmock.NewPeer(nil))
	msg := proposalEnvelope(peer, 10, 0, 4)
	r.conS.mtx.Lock()
	defer r.conS.mtx.Unlock()
	done := make(chan struct{})
	go func() {
		r.ReceiveEnvelope(msg)
		close(done)
	}()
	select {
	case <-done:
		require.Len(t, r.conS.peerMsgQueue, 1)
	case <-time.After(5 * time.Second):
		t.Fatal("proposal reception blocked on the consensus lock")
	}
}
