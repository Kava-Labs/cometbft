package consensus

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/cometbft/cometbft/p2p"
	cmtcons "github.com/cometbft/cometbft/proto/tendermint/consensus"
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
	defer cleanup()
	for _, cs := range css {
		defer func() { require.NoError(t, cs.eventBus.Stop()) }()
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
		defer func() { require.NoError(t, p2p.StopTestSwitch(sw)) }()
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
