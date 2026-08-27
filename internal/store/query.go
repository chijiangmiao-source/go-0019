package store

import (
	"context"

	"geo-link-key-rotation-control/internal/model"
)

// RotationView assembles safe persisted status without exposing signatures/shards.
func (s *Store) RotationView(ctx context.Context, proposalID string) (model.RotationView, error) {
	proposal, err := s.GetProposal(ctx, proposalID)
	if err != nil {
		return model.RotationView{}, err
	}
	progress, err := s.DispatchProgress(ctx, proposalID)
	if err != nil {
		return model.RotationView{}, err
	}
	aggregate, err := s.GetAggregate(ctx, proposalID)
	if err != nil {
		return model.RotationView{}, err
	}
	frozen, err := s.GetFrozen(ctx, proposalID)
	if err != nil {
		return model.RotationView{}, err
	}
	proposal.Signature = ""
	for index := range proposal.Groups {
		proposal.Groups[index].ShardReference = ""
	}
	return model.RotationView{Proposal: proposal, Dispatch: progress,
		Aggregate: aggregate, Frozen: frozen}, nil
}

// VerifyPublishedResults re-reads all immutable rows and checks content digests.
func (s *Store) VerifyPublishedResults(ctx context.Context) error {
	rows, err := s.db.QueryContext(ctx, "SELECT epoch FROM epoch_results ORDER BY epoch")
	if err != nil {
		return err
	}
	defer rows.Close()
	var epochs []int64
	for rows.Next() {
		var epoch int64
		if err := rows.Scan(&epoch); err != nil {
			return err
		}
		epochs = append(epochs, epoch)
	}
	for _, epoch := range epochs {
		if _, err := s.GetResult(ctx, epoch); err != nil {
			return err
		}
	}
	return nil
}
