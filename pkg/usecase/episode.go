package usecase

import (
	"context"

	"github.com/CyberAgentHack/server-performance-tuning-2026-12/pkg/entity"
	"github.com/CyberAgentHack/server-performance-tuning-2026-12/pkg/errcode"
	"github.com/CyberAgentHack/server-performance-tuning-2026-12/pkg/external"
	"github.com/CyberAgentHack/server-performance-tuning-2026-12/pkg/repository"
	"github.com/aws/aws-xray-sdk-go/xray"
	"golang.org/x/sync/errgroup"
)

type ListEpisodesRequest struct {
	Limit    int
	Offset   int
	SeasonID string
	SeriesID string
}

type ListEpisodesResponse struct {
	Episodes entity.Episodes
	Series   entity.SeriesMulti
	Seasons  entity.Seasons
}

//追加
import (
	"fmt"
	"time"
)
// ListEpisodes の先頭
key := fmt.Sprintf("%v", req)
resp := &ListEpisodesResponse{}
hit, err := u.valkey.Get(ctx, key, resp) // 先に見る
if err != nil {
	return nil, errcode.New(err)
}
if hit {
	return resp, nil
}

func (u *UsecaseImpl) ListEpisodes(ctx context.Context, req *ListEpisodesRequest) (*ListEpisodesResponse, error) {
	ctx, seg := xray.BeginSubsegment(ctx, "usecase.UsecaseImpl#ListEpisodes")
	defer seg.Close(nil)

	params := &repository.ListEpisodesParams{
		Limit:    req.Limit,
		Offset:   req.Offset,
		SeasonID: req.SeasonID,
	}
	episodes, err := u.db.Episode.List(ctx, params)
	if err != nil {
		return nil, errcode.New(err)
	}

	/*ここ直す
	series := make(entity.SeriesMulti, 0, len(episodes))
	for i := range episodes {
		l, err := u.db.Series.Get(ctx, episodes[i].SeriesID)
		if err != nil {
			continue
		}
		series = append(series, l)
	}

	seasons := make(entity.Seasons, 0, len(episodes))
	for i := range episodes {
		if episodes[i].SeasonID == nil {
			continue
		}
		l, err := u.db.Season.Get(ctx, *episodes[i].SeasonID)
		if err != nil {
			continue
		}
		seasons = append(seasons, l)
	}
	*/

	/*修正後*/
	seriesIDs := make([]string, 0, len(episodes))
	seasonIDs := make([]string, 0, len(episodes))
	for _, e := range episodes {
		if e.SeriesID != "" {
			seriesIDs = append(seriesIDs, e.SeriesID)
		}
		if e.SeasonID != nil && *e.SeasonID != "" {
			seasonIDs = append(seasonIDs, *e.SeasonID)
		}
	}

	series, err := u.db.Series.BatchGet(ctx, seriesIDs)
	if err != nil {
		return nil, errcode.New(err)
	}
	seasons, err := u.db.Season.BatchGet(ctx, seasonIDs)
	if err != nil {
		return nil, errcode.New(err)
	}
	// ここまで


	episodeIDs := episodes.IDs()
	/* ここ直す
	ads, err := u.external.ListAds(ctx, episodeIDs)
	if err != nil {
		return nil, errcode.New(err)
	}
	views, err := u.external.ListViews(ctx, episodeIDs)
	if err != nil {
		return nil, errcode.New(err)
	}
	recs, err := u.external.ListRecommendations(ctx, episodeIDs)
	if err != nil {
		return nil, errcode.New(err)
	}
	*/
	// 修正後
	var ads []external.Ad
	var views []external.View
	var recs []external.Recommendation
	g, gctx := errgroup.WithContext(ctx)
	// 3本を同時に呼ぶ
	g.Go(func() (err error) {
		ads, err = u.external.ListAds(gctx, episodeIDs)
		return err
	})
	g.Go(func() (err error) {
		views, err = u.external.ListViews(gctx, episodeIDs)
		return err
	})
	g.Go(func() (err error) {
		recs, err = u.external.ListRecommendations(gctx, episodeIDs)
		return err
	})
	if err := g.Wait(); err != nil { // 3 本とも終わるまで待つ
		return nil, errcode.New(err)
	}
	// 結果を使うのは、Wait の後
	external.MergeIntoEpisodes(episodes, ads, views, recs)

	/* ここ直す
	_ = u.external.SendViewEvents(ctx, episodeIDs)
	*/
	//修正後
	go func() {
	// 待たずに、裏で動かしたい処理
	_ = u.external.SendViewEvents(context.WithoutCancel(ctx), episodeIDs)
	}()
	// この行は、すぐ次へ進む。レスポンスも、すぐ返る

	resp := &ListEpisodesResponse{
		Episodes: episodes,
		Series:   series,
		Seasons:  seasons,
	}
	sanitizeListEpisodes(resp)
	// 追加
	u.valkey.Set(ctx, key, resp, time.Second*10) // 保存
	return resp, nil
}
