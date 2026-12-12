package service

import (
	"context"
	"encoding/json"

	"github.com/rayzerlukas/td-hk-2026/app/rule/condition"
	"github.com/rayzerlukas/td-hk-2026/pkg/twelvedata"
)

// clientData reads a backtest's inputs through the REST client, as a user's
// request: a backtest is answered while someone waits for it.
type clientData struct {
	client *twelvedata.Client
}

// FromClient returns the MarketData served by the Twelve Data REST client.
func FromClient(client *twelvedata.Client) MarketData {
	return clientData{client: client}
}

func (d clientData) Closes(ctx context.Context, symbol string, rows int) (twelvedata.Candles, error) {
	return d.client.TimeSeries(ctx, twelvedata.Interactive, symbol, condition.DailyInterval, rows)
}

func (d clientData) Indicator(ctx context.Context, symbol string, ind *condition.Indicator, rows int) (twelvedata.IndicatorSeries, error) {
	params := make([]twelvedata.Param, len(ind.Params))
	for i, p := range ind.Params {
		params[i] = twelvedata.Param{Name: p.Name, Value: p.Value}
	}
	return d.client.Indicator(ctx, twelvedata.Interactive, ind.Name, symbol, ind.Interval, params, rows)
}

func (d clientData) Document(ctx context.Context, endpoint, symbol string) (json.RawMessage, error) {
	return d.client.Document(ctx, twelvedata.Interactive, endpoint, symbol)
}
