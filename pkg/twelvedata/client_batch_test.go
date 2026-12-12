package twelvedata

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/rayzerlukas/td-hk-2026/pkg/twelvedata/tdtest"
)

// holdCredits stops the limiter from granting, the way a 429 does, and
// returns the function that lets it grant again. A test lets its calls
// gather in between: which of them share a request is then decided by the
// test and not by how fast its goroutines start.
func (f *clientFixture) holdCredits() (release func()) {
	f.limiter.Exhausted()
	until := f.limiter.Stats().PausedUntil
	return func() { f.setClock(until) }
}

// setClock moves the fake clock and has the limiter look at it. A waiter
// learns the time from a timer it sets after it has queued; one that was
// about to set it when the clock moved sets it too late, and on a clock that
// does not run on by itself that timer never fires.
func (f *clientFixture) setClock(at time.Time) {
	f.clock.Set(at)
	f.limiter.Stats()
}

// inFlight is the number of distinct requests callers are waiting for.
func (f *clientFixture) inFlight() int {
	f.client.mu.Lock()
	defer f.client.mu.Unlock()
	return len(f.client.calls)
}

// gathered waits until calls distinct requests wait in batches batches, each
// of which is queued for its one credit.
func (f *clientFixture) gathered(t *testing.T, calls, batches int) {
	t.Helper()
	eventually(t, fmt.Sprintf("%d calls wait in %d batches", calls, batches), func() bool {
		return f.inFlight() == calls && totalWaiting(f.limiter) == batches
	})
}

// answer is how one call ended.
type answer struct {
	symbol string
	bars   []Bar
	rows   []IndicatorRow
	kind   string // the instrument type
	err    error
}

// ask starts one TimeSeries call for the daily candles of each symbol and
// returns the channel their answers arrive on.
func (f *clientFixture) ask(ctx context.Context, class Class, outputsize int, symbols ...string) <-chan answer {
	out := make(chan answer, len(symbols))
	for _, symbol := range symbols {
		go func() {
			candles, err := f.client.TimeSeries(ctx, class, symbol, "1day", outputsize)
			out <- answer{symbol: symbol, bars: candles.Bars, kind: candles.Type, err: err}
		}()
	}
	return out
}

// collect waits for n answers and returns them by symbol.
func collect(t *testing.T, answers <-chan answer, n int) map[string]answer {
	t.Helper()
	out := make(map[string]answer, n)
	for range n {
		select {
		case a := <-answers:
			out[a.symbol] = a
		case <-time.After(10 * time.Second):
			t.Fatalf("only %d of %d calls were answered", len(out), n)
		}
	}
	return out
}

// seriesBody is a daily series of one candle whose close tells symbols apart.
func seriesBody(symbol string, closePrice int) string {
	return fmt.Sprintf(`{"meta":{"symbol":%q,"interval":"1day","type":"Common Stock"},`+
		`"values":[{"datetime":"2026-12-11","close":"%d"}],"status":"ok"}`, symbol, closePrice)
}

// oneBar is the series seriesBody describes.
func oneBar(closePrice int) []Bar {
	return []Bar{{dec(11), float64(closePrice)}}
}

// symbolsOf lists the symbols a request named, in the order it named them.
func symbolsOf(r tdtest.Request) []string {
	return strings.Split(r.Query.Get("symbol"), ",")
}

// batchSizes is the number of symbols of each request, largest first.
func (f *clientFixture) batchSizes() []int {
	var sizes []int
	for _, r := range f.api.Requests() {
		sizes = append(sizes, len(symbolsOf(r)))
	}
	slices.SortFunc(sizes, func(a, b int) int { return b - a })
	return sizes
}

func numbered(prefix string, n int) []string {
	names := make([]string, n)
	for i := range names {
		names[i] = fmt.Sprintf("%s%03d", prefix, i)
	}
	return names
}

// 250 symbols asked for at once cost three credits, and every caller gets
// the candles of its own symbol; asked for again, they cost none.
func TestClientBatchesCallsThatDifferOnlyInTheSymbol(t *testing.T) {
	ctx := context.Background()
	f := newClientFixture(t, 100, openTestCache(t, t.TempDir()))
	symbols := numbered("S", 250)
	for i, symbol := range symbols {
		f.api.Set("/time_series", symbol, tdtest.Answer{Body: seriesBody(symbol, i+1)})
	}
	checkAnswers := func(answers map[string]answer) {
		t.Helper()
		for i, symbol := range symbols {
			if a := answers[symbol]; a.err != nil || !sameBars(a.bars, oneBar(i+1)) || a.kind != "Common Stock" {
				t.Errorf("%s: bars %v of type %q, err %v; want its own candle closing at %d", symbol, a.bars, a.kind, a.err, i+1)
			}
		}
	}

	release := f.holdCredits()
	answers := f.ask(ctx, Interactive, 60, symbols...)
	f.gathered(t, 250, 3)
	release()
	checkAnswers(collect(t, answers, len(symbols)))

	if sizes := f.batchSizes(); !slices.Equal(sizes, []int{100, 100, 50}) {
		t.Errorf("requests carried %v symbols, want 100, 100 and 50", sizes)
	}
	named := map[string]int{}
	for _, r := range f.api.Requests() {
		if want := "/time_series?interval=1day&outputsize=60&symbol=" + strings.Join(symbolsOf(r), "%2C"); r.URL != want {
			t.Errorf("request %s, want %s", r.URL, want)
		}
		for _, symbol := range symbolsOf(r) {
			named[symbol]++
		}
	}
	for _, symbol := range symbols {
		if named[symbol] != 1 {
			t.Errorf("%s was asked for %d times, want once", symbol, named[symbol])
		}
	}
	s := f.client.Stats()
	if s.Requests != 3 || s.Batches != 3 || s.BatchedSymbols != 250 || s.Limiter.Used != 3 {
		t.Errorf("stats = %+v, want 3 requests, all batches, for 250 symbols and 3 credits", s)
	}

	checkAnswers(collect(t, f.ask(ctx, Interactive, 60, symbols...), len(symbols)))
	if s := f.client.Stats(); s.Requests != 3 || s.CacheHits != 250 {
		t.Errorf("after asking again: stats = %+v, want still 3 requests and 250 cache hits", s)
	}
}

// With credits to spare nothing makes a batch wait, so a new batch lingers
// for those who come a moment later.
func TestClientBatchLingersForCallersArrivingTogether(t *testing.T) {
	f := newClientFixture(t, tdtest.RESTCreditLimit, nil)
	f.api.Set("/time_series", "", tdtest.Answer{Body: readTestdata(t, "ts_btc.json")})

	// The second call has to arrive within the linger of the first, which
	// a scheduler under load cannot promise: a pair that missed each other
	// proves nothing, so another pair is tried.
	const attempts = 20
	for i := range attempts {
		before := f.client.Stats()
		first, second := fmt.Sprintf("A%02d", i), fmt.Sprintf("B%02d", i)
		answers := f.ask(context.Background(), Interactive, 60, first)
		eventually(t, "the first call is under way", func() bool {
			return f.inFlight() == 1 || f.client.Stats().Requests > before.Requests
		})
		later := f.ask(context.Background(), Interactive, 60, second)
		for _, ch := range []<-chan answer{answers, later} {
			for symbol, a := range collect(t, ch, 1) {
				if a.err != nil || len(a.bars) != 4 {
					t.Fatalf("%s: %d bars, err %v", symbol, len(a.bars), a.err)
				}
			}
		}
		if after := f.client.Stats(); after.Requests == before.Requests+1 && after.BatchedSymbols == before.BatchedSymbols+2 {
			return
		}
	}
	t.Errorf("in %d attempts a call that came right after another never shared its request", attempts)
}

// A call that nobody joins is sent as the request it always was, and waits
// for nothing but the linger.
func TestClientSendsALoneCallAsAPlainRequest(t *testing.T) {
	f := newClientFixture(t, 100, nil)
	f.api.Set("/time_series", "AAPL", tdtest.Answer{Body: readTestdata(t, "ts_aapl.json")})
	f.api.Set("/earnings", "AAPL", tdtest.Answer{Body: readTestdata(t, "earn_aapl.json")})

	started := time.Now()
	candles, err := f.client.TimeSeries(context.Background(), Background, "AAPL", "1day", 60)
	// The fake clock stands still, so no credit boundary can have helped;
	// the bound itself only has to be far from a minute.
	if elapsed := time.Since(started); err != nil || len(candles.Bars) != 3 || elapsed > 2*time.Second {
		t.Fatalf("TimeSeries: %d bars, err %v, after %v; want 3 bars at once", len(candles.Bars), err, elapsed)
	}
	if _, err := f.client.Document(context.Background(), Background, "earnings", "AAPL"); err != nil {
		t.Fatalf("Document: %v", err)
	}
	var urls []string
	for _, r := range f.api.Requests() {
		urls = append(urls, r.URL)
	}
	want := []string{"/time_series?interval=1day&outputsize=60&symbol=AAPL", "/earnings?symbol=AAPL"}
	if !slices.Equal(urls, want) {
		t.Errorf("requests %v, want %v", urls, want)
	}
	if s := f.client.Stats(); s.Requests != 2 || s.Batches != 0 || s.BatchedSymbols != 0 {
		t.Errorf("stats = %+v, want 2 requests and no batch", s)
	}
}

// Calls share a request only when everything but the symbol is equal:
// the endpoint and every parameter.
func TestClientNeverBatchesAcrossParameters(t *testing.T) {
	ctx := context.Background()
	f := newClientFixture(t, 100, nil)
	f.api.Set("/time_series", "", tdtest.Answer{Body: readTestdata(t, "ts_btc.json")})
	f.api.Set("/rsi", "", tdtest.Answer{Body: readTestdata(t, "rsi_eth.json")})
	f.api.Set("/earnings", "", tdtest.Answer{Body: readTestdata(t, "earn_aapl.json")})
	release := f.holdCredits()

	kinds := []struct {
		shared string // the request without its symbols
		call   func(symbol string) error
	}{
		{"/time_series?interval=1day&outputsize=60", func(symbol string) error {
			_, err := f.client.TimeSeries(ctx, Interactive, symbol, "1day", 60)
			return err
		}},
		{"/time_series?interval=1week&outputsize=60&timezone=UTC", func(symbol string) error {
			_, err := f.client.TimeSeries(ctx, Interactive, symbol, "1week", 60)
			return err
		}},
		{"/time_series?interval=1day&outputsize=61", func(symbol string) error {
			_, err := f.client.TimeSeries(ctx, Interactive, symbol, "1day", 61)
			return err
		}},
		{"/rsi?include_ohlc=true&interval=1day&outputsize=60", func(symbol string) error {
			_, err := f.client.Indicator(ctx, Interactive, "rsi", symbol, "1day", nil, 60)
			return err
		}},
		{"/rsi?include_ohlc=true&interval=1day&outputsize=60&time_period=14", func(symbol string) error {
			_, err := f.client.Indicator(ctx, Interactive, "rsi", symbol, "1day", []Param{{"time_period", "14"}}, 60)
			return err
		}},
		{"/rsi?include_ohlc=true&interval=1day&outputsize=60&time_period=21", func(symbol string) error {
			_, err := f.client.Indicator(ctx, Interactive, "rsi", symbol, "1day", []Param{{"time_period", "21"}}, 60)
			return err
		}},
	}
	symbols := []string{"AAPL", "BTC/USD", "MSFT"}
	// Fundamentals do not batch on the real API: one request per symbol.
	documents := len(symbols)
	results := make(chan error, len(kinds)*len(symbols)+documents)
	for _, kind := range kinds {
		for _, symbol := range symbols {
			go func() { results <- kind.call(symbol) }()
		}
	}
	for _, symbol := range symbols {
		go func() {
			_, err := f.client.Document(ctx, Interactive, "earnings", symbol)
			results <- err
		}()
	}
	f.gathered(t, cap(results), len(kinds)+documents)
	release()
	for range cap(results) {
		if err := <-results; err != nil {
			t.Errorf("call: %v", err)
		}
	}

	seen := map[string]int{}
	for _, r := range f.api.Requests() {
		q := maps.Clone(r.Query)
		q.Del("symbol")
		shared := r.Path + "?" + q.Encode()
		seen[shared]++
		want := len(symbols)
		if r.Path == "/earnings" {
			want = 1
		}
		if got := len(symbolsOf(r)); got != want {
			t.Errorf("request %s names %d symbols, want %d", r.URL, got, want)
		}
	}
	for _, kind := range kinds {
		if seen[kind.shared] != 1 {
			t.Errorf("%d requests like %s, want 1", seen[kind.shared], kind.shared)
		}
	}
	if seen["/earnings?"] != documents || len(f.api.Requests()) != len(kinds)+documents {
		t.Errorf("%d requests, %d of them for earnings; want %d and %d",
			len(f.api.Requests()), seen["/earnings?"], len(kinds)+documents, documents)
	}
}

func TestBatchLimit(t *testing.T) {
	for _, tt := range []struct {
		symbol     string
		outputsize int
		want       int
	}{
		{"AAPL", 1, 100},
		{"AAPL", 60, 100},
		{"AAPL", 400, 100},
		{"AAPL", 401, 99},
		{"BTC/USD", 5000, 8},
		{"AAPL", 40000, 1},
		{"AAPL", 50000, 1},
		{"AAPL", 0, 1},
		{"AAPL,MSFT", 60, 1},
		{"", 60, 1},
	} {
		if got := batchLimit(tt.symbol, tt.outputsize); got != tt.want {
			t.Errorf("batchLimit(%q, %d) = %d, want %d", tt.symbol, tt.outputsize, got, tt.want)
		}
	}
}

// A long series is batched by rows: a 5,000-row warm-up goes 8 symbols at a
// time. A symbol whose name would read as two is never put into a batch.
func TestClientBatchesLongSeriesByRows(t *testing.T) {
	ctx := context.Background()
	f := newClientFixture(t, 100, nil)
	f.api.Set("/time_series", "", tdtest.Answer{Body: readTestdata(t, "ts_btc.json")})
	release := f.holdCredits()

	symbols := append(numbered("S", 20), "X,Y")
	answers := f.ask(ctx, Warmup, 5000, symbols...)
	f.gathered(t, 21, 4)
	release()
	for symbol, a := range collect(t, answers, len(symbols)) {
		// The fake reads "X,Y" as two symbols and answers with an object
		// keyed by them, which is no series: the call still ends, as it did
		// before there were batches.
		if a.err != nil || (len(a.bars) != 4 && symbol != "X,Y") {
			t.Errorf("%s: %d bars, err %v", symbol, len(a.bars), a.err)
		}
	}
	if sizes := f.batchSizes(); !slices.Equal(sizes, []int{8, 8, 4, 2}) {
		t.Errorf("requests carried %v symbols, want 8, 8 and 4, and the name with a comma alone", sizes)
	}
	if s := f.client.Stats(); s.Batches != 3 || s.BatchedSymbols != 20 {
		t.Errorf("stats = %+v, want 3 batches carrying 20 symbols", s)
	}
}

// One request, three outcomes: each symbol gets what a request for it alone
// would have got, and the others are not affected.
func TestClientBatchOutcomesArePerSymbol(t *testing.T) {
	ctx := context.Background()
	f := newClientFixture(t, 100, openTestCache(t, t.TempDir()))
	f.api.Set("/time_series", "AAPL", tdtest.Answer{Body: readTestdata(t, "ts_aapl.json")})
	f.api.Set("/time_series", "MSFT", tdtest.Answer{Body: seriesBody("MSFT", 7)})
	f.api.Set("/time_series", "BAD", tdtest.Answer{Status: 400, Body: readTestdata(t, "bad_param.json")})
	f.api.Set("/time_series", "DOWN", tdtest.Answer{Status: 502, Body: "<html>bad gateway</html>"})
	symbols := []string{"AAPL", "NOPE", "BAD", "DOWN", "MSFT"}

	check := func(answers map[string]answer) {
		t.Helper()
		if a := answers["AAPL"]; a.err != nil || len(a.bars) != 3 {
			t.Errorf("AAPL: %d bars, err %v; want 3 bars", len(a.bars), a.err)
		}
		if a := answers["MSFT"]; a.err != nil || !sameBars(a.bars, oneBar(7)) {
			t.Errorf("MSFT: bars %v, err %v; want one closing at 7", a.bars, a.err)
		}
		if err := answers["NOPE"].err; !errors.Is(err, ErrNoData) {
			t.Errorf("NOPE: %v, want ErrNoData", err)
		}
		var apiErr *APIError
		if err := answers["BAD"].err; !errors.As(err, &apiErr) || apiErr.Code != 400 || !strings.HasPrefix(apiErr.Message, "One or more **period** parameters") {
			t.Errorf("BAD: %v, want *APIError 400 with the API's message", err)
		}
		if err := answers["BAD"].err; err == nil || !strings.Contains(err.Error(), "symbol=BAD:") {
			t.Errorf("BAD: %v, want the error to name the symbol's own request", err)
		}
		if err := answers["DOWN"].err; !errors.As(err, &apiErr) || apiErr.Code != 502 {
			t.Errorf("DOWN: %v, want *APIError 502", err)
		}
	}

	release := f.holdCredits()
	answers := f.ask(ctx, Interactive, 60, symbols...)
	f.gathered(t, len(symbols), 1)
	release()
	check(collect(t, answers, len(symbols)))
	if s := f.client.Stats(); s.Requests != 1 || s.BatchedSymbols != 5 || s.NoData != 1 || s.Errors != 2 {
		t.Errorf("stats = %+v, want 1 request for 5 symbols, 1 no-data answer and 2 errors", s)
	}

	// Data and "no such symbol" were cached under each symbol's own request;
	// the two errors were not, and are asked again.
	release = f.holdCredits()
	answers = f.ask(ctx, Interactive, 60, symbols...)
	f.gathered(t, 2, 1)
	release()
	check(collect(t, answers, len(symbols)))
	reqs := f.api.Requests()
	if len(reqs) != 2 {
		t.Fatalf("%d requests, want 2", len(reqs))
	}
	if again := symbolsOf(reqs[1]); len(again) != 2 || !slices.Contains(again, "BAD") || !slices.Contains(again, "DOWN") {
		t.Errorf("the second request names %v, want only BAD and DOWN", again)
	}
	if s := f.client.Stats(); s.CacheHits != 3 {
		t.Errorf("CacheHits = %d, want 3", s.CacheHits)
	}
}

// The answers the real API gave to requests for several symbols.
func TestClientParsesRealBatchAnswers(t *testing.T) {
	ctx := context.Background()

	t.Run("time series", func(t *testing.T) {
		f := newClientFixture(t, 100, nil)
		f.api.Queue(tdtest.Answer{Body: readTestdata(t, "batch_ts.json")})
		release := f.holdCredits()
		answers := f.ask(ctx, Interactive, 2, "TSLA", "AMZN", "GOOG", "META")
		f.gathered(t, 4, 1)
		release()
		got := collect(t, answers, 4)
		for symbol, want := range map[string][]Bar{
			"TSLA": {{dec(10), 347.87}, {dec(11), 349.17001}},
			"AMZN": {{dec(10), 249.89}, {dec(11), 252.39}},
			"GOOG": {{dec(10), 268.34}, {dec(11), 264.79999}},
			"META": {{dec(10), 649.34003}, {dec(11), 687.34003}},
		} {
			if a := got[symbol]; a.err != nil || !sameBars(a.bars, want) || a.kind != "Common Stock" {
				t.Errorf("%s: bars %v of type %q, err %v; want %v of type Common Stock", symbol, a.bars, a.kind, a.err, want)
			}
		}
		if n := f.requests(); n != 1 {
			t.Errorf("%d requests, want 1", n)
		}
	})

	t.Run("indicator with candles", func(t *testing.T) {
		f := newClientFixture(t, 100, nil)
		f.api.Queue(tdtest.Answer{Body: readTestdata(t, "batch_rsi.json")})
		release := f.holdCredits()
		symbols := []string{"TSLA", "AMZN", "GOOG"}
		answers := make(chan answer, len(symbols))
		for _, symbol := range symbols {
			go func() {
				series, err := f.client.Indicator(ctx, Interactive, "rsi", symbol, "1day", []Param{{"time_period", "14"}}, 2)
				answers <- answer{symbol: symbol, rows: series.Rows, kind: series.Type, err: err}
			}()
		}
		f.gathered(t, 3, 1)
		release()
		got := collect(t, answers, 3)
		for symbol, want := range map[string][]IndicatorRow{
			"TSLA": {{dec(10), map[string]float64{"rsi": 38.074027}, 347.87, true}, {dec(11), map[string]float64{"rsi": 38.60818}, 349.17001, true}},
			"AMZN": {{dec(10), map[string]float64{"rsi": 44.54947}, 249.89, true}, {dec(11), map[string]float64{"rsi": 46.68261}, 252.39, true}},
			"GOOG": {{dec(10), map[string]float64{"rsi": 37.61589}, 268.34, true}, {dec(11), map[string]float64{"rsi": 35.90528}, 264.79999, true}},
		} {
			if a := got[symbol]; a.err != nil || !sameRows(a.rows, want) || a.kind != "Common Stock" {
				t.Errorf("%s: rows %v of type %q, err %v; want %v of type Common Stock", symbol, a.rows, a.kind, a.err, want)
			}
		}
		reqs := f.api.Requests()
		if len(reqs) != 1 || reqs[0].Path != "/rsi" || reqs[0].Query.Get("include_ohlc") != "true" || reqs[0].Query.Get("time_period") != "14" {
			t.Errorf("requests %v, want one for /rsi with candles and the period", reqs)
		}
	})

	// 111 symbols of every kind, one of which the API does not know. The
	// client asks for 100 and then 11; the saved answer has all of them, and
	// each request takes the entries of its own symbols from it.
	t.Run("111 symbols", func(t *testing.T) {
		body := readTestdata(t, "batch_big.json")
		var entries map[string]json.RawMessage
		if err := json.Unmarshal([]byte(body), &entries); err != nil {
			t.Fatalf("testdata: %v", err)
		}
		symbols := make([]string, 0, len(entries))
		for symbol := range entries {
			symbols = append(symbols, symbol)
		}
		f := newClientFixture(t, 100, openTestCache(t, t.TempDir()))
		f.api.Queue(tdtest.Answer{Body: body}, tdtest.Answer{Body: body})
		release := f.holdCredits()
		answers := f.ask(ctx, Background, 60, symbols...)
		f.gathered(t, 111, 2)
		release()
		got := collect(t, answers, len(symbols))

		parsed := 0
		for symbol, a := range got {
			switch {
			case symbol == "NOPE123":
				if !errors.Is(a.err, ErrNoData) {
					t.Errorf("NOPE123: %v, want ErrNoData", a.err)
				}
			case a.err != nil || len(a.bars) != 60:
				t.Errorf("%s: %d bars, err %v; want 60 bars", symbol, len(a.bars), a.err)
			default:
				parsed++
			}
		}
		if parsed != 110 {
			t.Errorf("%d symbols parsed, want 110", parsed)
		}
		for symbol, want := range map[string]struct {
			kind string
			last Bar
		}{
			"AAPL":    {"Common Stock", Bar{dec(11), 338.64999}},
			"SPY":     {"ETF", Bar{dec(11), 705.28998}},
			"BTC/USD": {"Digital Currency", Bar{dec(12), 47692.87}},
			"EUR/USD": {"Physical Currency", Bar{dec(12), 1.07835}},
			"XAU/USD": {"Precious Metal", Bar{dec(12), 3729.09183}},
		} {
			a := got[symbol]
			if a.kind != want.kind || len(a.bars) == 0 || !sameBars(a.bars[len(a.bars)-1:], []Bar{want.last}) {
				t.Errorf("%s: type %q, bars %v; want type %q and the last bar %v", symbol, a.kind, a.bars, want.kind, want.last)
			}
		}
		if sizes := f.batchSizes(); !slices.Equal(sizes, []int{100, 11}) {
			t.Errorf("requests carried %v symbols, want 100 and 11", sizes)
		}

		// Every entry was cached as the answer to its symbol's own request.
		again := collect(t, f.ask(ctx, Background, 60, symbols...), len(symbols))
		for symbol, a := range again {
			if before := got[symbol]; !sameBars(a.bars, before.bars) || a.kind != before.kind || !errors.Is(a.err, before.err) {
				t.Errorf("%s from the cache: %d bars of type %q, err %v; differs from the first answer", symbol, len(a.bars), a.kind, a.err)
			}
		}
		if s := f.client.Stats(); s.Requests != 2 || s.CacheHits != 111 || s.NoData != 1 {
			t.Errorf("stats = %+v, want 2 requests, 111 cache hits and 1 no-data answer", s)
		}
	})
}

// A symbol the answer does not mention is asked for once more, alone. The
// API's spelling of a symbol may differ from the caller's in case.
func TestClientAsksAloneForASymbolMissingFromTheAnswer(t *testing.T) {
	ctx := context.Background()
	f := newClientFixture(t, 100, nil)
	f.api.Set("/time_series", "BBB", tdtest.Answer{Body: seriesBody("BBB", 2)})
	f.api.Set("/time_series", "DDD", tdtest.Answer{Body: seriesBody("DDD", 4)})
	f.api.Queue(tdtest.Answer{Body: `{"AAA":` + seriesBody("AAA", 1) + `,"ccc":` + seriesBody("ccc", 3) + `,"DDD":null}`})
	symbols := []string{"AAA", "BBB", "CCC", "DDD"}

	release := f.holdCredits()
	answers := f.ask(ctx, Interactive, 60, symbols...)
	f.gathered(t, 4, 1)
	release()
	got := collect(t, answers, len(symbols))
	for i, symbol := range symbols {
		if a := got[symbol]; a.err != nil || !sameBars(a.bars, oneBar(i+1)) {
			t.Errorf("%s: bars %v, err %v; want one closing at %d", symbol, a.bars, a.err, i+1)
		}
	}
	var urls []string
	for _, r := range f.api.Requests()[1:] {
		urls = append(urls, r.URL)
	}
	slices.Sort(urls)
	want := []string{"/time_series?interval=1day&outputsize=60&symbol=BBB", "/time_series?interval=1day&outputsize=60&symbol=DDD"}
	if !slices.Equal(urls, want) {
		t.Errorf("after the batch: requests %v, want %v", urls, want)
	}
	if s := f.client.Stats(); s.Requests != 3 || s.Batches != 1 || s.Limiter.Used != 3 {
		t.Errorf("stats = %+v, want 3 requests, one of them a batch, and 3 credits", s)
	}
}

// A request that fails as a whole fails every call in it, the way a single
// request fails, and leaves nothing in the cache.
func TestClientBatchFailsAsAWhole(t *testing.T) {
	symbols := []string{"AAA", "BBB", "CCC"}
	tests := []struct {
		name     string
		answer   tdtest.Answer
		offline  bool
		wantCode int // of the *APIError; 0: any other failure
	}{
		{name: "HTTP 500", answer: tdtest.Answer{Status: 500, Body: `{"code":500,"message":"Internal server error","status":"error"}`}, wantCode: 500},
		{name: "HTTP 502 plain text", answer: tdtest.Answer{Status: 502, Body: "<html>bad gateway</html>"}, wantCode: 502},
		{name: "HTTP 401", answer: tdtest.Answer{Status: 401, Body: `{"code":401,"message":"**apikey** parameter is incorrect","status":"error"}`}, wantCode: 401},
		{name: "HTTP 403", answer: tdtest.Answer{Status: 403, Body: `{"code":403,"message":"not in your plan","status":"error"}`}, wantCode: 403},
		{name: "HTTP 400", answer: tdtest.Answer{Status: 400, Body: readTestdata(t, "bad_param.json")}, wantCode: 400},
		{name: "body 400 with HTTP 200", answer: tdtest.Answer{Body: readTestdata(t, "bad_param.json")}, wantCode: 400},
		{name: "HTTP 200 that is not JSON", answer: tdtest.Answer{Body: "<html>maintenance</html>"}},
		{name: "HTTP 200 that is no object", answer: tdtest.Answer{Body: `[1, 2]`}},
		{name: "network error", offline: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			cache := openTestCache(t, t.TempDir())
			f := newClientFixture(t, 100, cache)
			for i, symbol := range symbols {
				f.api.Set("/time_series", symbol, tdtest.Answer{Body: seriesBody(symbol, i+1)})
			}
			f.api.Queue(tt.answer)
			release := f.holdCredits()
			answers := f.ask(ctx, Interactive, 60, symbols...)
			f.gathered(t, 3, 1)
			if tt.offline {
				// Nothing listens at the address any more.
				f.api.Close()
			}
			release()

			for symbol, a := range collect(t, answers, len(symbols)) {
				var apiErr *APIError
				switch {
				case a.err == nil || errors.Is(a.err, ErrNoData):
					t.Errorf("%s: %v, want a failure", symbol, a.err)
				case tt.wantCode != 0 && (!errors.As(a.err, &apiErr) || apiErr.Code != tt.wantCode):
					t.Errorf("%s: %v, want *APIError %d", symbol, a.err, tt.wantCode)
				case tt.wantCode == 0 && errors.As(a.err, &apiErr):
					t.Errorf("%s: %v, want a failure that is no answer of the API", symbol, a.err)
				}
				if a.err != nil && !strings.Contains(a.err.Error(), "symbol="+symbol+":") {
					t.Errorf("%s: %v, want the error to name the symbol's own request", symbol, a.err)
				}
				key := "/time_series?interval=1day&outputsize=60&symbol=" + symbol
				if _, _, ok, err := cache.Get(ctx, key, f.clock.Now()); ok || err != nil {
					t.Errorf("%s: cached = %v, err %v; a failure must not be cached", symbol, ok, err)
				}
			}
			if s := f.client.Stats(); s.Errors != 3 || s.NoData != 0 {
				t.Errorf("stats = %+v, want 3 failed calls", s)
			}
			if tt.offline {
				return
			}
			if n := f.requests(); n != 1 {
				t.Errorf("%d requests, want 1: nothing is retried", n)
			}
		})
	}
}

// A 404 for a whole batch says only that the API could not read the request.
// Which of the symbols exist is found out by asking for each on its own.
func TestClientAsksForEachSymbolAfterA404ForTheBatch(t *testing.T) {
	ctx := context.Background()
	f := newClientFixture(t, 100, openTestCache(t, t.TempDir()))
	f.api.Set("/time_series", "AAA", tdtest.Answer{Body: seriesBody("AAA", 1)})
	f.api.Set("/time_series", "BBB", tdtest.Answer{Body: seriesBody("BBB", 2)})
	f.api.Set("/time_series", "NOPE", tdtest.Answer{Status: 404, Body: readTestdata(t, "bad_sym.json")})
	f.api.Queue(tdtest.Answer{Status: 404, Body: readTestdata(t, "bad_sym.json")})

	release := f.holdCredits()
	answers := f.ask(ctx, Interactive, 60, "AAA", "BBB", "NOPE")
	f.gathered(t, 3, 1)
	release()
	got := collect(t, answers, 3)
	if a := got["AAA"]; a.err != nil || !sameBars(a.bars, oneBar(1)) {
		t.Errorf("AAA: bars %v, err %v", a.bars, a.err)
	}
	if a := got["BBB"]; a.err != nil || !sameBars(a.bars, oneBar(2)) {
		t.Errorf("BBB: bars %v, err %v", a.bars, a.err)
	}
	if err := got["NOPE"].err; !errors.Is(err, ErrNoData) {
		t.Errorf("NOPE: %v, want ErrNoData", err)
	}
	if sizes := f.batchSizes(); !slices.Equal(sizes, []int{3, 1, 1, 1}) {
		t.Errorf("requests carried %v symbols, want the batch and then each symbol alone", sizes)
	}
	if s := f.client.Stats(); s.Limiter.Used != 4 || s.NoData != 1 || s.Errors != 0 {
		t.Errorf("stats = %+v, want 4 credits, 1 no-data answer and no errors", s)
	}

	// Only the answers to the single requests were cached.
	if _, err := f.client.TimeSeries(ctx, Interactive, "NOPE", "1day", 60); !errors.Is(err, ErrNoData) {
		t.Errorf("NOPE again: %v, want ErrNoData", err)
	}
	if n := f.requests(); n != 4 {
		t.Errorf("%d requests after asking again, want 4", n)
	}
}

// A 429 for a batch stops everything until one second into the next minute;
// then the same batch is sent again, for one more credit.
func TestClientBatchWaitsOutA429(t *testing.T) {
	const perMinute = 10
	ctx := context.Background()
	f := newClientFixture(t, perMinute, nil)
	symbols := numbered("S", 5)
	for i, symbol := range symbols {
		f.api.Set("/time_series", symbol, tdtest.Answer{Body: seriesBody(symbol, i+1)})
	}
	f.api.Queue(tdtest.Answer{Status: http.StatusTooManyRequests, Body: tdtest.Exhausted429})

	release := f.holdCredits()
	answers := f.ask(ctx, Interactive, 60, symbols...)
	f.gathered(t, 5, 1)
	release()
	eventually(t, "the refused batch waits for a credit", func() bool {
		return f.requests() == 1 && totalWaiting(f.limiter) == 1
	})
	refusedAt := f.clock.Now()
	resume := minuteOf(refusedAt).Add(time.Minute + time.Second)
	if s := f.limiter.Stats(); !s.PausedUntil.Equal(resume) {
		t.Fatalf("PausedUntil = %v, want %v", s.PausedUntil, resume)
	}
	for _, at := range []time.Time{minuteOf(refusedAt).Add(time.Minute), resume.Add(-time.Millisecond)} {
		f.setClock(at)
		settle()
		if n := f.requests(); n != 1 {
			t.Fatalf("at %v: %d requests, want none after the 429", at.Format(time.TimeOnly), n)
		}
	}
	f.setClock(resume)

	got := collect(t, answers, len(symbols))
	for i, symbol := range symbols {
		if a := got[symbol]; a.err != nil || !sameBars(a.bars, oneBar(i+1)) {
			t.Errorf("%s: bars %v, err %v", symbol, a.bars, a.err)
		}
	}
	reqs := f.api.Requests()
	if len(reqs) != 2 {
		t.Fatalf("%d requests, want 2", len(reqs))
	}
	if reqs[1].URL != reqs[0].URL || reqs[1].At.Before(resume) {
		t.Errorf("the batch was sent again as %s at %v, want %s no earlier than %v", reqs[1].URL, reqs[1].At, reqs[0].URL, resume)
	}
	for minute, n := range f.api.PerMinute() {
		if n > perMinute {
			t.Errorf("minute %v saw %d requests, budget %d", minute.Format(time.TimeOnly), n, perMinute)
		}
	}
	if s := f.client.Stats(); s.RateLimited != 1 || s.Batches != 2 || s.BatchedSymbols != 10 {
		t.Errorf("stats = %+v, want one 429 and the batch of 5 sent twice", s)
	}
}

// A 429 in one symbol's entry is the same refusal as a 429 for the request:
// nothing is granted before the next minute, and only then is the symbol
// asked for on its own.
func TestClientBatchEntry429WaitsForTheNextMinute(t *testing.T) {
	ctx := context.Background()
	f := newClientFixture(t, 10, nil)
	symbols := numbered("S", 3)
	for i, symbol := range symbols {
		f.api.Set("/time_series", symbol, tdtest.Answer{Body: seriesBody(symbol, i+1)})
	}
	f.api.Set("/time_series", symbols[1], tdtest.Answer{Status: http.StatusTooManyRequests, Body: tdtest.Exhausted429})

	release := f.holdCredits()
	answers := f.ask(ctx, Interactive, 60, symbols...)
	f.gathered(t, 3, 1)
	release()
	eventually(t, "the refused symbol waits for a credit", func() bool {
		return f.requests() == 1 && totalWaiting(f.limiter) == 1
	})
	resume := minuteOf(f.clock.Now()).Add(time.Minute + time.Second)
	if s := f.limiter.Stats(); !s.PausedUntil.Equal(resume) {
		t.Fatalf("PausedUntil = %v, want %v", s.PausedUntil, resume)
	}
	f.setClock(resume.Add(-time.Millisecond))
	settle()
	if n := f.requests(); n != 1 {
		t.Fatalf("%d requests before the next minute, want 1", n)
	}
	f.api.Set("/time_series", symbols[1], tdtest.Answer{Body: seriesBody(symbols[1], 2)})
	f.setClock(resume)

	got := collect(t, answers, len(symbols))
	for i, symbol := range symbols {
		if a := got[symbol]; a.err != nil || !sameBars(a.bars, oneBar(i+1)) {
			t.Errorf("%s: bars %v, err %v", symbol, a.bars, a.err)
		}
	}
	if s := f.client.Stats(); s.RateLimited != 1 || s.Requests != 2 {
		t.Errorf("stats = %+v, want one 429 and two requests", s)
	}
}

// An answer in the shape of a single symbol says nothing about which of the
// batch's symbols it is for, so each is asked for on its own.
func TestClientBatchAnsweredAsOneSymbol(t *testing.T) {
	ctx := context.Background()
	f := newClientFixture(t, 10, nil)
	symbols := []string{"META", "meta"}
	for i, symbol := range symbols {
		f.api.Set("/time_series", symbol, tdtest.Answer{Body: seriesBody(symbol, i+1)})
	}
	f.api.Queue(tdtest.Answer{Body: seriesBody("META", 9)})

	release := f.holdCredits()
	answers := f.ask(ctx, Interactive, 60, symbols...)
	f.gathered(t, 2, 1)
	release()

	got := collect(t, answers, len(symbols))
	for i, symbol := range symbols {
		if a := got[symbol]; a.err != nil || !sameBars(a.bars, oneBar(i+1)) {
			t.Errorf("%s: bars %v, err %v", symbol, a.bars, a.err)
		}
	}
	if n := f.requests(); n != 3 {
		t.Errorf("%d requests, want the batch and one for each symbol", n)
	}
}

func TestClientBatchCancellation(t *testing.T) {
	symbols := numbered("S", 5)
	// start asks for every symbol with a context of its own.
	start := func(f *clientFixture) (cancels []context.CancelFunc, answers []<-chan answer) {
		for _, symbol := range symbols {
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			cancels = append(cancels, cancel)
			answers = append(answers, f.ask(ctx, Interactive, 60, symbol))
		}
		return cancels, answers
	}
	wantCancelled := func(t *testing.T, answers <-chan answer) {
		t.Helper()
		for symbol, a := range collect(t, answers, 1) {
			if !errors.Is(a.err, context.Canceled) {
				t.Errorf("%s: %v, want context.Canceled", symbol, a.err)
			}
		}
	}
	wantCandles := func(t *testing.T, answers <-chan answer) {
		t.Helper()
		for symbol, a := range collect(t, answers, 1) {
			if a.err != nil || len(a.bars) != 4 {
				t.Errorf("%s: %d bars, err %v", symbol, len(a.bars), a.err)
			}
		}
	}

	t.Run("a caller that leaves before the send is not asked for", func(t *testing.T) {
		f := newClientFixture(t, 100, nil)
		f.api.Set("/time_series", "", tdtest.Answer{Body: readTestdata(t, "ts_btc.json")})
		release := f.holdCredits()
		cancels, answers := start(f)
		f.gathered(t, 5, 1)
		cancels[2]()
		wantCancelled(t, answers[2])
		f.gathered(t, 4, 1)
		release()
		for i, ch := range answers {
			if i != 2 {
				wantCandles(t, ch)
			}
		}
		reqs := f.api.Requests()
		if len(reqs) != 1 {
			t.Fatalf("%d requests, want 1", len(reqs))
		}
		if got := symbolsOf(reqs[0]); len(got) != 4 || slices.Contains(got, symbols[2]) {
			t.Errorf("the request names %v, want the four symbols still wanted", got)
		}
	})

	t.Run("a batch everyone has left is not sent", func(t *testing.T) {
		f := newClientFixture(t, 100, nil)
		f.api.Set("/time_series", "", tdtest.Answer{Body: readTestdata(t, "ts_btc.json")})
		release := f.holdCredits()
		cancels, answers := start(f)
		f.gathered(t, 5, 1)
		for i, cancel := range cancels {
			cancel()
			wantCancelled(t, answers[i])
		}
		f.gathered(t, 0, 0)
		release()
		settle()
		if s := f.client.Stats(); s.Requests != 0 || s.Limiter.Used != 0 || f.requests() != 0 {
			t.Errorf("stats = %+v and %d requests received, want no request and no credit spent", s, f.requests())
		}
	})

	t.Run("an answer is cached for a caller that left after the send", func(t *testing.T) {
		cache := openTestCache(t, t.TempDir())
		f := newClientFixture(t, 100, cache)
		gate := make(chan struct{})
		opened := false
		t.Cleanup(func() {
			if !opened {
				close(gate)
			}
		})
		f.api.Set("/time_series", "", tdtest.Answer{Body: readTestdata(t, "ts_btc.json"), Gate: gate})
		release := f.holdCredits()
		cancels, answers := start(f)
		f.gathered(t, 5, 1)
		release()
		eventually(t, "the batch is on the wire", func() bool { return f.requests() == 1 })
		cancels[2]()
		wantCancelled(t, answers[2])
		close(gate)
		opened = true
		for i, ch := range answers {
			if i != 2 {
				wantCandles(t, ch)
			}
		}
		if got := symbolsOf(f.api.Requests()[0]); len(got) != 5 {
			t.Fatalf("the request names %v, want all five symbols", got)
		}

		// The answer was paid for with the symbol in it. Its entry is
		// stored in the batch's own time, not before the others return.
		eventually(t, "the entry nobody waits for is cached", func() bool {
			key := "/time_series?interval=1day&outputsize=60&symbol=" + symbols[2]
			_, _, ok, err := cache.Get(context.Background(), key, f.clock.Now())
			return ok && err == nil
		})
		wantCandles(t, f.ask(context.Background(), Interactive, 60, symbols[2]))
		if s := f.client.Stats(); s.Requests != 1 || s.CacheHits != 1 {
			t.Errorf("stats = %+v, want still 1 request and 1 cache hit", s)
		}
	})
}

// A batch waits for its credit at the class of its most urgent caller.
func TestClientBatchTakesTheHighestClass(t *testing.T) {
	ctx := context.Background()
	f := newClientFixture(t, 100, nil)
	f.api.Set("/time_series", "", tdtest.Answer{Body: readTestdata(t, "ts_btc.json")})
	release := f.holdCredits()

	prefetch := f.ask(ctx, Background, 60, "AAA", "BBB")
	eventually(t, "the prefetch waits", func() bool {
		return f.inFlight() == 2 && f.limiter.Stats().Waiting[Background] == 1
	})
	user := f.ask(ctx, Interactive, 60, "CCC")
	eventually(t, "the wait moves to the user's class", func() bool {
		w := f.limiter.Stats().Waiting
		return f.inFlight() == 3 && w[Interactive] == 1 && w[Background] == 0
	})
	release()
	for _, a := range collect(t, prefetch, 2) {
		if a.err != nil {
			t.Errorf("%s: %v", a.symbol, a.err)
		}
	}
	for _, a := range collect(t, user, 1) {
		if a.err != nil {
			t.Errorf("%s: %v", a.symbol, a.err)
		}
	}
	if sizes := f.batchSizes(); !slices.Equal(sizes, []int{3}) {
		t.Errorf("requests carried %v symbols, want one request for all three", sizes)
	}
}
