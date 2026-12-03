package aggregator

import (
	"testing"

	messages "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/inner/messages"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/middleware"
	qresults "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/querys_results"
)

func TestFinishMergesPartialsIntoOneResult(t *testing.T) {
	worker := &Aggregator[*qresults.SharedWord]{
		outputExchange: middleware.NewMockMiddleware(),
		handler:        &qresults.Q3Result{},
		gatewayPrefix:  "gateway",
	}
	partial := func(words ...string) []byte {
		batch := qresults.NewEmptySharedWordBatch(len(words))
		for _, word := range words {
			batch.Add(&qresults.SharedWord{Word: word})
		}
		body, err := (&qresults.Q3Result{ResultWords: batch}).ToBytes()
		if err != nil {
			t.Fatal(err)
		}
		return body
	}

	outputs, err := worker.finish(1, func(fn func(messages.InnerMsgCode, []byte) error) error {
		for _, body := range [][]byte{partial("zeta", "beta"), partial("alfa")} {
			if err := fn(messages.Q3ResultCode, body); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil || len(outputs) != 1 || outputs[0].Key != "gateway_0" {
		t.Fatalf("unexpected outputs %+v (err %v)", outputs, err)
	}
	result, err := qresults.QueryResultFromBytes(outputs[0].Body)
	if err != nil {
		t.Fatal(err)
	}
	words, err := qresults.Q3ResultFromBytes(result.ResultPayload)
	if err != nil || words.ResultWords.Len() != 3 || words.ResultWords.Items[0].Word != "alfa" {
		t.Errorf("unexpected result %+v (err %v)", words, err)
	}
}
