package main

import (
	"context"
	"time"
	"errors"
)

type GetterResponse struct {
	Value string
	Err   error
}

type Getter interface {
	Get(ctx context.Context, address, key string) (string, error)
}

func worker(ctx context.Context, getter Getter, address string, key string, resChan chan<- GetterResponse) {

	result, err :=  getter.Get(ctx, address, key)

	resChan <- GetterResponse{Value: result, Err: err}

}

func Get(ctx context.Context, getter Getter, addresses []string, key string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
    defer cancel()

	if len(addresses) == 0 {
		return "", nil
	}

	results := make(chan GetterResponse, len(addresses))

	for _, v := range addresses {
		go worker(ctx, getter, v, key, results)
	}


	for i := 0; i<len(addresses); i++ {
		select {
		case res := <-results:
			if res.Err == nil {
				return res.Value, nil
			}
		case <-ctx.Done():
			return "", context.Canceled
		}

	}

	return "", errors.New("every addresses got error")
}
