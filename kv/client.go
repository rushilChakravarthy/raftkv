package kv

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"sync"
	"time"
)

// Dialer delivers a request to a node. An error means no answer came back.
type Dialer interface {
	Execute(ctx context.Context, node int, req Request) (Response, error)
}

const (
	attemptTimeout = time.Second
	retryPause     = 25 * time.Millisecond
)

// Client talks to the cluster, retrying until the context runs out. It may be
// shared between goroutines, but does one request at a time.
type Client struct {
	dialer Dialer
	nodes  []int
	id     string

	mu     sync.Mutex
	seq    uint64
	target int // node to try next, normally the leader
	cursor int // position in nodes, for trying each in turn
}

func NewClient(d Dialer, nodes []int) *Client {
	return &Client{dialer: d, nodes: nodes, id: rand.Text(), target: nodes[0]}
}

// Get returns the key's value and whether the key exists.
func (c *Client) Get(ctx context.Context, key string) (value string, found bool, err error) {
	r, err := c.do(ctx, Request{Op: Get, Key: key})
	return r.Value, r.Found, err
}

func (c *Client) Put(ctx context.Context, key, value string) error {
	_, err := c.do(ctx, Request{Op: Put, Key: key, Value: value})
	return err
}

func (c *Client) Append(ctx context.Context, key, value string) error {
	_, err := c.do(ctx, Request{Op: Append, Key: key, Value: value})
	return err
}

func (c *Client) Delete(ctx context.Context, key string) error {
	_, err := c.do(ctx, Request{Op: Delete, Key: key})
	return err
}

// CompareAndSwap writes value only if the key currently holds expected.
func (c *Client) CompareAndSwap(ctx context.Context, key, expected, value string) (swapped bool, err error) {
	r, err := c.do(ctx, Request{Op: CompareAndSwap, Key: key, Expected: expected, Value: value})
	return r.Swapped, err
}

func (c *Client) do(ctx context.Context, req Request) (Response, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if req.Op != Get {
		// One number per request, NOT per attempt: that is what lets the
		// servers recognise a retry.
		c.seq++
		req.ClientID, req.Seq = c.id, c.seq
	}

	followedHint := false
	lastProblem := errors.New("no attempt made")
	for {
		attempt, cancel := context.WithTimeout(ctx, attemptTimeout)
		resp, err := c.dialer.Execute(attempt, c.target, req)
		cancel()
		switch {
		case err != nil:
			lastProblem = err
		case resp.Status == OK:
			return resp, nil
		case resp.Status == BadRequest || resp.Status == StaleRequest:
			return resp, fmt.Errorf("kv: %v", resp.Status)
		default:
			lastProblem = errors.New(resp.Status.String())
		}

		// Follow a hint at most once in a row. Two confused nodes pointing at
		// each other must not keep us from trying the rest.
		if err == nil && resp.Leader != 0 && resp.Leader != c.target && !followedHint {
			c.target = resp.Leader
			followedHint = true
		} else {
			c.cursor = (c.cursor + 1) % len(c.nodes)
			c.target = c.nodes[c.cursor]
			followedHint = false
		}

		select {
		case <-ctx.Done():
			outcome := ""
			if req.Op != Get {
				outcome = " (the write may or may not have happened)"
			}
			return Response{}, fmt.Errorf("kv: gave up%s: %w; last problem: %v", outcome, ctx.Err(), lastProblem)
		case <-time.After(retryPause):
		}
	}
}
