package dove

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/luminyra/conc"
	"github.com/luminyra/errs"
	"github.com/luminyra/resil"
)

// Requester sends a request and waits for its reply.
type Requester interface {
	// Request sends req to one responder of the subject that its Topic
	// names and returns the first reply. A reply that carries a handler's
	// error fails with an error matching ErrRemote; no responder fails with
	// one matching ErrNoResponders; and the end of ctx fails with ctx's
	// error. Nothing is retried.
	Request(ctx context.Context, req Message) (Message, error)
}

// Call is a request that a CallReceiver received, awaiting its reply.
type Call interface {
	// Message returns the request.
	Message() Message
	// Reply sends reply to the requester, at most once; the requester may
	// have stopped waiting. A reply larger than the transport carries fails
	// with an error matching ErrTooLarge.
	Reply(ctx context.Context, reply Message) error
}

// CallReceiver supplies the requests addressed to one subject, at most once,
// like a Receiver: a request that arrives while its buffer is full is lost,
// and its requester waits until its context ends.
//
// Once a CallReceiver is closed, by its Close method or by closing its
// RequestBroker, every Receive, including one blocked when it closed,
// returns an error matching io.ErrClosedPipe.
type CallReceiver interface {
	// Receive waits for the next request. An error matching ErrDropped
	// reports requests that the receiver discarded since the previous call.
	Receive(ctx context.Context) (Call, error)
	// Describe returns the receiver's messaging system, subject, as the
	// Topic, and group.
	Describe() SourceInfo
	// As stores a native handle in target.
	As(target any) bool
	// Drain stops new requests from arriving. Receive returns those already
	// buffered and then an error matching io.ErrClosedPipe.
	Drain() error
	// Close discards buffered requests and unblocks Receive.
	Close() error
}

// RequestBroker sends requests to the responders of a subject and waits for
// one reply. Each request's Topic names its subject. Like a DirectBroker it
// stores nothing: a request without a responder fails with ErrNoResponders,
// and one lost on the way leaves its requester waiting until its context ends.
type RequestBroker interface {
	Requester
	// Answer opens a receiver for the requests to subject. Receivers with an
	// empty group each get every request; receivers that share a group get
	// one between them. The requester takes the first reply.
	Answer(subject, group string) (CallReceiver, error)
	// Close closes every receiver and refuses further use.
	Close() error
}

// ReplyHandler answers a request. An error is sent back in place of the
// reply, with its errs.Code and errs.Public, and fails the request with an
// error matching ErrRemote.
type ReplyHandler func(ctx context.Context, req Message) (Message, error)

// Headers of a reply that carries a handler's error, which ReplyError reads.
// The Responder removes them from a successful reply.
const (
	// HeaderError carries the error's message.
	HeaderError = "dove-error"
	// HeaderErrorCode carries the outermost errs.Code of the error.
	HeaderErrorCode = "dove-error-code"
	// HeaderErrorPublic carries the outermost errs.Public of the error.
	HeaderErrorPublic = "dove-error-public"
)

// ErrNoResponders identifies a request that no responder listened to. It
// carries the code DOVE_NO_RESPONDERS and, as a sentinel, no stack trace.
var ErrNoResponders = errs.Sentinel("dove: no responders", errs.Code.Attr("DOVE_NO_RESPONDERS"))

// ErrTooLarge identifies a request or reply larger than the transport
// carries. It carries the code DOVE_TOO_LARGE and, as a sentinel, no stack trace.
var ErrTooLarge = errs.Sentinel("dove: message too large", errs.Code.Attr("DOVE_TOO_LARGE"))

// ErrRemote identifies the error that a responder sent in reply. It carries
// no code of its own, so errs.Code reads the responder's.
var ErrRemote = errs.Sentinel("dove: responder failed")

// remoteError is the error a reply carries. It matches ErrRemote and, for
// the reply that a Responder sends when its reply was too large, ErrTooLarge.
type remoteError struct{ msg, code string }

func (e remoteError) Error() string { return e.msg }

func (e remoteError) Is(target error) bool {
	return target == ErrRemote || (target == ErrTooLarge && e.code == "DOVE_TOO_LARGE")
}

// ReplyError returns the error that a reply carries in its HeaderError
// headers, or nil. The error matches ErrRemote and carries the reply's
// errs.Code and errs.Public. A RequestBroker of your own returns it from
// Request.
func ReplyError(reply Message) error {
	text, ok := reply.Headers[HeaderError]
	if !ok {
		return nil
	}
	code := reply.Headers[HeaderErrorCode]
	var attrs []slog.Attr
	if code != "" {
		attrs = append(attrs, errs.Code.Attr(code))
	}
	if public := reply.Headers[HeaderErrorPublic]; public != "" {
		attrs = append(attrs, errs.Public.Attr(public))
	}
	return errs.Wrap(remoteError{msg: text, code: code}, "", attrs...)
}

// errorReply returns the reply that carries err.
func errorReply(err error) Message {
	text := errorHeader(err.Error())
	if text == "" {
		text = "dove: request failed"
	}
	h := map[string]string{HeaderError: text}
	if code, ok := errs.Code.Outer(err); ok && code != "" {
		h[HeaderErrorCode] = errorHeader(code)
	}
	if public, ok := errs.Public.Outer(err); ok && public != "" {
		h[HeaderErrorPublic] = errorHeader(public)
	}
	return Message{Headers: h}
}

// ResponderConfig controls the handlers of a Responder.
type ResponderConfig struct {
	// Concurrency limits simultaneous handlers. Zero selects one.
	Concurrency int
	// HandlerTimeout bounds the context passed to each handler. Zero selects 30s.
	HandlerTimeout time.Duration
	// Middleware wraps the handler, with the first entry outermost. It sees
	// the request and the handler's error; the reply passes around it.
	Middleware []Middleware
	// OnDrop, when set, receives the number of requests that the receiver
	// discarded, such as to count them in a metric. Drops are also logged.
	OnDrop func(ctx context.Context, n int)
	// Logger receives failures and drops. Nil uses slog.Default.
	Logger *slog.Logger
}

// Responder answers each request of a CallReceiver with a ReplyHandler and
// implements the srv Endpoint method set. A handler error or panic is sent
// back as the reply's error; a reply larger than the transport carries is
// replaced with an error matching ErrTooLarge. Nothing is retried.
//
// Shutdown drains the receiver: it stops new requests, answers those already
// received and waits for running handlers. Close cancels running handlers
// and closes the receiver without waiting; Wait does.
type Responder struct {
	calls        CallReceiver
	h            ReplyHandler
	cfg          ResponderConfig
	info         SourceInfo
	handler      Handler
	draining     atomic.Bool
	done         chan struct{}
	closeCalls   func() error
	mu           sync.Mutex
	started      bool
	stopped      bool
	stopFetch    context.CancelFunc
	stopHandlers context.CancelFunc
	err          error
}

// NewResponder constructs a single-use responder. Start validates the configuration.
func NewResponder(calls CallReceiver, h ReplyHandler, cfg ResponderConfig) *Responder {
	if cfg.Concurrency == 0 {
		cfg.Concurrency = 1
	}
	if cfg.HandlerTimeout == 0 {
		cfg.HandlerTimeout = 30 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	cfg.Middleware = slices.Clone(cfg.Middleware)
	r := &Responder{calls: calls, h: h, cfg: cfg, done: make(chan struct{})}
	r.closeCalls = sync.OnceValue(func() error {
		if calls == nil {
			return nil
		}
		return calls.Close()
	})
	return r
}

type replyKey struct{}

// Start starts receiving and returns after validation.
func (r *Responder) Start(ctx context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.started || r.stopped {
		return errors.New("dove: responder already started or stopped")
	}
	if r.calls == nil || r.h == nil || r.cfg.Concurrency < 1 || r.cfg.HandlerTimeout < 0 {
		return errors.New("dove: invalid responder configuration")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// The chain is built once; each call finds its reply slot in the context.
	h := Handler(func(ctx context.Context, msg Message) error {
		slot, ok := ctx.Value(replyKey{}).(*atomic.Pointer[Message])
		if !ok {
			return errors.New("dove: responder middleware discarded the reply context")
		}
		reply, err := r.h(ctx, msg)
		slot.Store(&reply)
		return err
	})
	for _, m := range slices.Backward(r.cfg.Middleware) {
		if m == nil {
			return errors.New("dove: nil middleware")
		}
		if h = m(h); h == nil {
			return errors.New("dove: middleware returned a nil handler")
		}
	}
	r.handler = h
	r.info = r.calls.Describe()
	base := context.WithoutCancel(ctx)
	fetch, stopFetch := context.WithCancel(base)
	handlers, stopHandlers := context.WithCancel(base)
	r.started = true
	r.stopFetch = stopFetch
	r.stopHandlers = stopHandlers
	go r.run(fetch, handlers)
	return nil
}

func (r *Responder) run(fetch, handlers context.Context) {
	slots := conc.NewSemaphore(int64(r.cfg.Concurrency))
	var wg sync.WaitGroup
	var fatal error
	for failures := 0; slots.Acquire(fetch, 1) == nil; {
		call, err := r.calls.Receive(fetch)
		if err == nil {
			failures = 0
			wg.Go(func() {
				defer slots.Release(1)
				r.answer(handlers, call)
			})
			continue
		}
		slots.Release(1)
		if fetch.Err() != nil {
			break
		}
		if n, ok := DropCount.From(err); ok && errors.Is(err, ErrDropped) {
			r.cfg.Logger.WarnContext(fetch, "requests dropped", "subject", r.info.Topic, "group", r.info.Group, "dropped", n)
			if r.cfg.OnDrop != nil {
				r.cfg.OnDrop(fetch, n)
			}
			continue
		}
		if errors.Is(err, io.ErrClosedPipe) && r.draining.Load() {
			break // Drained: every buffered request has been received.
		}
		if fatalFetch(err) {
			fatal = err
			break
		}
		failures++
		delay := min(resil.Retry{}.Backoff(failures), maxRetryDelay)
		r.cfg.Logger.WarnContext(fetch, "receive failed", "subject", r.info.Topic, "group", r.info.Group,
			"failures", failures, "retry_in", delay, "err", err)
		if waitForRetry(fetch, delay) != nil {
			break
		}
	}
	wg.Wait()
	r.stopHandlers()
	r.err = errors.Join(fatal, r.closeCalls())
	close(r.done)
}

// answer runs the handler for call and sends its reply or error.
func (r *Responder) answer(ctx context.Context, call Call) {
	req := call.Message()
	info := HandlerInfo{System: r.info.System, Topic: r.info.Topic, Group: r.info.Group, MessageID: req.ID, Attempt: 1}
	if info.Topic == "" {
		info.Topic = req.Topic
	}
	var slot atomic.Pointer[Message]
	hctx, cancel := context.WithTimeout(context.WithValue(context.WithValue(ctx, handlerInfoKey{}, info), replyKey{}, &slot), r.cfg.HandlerTimeout)
	var err error
	if recovered := errs.Recover(func() { err = r.handler(hctx, req) }); recovered != nil {
		err = recovered
	}
	cancel()
	var reply Message
	if p := slot.Load(); p != nil {
		reply = *p
	}
	log := r.cfg.Logger.With("subject", info.Topic, "message_id", req.ID, "group", info.Group)
	if err != nil {
		// A coded error is an answer, such as NOT_FOUND; anything else is a fault.
		level := slog.LevelError
		if code, ok := errs.Code.Outer(err); ok && code != "" {
			level = slog.LevelDebug
		}
		log.Log(ctx, level, "request failed", "err", err)
		reply = errorReply(err)
	} else {
		reply.Headers = maps.Clone(reply.Headers)
		delete(reply.Headers, HeaderError)
		delete(reply.Headers, HeaderErrorCode)
		delete(reply.Headers, HeaderErrorPublic)
	}
	if reply.Topic == "" {
		reply.Topic = req.Topic
	}
	sctx := context.WithoutCancel(ctx)
	sendErr := call.Reply(sctx, reply)
	// An error reply can be too large as well, with long headers.
	if sendErr != nil && errors.Is(sendErr, ErrTooLarge) {
		log.ErrorContext(ctx, "reply too large", "err", sendErr)
		tooLarge := errorReply(errs.Wrap(ErrTooLarge, "dove: reply too large"))
		tooLarge.Topic = req.Topic
		sendErr = call.Reply(sctx, tooLarge)
	}
	if sendErr != nil {
		log.ErrorContext(ctx, "reply failed", "err", sendErr)
	}
}

// Wait waits for termination and returns the fatal receiver error, if any.
func (r *Responder) Wait() error { <-r.done; return r.err }

// Shutdown drains the receiver and waits, within ctx, for the requests it
// had buffered and for running handlers.
func (r *Responder) Shutdown(ctx context.Context) error {
	r.mu.Lock()
	if !r.started {
		r.stopLocked()
		r.mu.Unlock()
		return r.err
	}
	r.stopped = true
	drain := r.draining.CompareAndSwap(false, true)
	r.mu.Unlock()
	if drain {
		if err := r.calls.Drain(); err != nil {
			r.cfg.Logger.WarnContext(ctx, "responder drain failed", "subject", r.info.Topic, "group", r.info.Group, "err", err)
			r.stopFetch()
		}
	}
	select {
	case <-r.done:
		return r.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close cancels running handlers and closes the receiver immediately. It
// does not wait for the handlers to return; Wait does.
func (r *Responder) Close() error {
	r.mu.Lock()
	if !r.started {
		r.stopLocked()
		r.mu.Unlock()
		return r.err
	}
	r.stopped = true
	r.stopFetch()
	r.stopHandlers()
	r.mu.Unlock()
	return r.closeCalls()
}

// stopLocked ends a responder that never started. r.mu is held.
func (r *Responder) stopLocked() {
	if !r.stopped {
		r.stopped = true
		r.err = r.closeCalls()
		close(r.done)
	}
}
