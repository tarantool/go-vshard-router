package vshard_router //nolint:revive

import (
	"bytes"
	"context"
	"fmt"
	"time"

	"github.com/tarantool/go-tarantool/v3"
	"github.com/tarantool/go-tarantool/v3/pool"
	"github.com/vmihailenco/msgpack/v5"
	"github.com/vmihailenco/msgpack/v5/msgpcode"
)

// --------------------------------------------------------------------------------
// -- API
// --------------------------------------------------------------------------------

type VshardMode string

const (
	ReadMode  VshardMode = "read"
	WriteMode VshardMode = "write"

	// callTimeoutDefault is a default timeout when no timeout is provided
	callTimeoutDefault = 500 * time.Millisecond
)

func (c VshardMode) String() string {
	return string(c)
}

type vshardStorageCallResponseProto struct {
	AssertError *assertError            // not nil if there is assert error
	VshardError *StorageCallVShardError // not nil if there is vshard response
	CallResp    VshardRouterCallResp
}

func (r *vshardStorageCallResponseProto) DecodeMsgpack(d *msgpack.Decoder) error {
	/* vshard.storage.call(func) response has the next 4 possbile formats:
	See: https://github.com/tarantool/vshard/blob/dfa2cc8a2aff221d5f421298851a9a229b2e0434/vshard/storage/init.lua#L3130
	1. vshard error has occurred:
		array[nil, vshard_error]
	2. User method has finished with some error:
		array[false, assert error]
	3. User mehod has finished successfully
		a) but has not returned anything
			array[true]
		b) has returned 1 element
			array[true, elem1]
		c) has returned 2 element
			array[true, elem1, elem2]
		d) has returned 3 element
			array[true, elem1, elem2, elem3]
	*/

	// Ensure it is an array and get array len for protocol violation check
	respArrayLen, err := d.DecodeArrayLen()
	if err != nil {
		return err
	}

	if respArrayLen <= 0 {
		return fmt.Errorf("protocol violation: invalid array length: %d", respArrayLen)
	}

	// we need peek code to make our check faster than decode interface
	// later we will check if code nil or bool
	code, err := d.PeekCode()
	if err != nil {
		return err
	}

	// this is storage error
	if code == msgpcode.Nil {
		err = d.DecodeNil()
		if err != nil {
			return err
		}

		if respArrayLen != 2 {
			return fmt.Errorf("protocol violation: length is %d on vshard error case", respArrayLen)
		}

		var vshardError StorageCallVShardError

		err = d.Decode(&vshardError)
		if err != nil {
			return fmt.Errorf("failed to decode storage vshard error: %w", err)
		}

		r.VshardError = &vshardError

		return nil
	}

	isVShardRespOk, err := d.DecodeBool()
	if err != nil {
		return err
	}

	if !isVShardRespOk {
		// that means we have an assert errors and response is not ok
		if respArrayLen != 2 {
			return fmt.Errorf("protocol violation: length is %d on assert error case", respArrayLen)
		}

		var assertError assertError
		err = d.Decode(&assertError)
		if err != nil {
			return fmt.Errorf("failed to decode storage assert error: %w", err)
		}

		r.AssertError = &assertError

		return nil
	}

	// isVShardRespOk is true
	buf := bytes.NewBuffer(nil)

	switch outputLen := respArrayLen - 1; {
	case outputLen < 16:
		// This way of encoding len for msgpack array works only for len < 16.
		// The case when len >= 16 is not possible currently, since it is limited by 3
		// due to lua vshard storage implementation. See:
		// https://github.com/tarantool/vshard/blob/76b3ad19b539150bf597a5ffec91b97758b69a00/vshard/storage/init.lua#L3168
		// However, it may change over time, so we should be ready to this.
		err = buf.WriteByte(msgpcode.FixedArrayLow | byte(outputLen))
		if err != nil {
			return fmt.Errorf("can't buf.WriteByte to encode outputLen: %w", err)
		}
	default:
		return fmt.Errorf("unexpected outputLen: %d", outputLen)
	}

	_, err = buf.ReadFrom(d.Buffered())
	if err != nil {
		return fmt.Errorf("can't buf.ReadFrom: %w", err)
	}

	r.CallResp.buf = buf

	return nil
}

type assertError struct {
	Code     int    `msgpack:"code"`
	BaseType string `msgpack:"base_type"`
	Type     string `msgpack:"type"`
	Message  string `msgpack:"message"`
	Trace    any    `msgpack:"trace"`
}

func (s assertError) Error() string {
	// Just print struct as is, use hack with alias type to avoid recursion:
	// %v attempts to call Error() method for s, which is recursion.
	// This alias doesn't have method Error().
	type alias assertError
	return fmt.Sprintf("%+v", alias(s))
}

type StorageCallVShardError struct {
	BucketID uint64 `msgpack:"bucket_id"`
	Reason   string `msgpack:"reason"`
	Code     int    `msgpack:"code"`
	Type     string `msgpack:"type"`
	Message  string `msgpack:"message"`
	Name     string `msgpack:"name"`
	// These 3 fields below are send as string by vshard storage, so we decode them into string, not uuid.UUID type
	// Example: 00000000-0000-0002-0002-000000000000
	MasterUUID     string `msgpack:"master"`
	ReplicasetUUID string `msgpack:"replicaset"`
	ReplicaUUID    string `msgpack:"replica"`
	Destination    string `msgpack:"destination"`
}

func (s StorageCallVShardError) Error() string {
	// Just print struct as is, use hack with alias type to avoid recursion:
	// %v attempts to call Error() method for s, which is recursion.
	// This alias doesn't have method Error().
	type alias StorageCallVShardError
	return fmt.Sprintf("%+v", alias(s))
}

type CallOpts struct {
	Timeout time.Duration
	// RouteRetryPause is a pause before the next attempt of r.Route request
	// if the previous one fails. The default is 0, which corresponds
	// to the lua router behavior: there is no pause in this case.
	RouteRetryPause time.Duration
}

// CallMode is a type to represent call mode for Router.Call method.
type CallMode int

const (
	// CallModeRO sets a read-only mode for Router.Call.
	CallModeRO CallMode = iota
	// CallModeRW sets a read-write mode for Router.Call.
	CallModeRW
	// CallModeRE acts like CallModeRO
	// with preference for a replica rather than a master.
	// This mode is not supported yet.
	CallModeRE
	// CallModeBRO acts like CallModeRO with balancing.
	CallModeBRO
	// CallModeBRE acts like CallModeRO with balancing
	// and preference for a replica rather than a master.
	CallModeBRE
)

// VshardRouterCallResp represents a response from Router.Call[XXX] methods.
type VshardRouterCallResp struct {
	buf *bytes.Buffer
}

// Get returns a response from user defined function as []any.
func (r VshardRouterCallResp) Get() ([]any, error) {
	var result []any
	err := r.GetTyped(&result)

	return result, err
}

// GetTyped decodes a response from user defined function into custom values.
func (r VshardRouterCallResp) GetTyped(result any) error {
	return msgpack.Unmarshal(r.buf.Bytes(), result)
}

// replicasetByDestination returns the replicaset a vshard error names as the
// destination of a bucket, or nil if the view has none. vshard names it by the
// replicaset name since Tarantool 3.0 and by the replicaset UUID before.
func (v routerView) replicasetByDestination(destination string) *Replicaset {
	if rs := v.replicasets[destination]; rs != nil {
		return rs
	}

	for _, rs := range v.replicasets {
		if rs.info.UUID.String() == destination {
			return rs
		}
	}

	return nil
}

// Call calls the function identified by 'fnc' on the shard storing the bucket identified by 'bucket_id'.
func (r *Router) Call(ctx context.Context, bucketID uint64, mode CallMode,
	fnc string, args any, opts CallOpts) (VshardRouterCallResp, error) {
	const vshardStorageClientCall = "vshard.storage.call"

	maxBucketID := r.getRouteMap().maxBucketID()
	if !isValidBucketID(bucketID, maxBucketID) {
		return VshardRouterCallResp{}, fmt.Errorf("bucket id is out of range: %d (valid range 1..%d)", bucketID, maxBucketID)
	}

	var poolMode pool.Mode
	var vshardMode VshardMode

	switch mode {
	case CallModeRO:
		poolMode, vshardMode = pool.ModeRO, ReadMode
	case CallModeRW:
		poolMode, vshardMode = pool.ModeRW, WriteMode
	case CallModeRE:
		// poolMode, vshardMode = pool.ModePreferRO, ReadMode
		// since go-tarantool always use balance=true politic,
		// we can't support this case until: https://github.com/tarantool/go-tarantool/issues/400
		return VshardRouterCallResp{}, fmt.Errorf("mode CallModeRE is not supported yet")
	case CallModeBRO:
		poolMode, vshardMode = pool.ModeAny, ReadMode
	case CallModeBRE:
		poolMode, vshardMode = pool.ModePreferRO, ReadMode
	default:
		return VshardRouterCallResp{}, fmt.Errorf("unknown CallMode(%d)", mode)
	}

	timeout := callTimeoutDefault
	if opts.Timeout > 0 {
		timeout = opts.Timeout
	}

	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	tntReq := tarantool.NewCallRequest(vshardStorageClientCall).
		Context(ctx).
		Args([]any{
			bucketID,
			vshardMode,
			fnc,
			args,
		})

	requestStartTime := time.Now()

	var err error

	for {
		if spent := time.Since(requestStartTime); spent > timeout {
			r.log().DebugContext(ctx, "Return result on timeout", "spent", spent, "timeout", timeout)
			if err == nil {
				err = fmt.Errorf("cant get call cause call impl timeout")
			}

			return VshardRouterCallResp{}, err
		}

		// Re-read the router state on every attempt: the topology or the route
		// map may have changed since the previous one.
		view := r.view()

		var rs *Replicaset

		rs, err = view.route(ctx, bucketID)
		if err != nil {
			r.metrics().RetryOnCall("bucket_resolve_error")

			// this error will be returned to a caller in case of timeout
			err = fmt.Errorf("cant resolve bucket %d: %w", bucketID, err)

			// The lua vshard router just yields here and retires, no pause is applied.
			// But without a pause we may have few problems, see: https://github.com/tarantool/go-vshard-router/issues/66.
			if opts.RouteRetryPause > 0 {
				time.Sleep(opts.RouteRetryPause)
			}

			continue
		}

		r.log().InfoContext(ctx, "Try call on replicaset", "function", fnc, "replicaset", rs.info.Name, "bucket_id", bucketID)

		storageCallResponse := vshardStorageCallResponseProto{}

		singleRequestStartTime := time.Now()
		future := rs.conn.Do(tntReq, poolMode)
		err = future.GetTyped(&storageCallResponse)
		future.Release()
		singleRequestDuration := time.Since(singleRequestStartTime)
		if err != nil {
			// The request may have reached the storage and timed out there, so
			// report it: a slow or unreachable replicaset must show up.
			r.metrics().RequestDuration(singleRequestDuration, fnc, rs.info.Name, false, false)
			return VshardRouterCallResp{}, fmt.Errorf("got error on future.GetTyped(): %w", err)
		}

		r.log().DebugContext(ctx, "Got call result response data", "response", storageCallResponse)

		if storageCallResponse.AssertError != nil {
			// Request has failed with assert error, but do request has been performed.
			r.metrics().RequestDuration(singleRequestDuration, fnc, rs.info.Name, false, false)
			return VshardRouterCallResp{}, fmt.Errorf("%s: %s failed: %+v", vshardStorageClientCall, fnc, storageCallResponse.AssertError)
		}

		if storageCallResponse.VshardError != nil {
			// Request has failed with vshard error, but do request has been performed.
			r.metrics().RequestDuration(singleRequestDuration, fnc, rs.info.Name, false, false)

			vshardError := storageCallResponse.VshardError

			switch vshardError.Name {
			case VShardErrNameWrongBucket, VShardErrNameBucketIsLocked, VShardErrNameTransferIsInProgress:
				// We reproduce here behavior in https://github.com/tarantool/vshard/blob/0.1.34/vshard/router/init.lua#L667
				view.routes.store(bucketID, nil)

				destination := vshardError.Destination
				if destination != "" {
					var loggedOnce bool
					for {
						if destinationRs := view.replicasetByDestination(destination); destinationRs != nil {
							view.routes.store(bucketID, destinationRs)
							break
						}

						if !loggedOnce {
							r.log().WarnContext(ctx, "Replicaset was not found, but received from storage as destination - "+
								"please update configuration", "destination", destination)
							loggedOnce = true
						}

						const defaultPoolingPause = 50 * time.Millisecond
						time.Sleep(defaultPoolingPause)

						if spent := time.Since(requestStartTime); spent > timeout {
							return VshardRouterCallResp{}, vshardError
						}

						// The destination may have been added to the topology meanwhile.
						view = r.view()
					}
				}

				// retry for VShardErrNameWrongBucket, VShardErrNameBucketIsLocked, VShardErrNameTransferIsInProgress

				r.metrics().RetryOnCall("bucket_migrate")

				r.log().DebugContext(ctx, "Retrying cause got vshard error", "function", fnc, "error", vshardError)

				// this vshardError will be returned to a caller in case of timeout
				err = vshardError
				continue
			case VShardErrNameNonMaster:
				// vshard.storage has returned NON_MASTER error, lua vshard router updates info about master in this case:
				// See: https://github.com/tarantool/vshard/blob/b6fdbe950a2e4557f05b83bd8b846b126ec3724e/vshard/router/init.lua#L704.
				// Since we use go-tarantool library, and go-tarantool library doesn't provide API to update info about current master,
				// we just return this error as is.
				return VshardRouterCallResp{}, vshardError
			default:
				return VshardRouterCallResp{}, vshardError
			}
		}

		// Request has succeeded, do request has been performed too.
		r.metrics().RequestDuration(singleRequestDuration, fnc, rs.info.Name, true, false)

		return storageCallResponse.CallResp, nil
	}
}

// CallRO is an alias for Call with CallModeRO.
func (r *Router) CallRO(ctx context.Context, bucketID uint64,
	fnc string, args any, opts CallOpts) (VshardRouterCallResp, error) {
	return r.Call(ctx, bucketID, CallModeRO, fnc, args, opts)
}

// CallRW is an alias for Call with CallModeRW.
func (r *Router) CallRW(ctx context.Context, bucketID uint64,
	fnc string, args any, opts CallOpts) (VshardRouterCallResp, error) {
	return r.Call(ctx, bucketID, CallModeRW, fnc, args, opts)
}

// CallRE is an alias for Call with CallModeRE.
func (r *Router) CallRE(ctx context.Context, bucketID uint64,
	fnc string, args any, opts CallOpts) (VshardRouterCallResp, error) {
	return r.Call(ctx, bucketID, CallModeRE, fnc, args, opts)
}

// CallBRO is an alias for Call with CallModeBRO.
func (r *Router) CallBRO(ctx context.Context, bucketID uint64,
	fnc string, args any, opts CallOpts) (VshardRouterCallResp, error) {
	return r.Call(ctx, bucketID, CallModeBRO, fnc, args, opts)
}

// CallBRE is an alias for Call with CallModeBRE.
func (r *Router) CallBRE(ctx context.Context, bucketID uint64,
	fnc string, args any, opts CallOpts) (VshardRouterCallResp, error) {
	return r.Call(ctx, bucketID, CallModeBRE, fnc, args, opts)
}

// RouterMapCallRWOptions sets options for RouterMapCallRW.
type RouterMapCallRWOptions struct {
	// Timeout defines timeout for RouterMapCallRW.
	Timeout time.Duration
}

type storageMapResponseProto[T any] struct {
	ok    bool
	value T
	err   StorageCallVShardError
}

func (r *storageMapResponseProto[T]) DecodeMsgpack(d *msgpack.Decoder) error {
	// proto for 'storage_map' method
	// https://github.com/tarantool/vshard/blob/8d299bfecff8bc656056658350ad48c829f9ad3f/vshard/storage/init.lua#L3158
	respArrayLen, err := d.DecodeArrayLen()
	if err != nil {
		return err
	}

	if respArrayLen <= 0 {
		return fmt.Errorf("protocol violation: invalid array length: %d", respArrayLen)
	}

	code, err := d.PeekCode()
	if err != nil {
		return err
	}

	if code == msgpcode.Nil {
		err = d.DecodeNil()
		if err != nil {
			return err
		}

		if respArrayLen != 2 {
			return fmt.Errorf("protocol violation: length is %d on vshard error case", respArrayLen)
		}

		err = d.Decode(&r.err)
		if err != nil {
			return fmt.Errorf("failed to decode storage vshard error: %w", err)
		}

		return nil
	}

	isOk, err := d.DecodeBool()
	if err != nil {
		return err
	}

	if !isOk {
		return fmt.Errorf("protocol violation: isOk=false")
	}

	switch respArrayLen {
	case 1:
		break
	case 2:
		err = d.Decode(&r.value)
		if err != nil {
			return fmt.Errorf("can't decode value %T: %w", r.value, err)
		}
	default:
		return fmt.Errorf("protocol violation: invalid array length when no vshard error: %d", respArrayLen)
	}

	r.ok = true

	return nil
}

type storageRefResponseProto struct {
	err         error
	bucketCount uint64
}

func (r *storageRefResponseProto) DecodeMsgpack(d *msgpack.Decoder) error {
	respArrayLen, err := d.DecodeArrayLen()
	if err != nil {
		return err
	}

	if respArrayLen <= 0 {
		return fmt.Errorf("protocol violation: invalid array length: %d", respArrayLen)
	}

	code, err := d.PeekCode()
	if err != nil {
		return err
	}

	if code == msgpcode.Nil {
		err = d.DecodeNil()
		if err != nil {
			return err
		}

		if respArrayLen != 2 {
			return fmt.Errorf("protocol violation: length is %d on error case", respArrayLen)
		}

		// The possible variations of error here are fully unknown yet for us, e.g:
		// vshard error, assert error or some other type of error. So this question requires research.
		// So we do not decode it to some known error format, because we don't use it anyway.
		decodedError, err := d.DecodeInterface()
		if err != nil {
			return err
		}

		// convert empty interface into error
		r.err = fmt.Errorf("%v", decodedError)

		return nil
	}

	r.bucketCount, err = d.DecodeUint64()
	if err != nil {
		return err
	}

	return nil
}

type replicasetFuture struct {
	// replicaset name
	name   string
	future tarantool.Future
}

// RouterMapCallRW is a consistent Map-Reduce. The given function is called on all masters in the
// cluster with a guarantee that in case of success it was executed with all
// buckets being accessible for reads and writes.
// T is a return type of user defined function 'fnc'.
// We define it as a distinct function, not a Router method, because golang limitations,
// see: https://github.com/golang/go/issues/49085.
func RouterMapCallRW[T any](r *Router, ctx context.Context,
	fnc string, args any, opts RouterMapCallRWOptions,
) (map[string]T, error) {
	const vshardStorageServiceCall = "vshard.storage._call"
	const rsNameUndefined = ""

	timeout := callTimeoutDefault
	if opts.Timeout > 0 {
		timeout = opts.Timeout
	}

	timeStart := time.Now()
	refID := r.refID.Add(1)

	nameToReplicasetRef := r.getNameToReplicaset()

	//nolint:contextcheck // The map-call context is already canceled here.
	defer func() {
		// Call function "storage_unref" if map_callrw is failed or successed.
		// A future with no context is only reaped by the connection's own
		// Timeout, which is off by default.
		unrefCtx, unrefCancel := context.WithTimeout(context.Background(), timeout)

		storageUnrefReq := tarantool.NewCallRequest(vshardStorageServiceCall).
			Context(unrefCtx).
			Args([]any{"storage_unref", refID})

		unrefFutures := make([]tarantool.Future, 0, len(nameToReplicasetRef))
		for _, rs := range nameToReplicasetRef {
			unrefFutures = append(unrefFutures, rs.conn.Do(storageUnrefReq, pool.ModeRW))
		}

		go func() {
			defer unrefCancel()

			for _, future := range unrefFutures {
				<-future.WaitChan()
				future.Release()
			}
		}()
	}()

	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// ref stage

	storageRefReq := tarantool.NewCallRequest(vshardStorageServiceCall).
		Context(ctx).
		Args([]any{"storage_ref", refID, timeout.Seconds()})

	var rsFutures = make([]replicasetFuture, 0, len(nameToReplicasetRef))

	// Futures must finish before Release can return them to the pool.
	defer func() {
		for _, rsFuture := range rsFutures {
			if rsFuture.future != nil {
				future := rsFuture.future
				waitChan := future.WaitChan()
				go func() {
					<-waitChan
					future.Release()
				}()
			}
		}
	}()

	// ref stage: send concurrent ref requests
	for name, rs := range nameToReplicasetRef {
		rsFutures = append(rsFutures, replicasetFuture{
			name:   name,
			future: rs.conn.Do(storageRefReq, pool.ModeRW),
		})
	}

	// ref stage: get their responses
	var totalBucketCount uint64
	// proto for 'storage_ref' method:
	// https://github.com/tarantool/vshard/blob/dfa2cc8a2aff221d5f421298851a9a229b2e0434/vshard/storage/init.lua#L3137
	for i, rsFuture := range rsFutures {
		var storageRefResponse storageRefResponseProto

		err := rsFuture.future.GetTyped(&storageRefResponse)
		rsFuture.future.Release()
		rsFutures[i].future = nil
		if err != nil {
			return nil, fmt.Errorf("rs {%s} storage_ref err: %v", rsFuture.name, err)
		}

		if storageRefResponse.err != nil {
			return nil, fmt.Errorf("storage_ref failed on %v: %v", rsFuture.name, storageRefResponse.err)
		}

		totalBucketCount += storageRefResponse.bucketCount
	}

	if totalBucketCount != r.cfg.TotalBucketCount {
		return nil, fmt.Errorf("total bucket count got %d, expected %d", totalBucketCount, r.cfg.TotalBucketCount)
	}

	// map stage

	storageMapReq := tarantool.NewCallRequest(vshardStorageServiceCall).
		Context(ctx).
		Args([]any{"storage_map", refID, fnc, args})

	// reuse the same slice again
	rsFutures = rsFutures[0:0]

	// map stage: send concurrent map requests
	for name, rs := range nameToReplicasetRef {
		rsFutures = append(rsFutures, replicasetFuture{
			name:   name,
			future: rs.conn.Do(storageMapReq, pool.ModeRW),
		})
	}

	// map stage: get their responses
	nameToResult := make(map[string]T)
	for i, rsFuture := range rsFutures {
		storageMapResponse := storageMapResponseProto[T]{}

		err := rsFuture.future.GetTyped(&storageMapResponse)
		rsFuture.future.Release()
		rsFutures[i].future = nil
		if err != nil {
			return nil, fmt.Errorf("rs {%s} storage_map err: %v", rsFuture.name, err)
		}

		if !storageMapResponse.ok {
			return nil, fmt.Errorf("storage_map failed on %v: %+v", rsFuture.name, storageMapResponse.err)
		}

		nameToResult[rsFuture.name] = storageMapResponse.value
	}

	r.metrics().RequestDuration(time.Since(timeStart), fnc, rsNameUndefined, true, true)

	return nameToResult, nil
}

// RouteAll return map of all replicasets.
func (r *Router) RouteAll() map[string]*Replicaset {
	nameToReplicasetRef := r.getNameToReplicaset()

	// Do not expose the original map to prevent unauthorized modification.
	return copyMap(nameToReplicasetRef)
}
