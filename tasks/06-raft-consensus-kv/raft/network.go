package raft

import (
	"bytes"
	"encoding/gob"
	"math/rand"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// ClientEnd is an RPC client endpoint managed by Network.
type ClientEnd struct {
	endname any
	ch      chan reqMsg
	done    chan struct{}
}

type reqMsg struct {
	endname  any
	svcMeth  string
	argsType reflect.Type
	args     []byte
	replyCh  chan replyMsg
}

type replyMsg struct {
	ok    bool
	reply []byte
}

// Call sends an RPC request and waits for a reply. Returns false on network drop/disconnect.
func (e *ClientEnd) Call(svcMeth string, args any, reply any) bool {
	var qb bytes.Buffer
	enc := gob.NewEncoder(&qb)
	if err := enc.Encode(args); err != nil {
		panic(err)
	}
	req := reqMsg{
		endname:  e.endname,
		svcMeth:  svcMeth,
		argsType: reflect.TypeOf(args),
		args:     qb.Bytes(),
		replyCh:  make(chan replyMsg, 1),
	}

	select {
	case e.ch <- req:
	case <-e.done:
		return false
	}

	select {
	case rep := <-req.replyCh:
		if !rep.ok {
			return false
		}
		rb := bytes.NewBuffer(rep.reply)
		dec := gob.NewDecoder(rb)
		if err := dec.Decode(reply); err != nil {
			panic(err)
		}
		return true
	case <-e.done:
		return false
	}
}

// Network simulates an unreliable, partitionable, reordering RPC network.
type Network struct {
	mu             sync.Mutex
	reliable       bool
	longDelays     bool
	longReordering bool
	ends           map[any]*ClientEnd
	enabled        map[any]bool
	servers        map[any]*Server
	connections    map[any]any
	endCh          chan reqMsg
	done           chan struct{}
	count          atomic.Int64
	closed         bool
}

func MakeNetwork() *Network {
	rn := &Network{
		reliable:    true,
		ends:        make(map[any]*ClientEnd),
		enabled:     make(map[any]bool),
		servers:     make(map[any]*Server),
		connections: make(map[any]any),
		endCh:       make(chan reqMsg, 1024),
		done:        make(chan struct{}),
	}
	go func() {
		for {
			select {
			case xreq := <-rn.endCh:
				rn.count.Add(1)
				go rn.processReq(xreq)
			case <-rn.done:
				return
			}
		}
	}()
	return rn
}

func (rn *Network) Cleanup() {
	rn.mu.Lock()
	if !rn.closed {
		rn.closed = true
		close(rn.done)
	}
	rn.mu.Unlock()
}

func (rn *Network) Reliable(yes bool) {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	rn.reliable = yes
}

func (rn *Network) LongReordering(yes bool) {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	rn.longReordering = yes
}

func (rn *Network) LongDelays(yes bool) {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	rn.longDelays = yes
}

func (rn *Network) GetTotalCount() int {
	return int(rn.count.Load())
}

func (rn *Network) MakeEnd(endname any) *ClientEnd {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	e := &ClientEnd{
		endname: endname,
		ch:      rn.endCh,
		done:    rn.done,
	}
	rn.ends[endname] = e
	rn.enabled[endname] = false
	rn.connections[endname] = nil
	return e
}

func (rn *Network) AddServer(servername any, rs *Server) {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	rn.servers[servername] = rs
}

func (rn *Network) DeleteServer(servername any) {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	rn.servers[servername] = nil
}

func (rn *Network) Connect(endname any, servername any) {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	rn.connections[endname] = servername
}

func (rn *Network) Enable(endname any, enabled bool) {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	rn.enabled[endname] = enabled
}

func (rn *Network) isServerDead(endname any, servername any, server *Server) bool {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	if !rn.enabled[endname] || rn.servers[servername] != server {
		return true
	}
	return false
}

func (rn *Network) processReq(req reqMsg) {
	rn.mu.Lock()
	enabled := rn.enabled[req.endname]
	servername := rn.connections[req.endname]
	var server *Server
	if servername != nil {
		server = rn.servers[servername]
	}
	reliable := rn.reliable
	longreordering := rn.longReordering
	longdelays := rn.longDelays
	rn.mu.Unlock()

	if enabled && servername != nil && server != nil {
		if !reliable {
			ms := rand.Intn(27)
			time.Sleep(time.Duration(ms) * time.Millisecond)
		}
		if !reliable && (rand.Intn(1000) < 120) {
			req.replyCh <- replyMsg{false, nil}
			return
		}

		ech := make(chan replyMsg, 1)
		go func() {
			r := server.dispatch(req)
			ech <- r
		}()

		var reply replyMsg
		replyOK := false
		serverDead := false
		for !replyOK && !serverDead {
			select {
			case reply = <-ech:
				replyOK = true
			case <-time.After(100 * time.Millisecond):
				serverDead = rn.isServerDead(req.endname, servername, server)
				if serverDead {
					go func() { <-ech }()
				}
			case <-rn.done:
				return
			}
		}

		serverDead = rn.isServerDead(req.endname, servername, server)
		if !replyOK || serverDead {
			req.replyCh <- replyMsg{false, nil}
		} else if !reliable && (rand.Intn(1000) < 120) {
			req.replyCh <- replyMsg{false, nil}
		} else if longreordering && rand.Intn(900) < 400 {
			ms := 100 + rand.Intn(1+rand.Intn(400))
			time.Sleep(time.Duration(ms) * time.Millisecond)
			req.replyCh <- reply
		} else {
			req.replyCh <- reply
		}
	} else {
		ms := 0
		if longdelays {
			ms = rand.Intn(400)
		} else {
			ms = rand.Intn(50)
		}
		select {
		case <-time.After(time.Duration(ms) * time.Millisecond):
		case <-rn.done:
			return
		}
		req.replyCh <- replyMsg{false, nil}
	}
}

// Server hosts named RPC service objects.
type Server struct {
	mu       sync.Mutex
	services map[string]*Service
	count    atomic.Int64
}

func MakeServer() *Server {
	return &Server{
		services: make(map[string]*Service),
	}
}

func (rs *Server) AddService(svc *Service) {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	rs.services[svc.name] = svc
}

func (rs *Server) dispatch(req reqMsg) replyMsg {
	rs.mu.Lock()
	rs.count.Add(1)
	dot := strings.LastIndex(req.svcMeth, ".")
	if dot < 0 {
		rs.mu.Unlock()
		return replyMsg{false, nil}
	}
	serviceName := req.svcMeth[:dot]
	methodName := req.svcMeth[dot+1:]
	svc, ok := rs.services[serviceName]
	rs.mu.Unlock()
	if !ok {
		return replyMsg{false, nil}
	}
	return svc.dispatch(methodName, req)
}

// Service wraps a Go object's exported methods for RPC dispatch.
type Service struct {
	name    string
	rcvr    reflect.Value
	typ     reflect.Type
	methods map[string]reflect.Method
}

func MakeService(rcvr any) *Service {
	typ := reflect.TypeOf(rcvr)
	rcvrVal := reflect.ValueOf(rcvr)
	name := reflect.Indirect(rcvrVal).Type().Name()
	methods := make(map[string]reflect.Method)
	for m := 0; m < typ.NumMethod(); m++ {
		method := typ.Method(m)
		mtype := method.Type
		if method.PkgPath != "" || mtype.NumIn() != 3 || mtype.NumOut() != 0 {
			continue
		}
		if mtype.In(2).Kind() != reflect.Ptr {
			continue
		}
		methods[method.Name] = method
	}
	return &Service{
		name:    name,
		rcvr:    rcvrVal,
		typ:     typ,
		methods: methods,
	}
}

func (svc *Service) dispatch(methname string, req reqMsg) replyMsg {
	method, ok := svc.methods[methname]
	if !ok {
		return replyMsg{false, nil}
	}
	args := reflect.New(req.argsType)
	ab := bytes.NewBuffer(req.args)
	dec := gob.NewDecoder(ab)
	if err := dec.Decode(args.Interface()); err != nil {
		return replyMsg{false, nil}
	}

	replyType := method.Type.In(2).Elem()
	replyv := reflect.New(replyType)

	function := method.Func
	function.Call([]reflect.Value{svc.rcvr, args.Elem(), replyv})

	var rb bytes.Buffer
	enc := gob.NewEncoder(&rb)
	if err := enc.EncodeValue(replyv); err != nil {
		return replyMsg{false, nil}
	}
	return replyMsg{true, rb.Bytes()}
}
