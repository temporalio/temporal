package backoff

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
)

func TestCollectFanoutBoundAndOrder(t *testing.T) {
	var active, peak atomic.Int32
	ops:=make([]func(context.Context)(int,error),40)
	fail:=errors.New("tool failure")
	for i:=range ops {
		index:=i
		ops[i]=func(context.Context)(int,error){
			n:=active.Add(1)
			defer active.Add(-1)
			for old:=peak.Load();n>old;old=peak.Load(){if peak.CompareAndSwap(old,n){break}}
			if index==3{return index,fail}
			return index,nil
		}
	}
	results,err:=CollectFanout(context.Background(),4,ops)
	if err!=nil||len(results)!=40||peak.Load()>4{t.Fatalf("unexpected fanout: %v, peak %d",err,peak.Load())}
	for i,r:=range results{if !r.Started||r.Value!=i||(i==3&&!errors.Is(r.Err,fail))||(i!=3&&r.Err!=nil){t.Fatalf("result %d: %+v",i,r)}}
}

func TestCollectFanoutCancellation(t *testing.T){
	ctx,cancel:=context.WithCancel(context.Background())
	defer cancel()
	ops:=[]func(context.Context)(int,error){
		func(context.Context)(int,error){cancel();return 1,nil},
		func(context.Context)(int,error){t.Error("unexpected admission");return 2,nil},
	}
	out,err:=CollectFanout(ctx,1,ops)
	if !errors.Is(err,context.Canceled)||!out[0].Started||out[1].Started||!errors.Is(out[1].Err,context.Canceled){t.Fatalf("unexpected result: %+v %v",out,err)}
	if _,err:=CollectFanout(ctx,0,ops);err==nil{t.Fatal("invalid parallelism accepted")}
	if _,err:=CollectFanout(ctx,1,[]func(context.Context)(int,error){nil});err==nil{t.Fatal("nil callback accepted")}
}
