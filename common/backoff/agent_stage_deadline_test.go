package backoff

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestStageDeadline(t *testing.T) {
	now:=time.Unix(1000,0)
	for _,tc:=range []struct{cap,reserve,want time.Duration}{
		{2*time.Second,time.Second,2*time.Second},
		{20*time.Second,3*time.Second,7*time.Second},
		{20*time.Second,0,10*time.Second},
	}{
		got,err:=StageDeadline(now,now.Add(10*time.Second),tc.cap,tc.reserve)
		if err!=nil||!got.Equal(now.Add(tc.want)){t.Fatalf("got %v %v",got,err)}
	}
	if _,err:=StageDeadline(now,now.Add(time.Second),time.Second,time.Second);!errors.Is(err,context.DeadlineExceeded){t.Fatal(err)}
	if _,err:=StageDeadline(now,now.Add(time.Second),0,0);err==nil{t.Fatal("zero cap accepted")}
	if _,err:=StageDeadline(now,now.Add(time.Second),time.Second,-1);err==nil{t.Fatal("negative reserve accepted")}
}
func TestWithStageDeadline(t *testing.T){
	if _,_,err:=WithStageDeadline(context.Background(),time.Second,0);err==nil{t.Fatal("missing parent deadline accepted")}
	parent,cancel:=context.WithTimeout(context.Background(),time.Hour)
	defer cancel()
	d,_:=parent.Deadline()
	child,stop,err:=WithStageDeadline(parent,2*time.Hour,time.Minute)
	if err!=nil{t.Fatal(err)}
	defer stop()
	got,_:=child.Deadline()
	if !got.Equal(d.Add(-time.Minute)){t.Fatalf("deadline %v",got)}
	cancel()
	if !errors.Is(child.Err(),context.Canceled){t.Fatal(child.Err())}
	if _,_,err:=WithStageDeadline(parent,time.Second,0);!errors.Is(err,context.Canceled){t.Fatal(err)}
}
