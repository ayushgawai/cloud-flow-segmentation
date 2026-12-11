package graph

import (
	"context"
	"fmt"
	"math"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"cloud-flow-segmentation/internal/model"
)

func flow(src,dst string,port uint16, accepted bool) model.Connection {
	return model.Connection{Src:src,Dst:dst,SrcPort:47000,DstPort:port,Protocol:6,End:time.Date(2026,12,10,10,30,0,250000000,time.UTC),Accepted:accepted,Bytes:10}
}

func checkStore(t *testing.T, s Store, tenant string) {
	t.Helper()
	ctx := context.Background()
	const topic = "logs"
	batch := []model.Connection{
		flow("8.8.8.8","10.0.0.1",443,true), flow("10.0.0.1","10.0.0.2",5432,true),
		flow("10.0.0.2","10.0.0.3",22,true), flow("8.8.8.8","10.0.0.1",23,false),
	}
	// A transaction containing any invalid flow must leave the offset retryable.
	if err := s.Apply(ctx,tenant,topic,0,4,append(slices.Clone(batch),flow("invalid","10.0.0.2",9,true))); err==nil { t.Fatal("invalid batch accepted") }
	var wg sync.WaitGroup
	for i:=0;i<8;i++ {
		wg.Add(1)
		go func(){
			defer wg.Done()
			if err:=s.Apply(ctx,tenant,topic,0,4,batch); err!=nil {t.Error(err)}
		}()
	}
	wg.Wait()
	dup := batch[:1]
	for _,k := range []recordKey{{tenant,topic,0,3},{tenant,topic,1,4},{tenant,"other",0,4},{tenant+"-sibling",topic,0,4}} {
		if err:=s.Apply(ctx,k.tenant,k.topic,k.partition,k.offset,dup); err!=nil { t.Fatal(err) }
	}
	r,err := s.Snapshot(ctx,tenant)
	if err!=nil { t.Fatal(err) }
	if len(r.Edges)!=4 || r.Truncated || len(r.Recommendations)!=3 || len(r.ExposedPorts)!=1 {t.Fatalf("unexpected report %#v",r)}
	if want:=[]LateralPath{{"10.0.0.1","10.0.0.2","10.0.0.3"}}; !reflect.DeepEqual(r.LateralPaths,want) {t.Fatalf("paths = %#v",r.LateralPaths)}
	for _,e := range r.Edges {
		if e.DstPort==443 && (e.Accepted!=4 || e.Rejected!=0 || e.Bytes!=40 || !e.LastSeen.Equal(batch[0].End)) {t.Fatalf("replayed edge %#v",e)}
	}
	if r.ExposedPorts[0].DstPort!=443 {t.Fatalf("exposures = %#v",r.ExposedPorts)}
	other,err:=s.Snapshot(ctx,tenant+"-sibling")
	if err!=nil || len(other.Edges)!=1 || other.Edges[0].Accepted!=1 || len(other.LateralPaths)!=0 {t.Fatalf("isolation %#v %v",other,err)}
}

func TestMemory(t *testing.T) {checkStore(t,NewMemory(),"one")}

func TestPostgres(t *testing.T) {
	dsn:=os.Getenv("DATABASE_URL")
	if dsn=="" {t.Skip("set DATABASE_URL to exercise PostgreSQL")}
	ctx:=context.Background()
	s,err:=Open(ctx,dsn)
	if err!=nil {t.Fatal(err)}
	defer s.Close()
	tenant:=fmt.Sprintf("graph-test-'-%d",time.Now().UnixNano())
	t.Cleanup(func(){
		for _,name:=range []string{tenant,tenant+"-sibling"} {
			tval:=sqlText([]byte(name))
			if _,err:=s.run(ctx,"BEGIN; DELETE FROM public.cfs_edges WHERE tenant="+tval+"; DELETE FROM public.cfs_receipts WHERE tenant="+tval+"; COMMIT;"); err!=nil {t.Error(err)}
		}
	})
	checkStore(t,s,tenant)
	reopened,err:=Open(ctx,dsn)
	if err!=nil {t.Fatal(err)}
	defer reopened.Close()
	restart,err:=reopened.Snapshot(ctx,tenant)
	if err!=nil || len(restart.Edges)!=4 {t.Fatalf("reopen: %#v %v",restart,err)}
}

func TestCaps(t *testing.T){
	s:=NewMemory()
	ctx:=context.Background()
	batch:=make([]model.Connection,edgeLimit+1)
	for i:=range batch { batch[i]=flow("8.8.8.8","10.0.0.1",uint16(i+1),true) }
	if err:=s.Apply(ctx,"caps","flows",0,0,batch); err!=nil {t.Fatal(err)}
	r,err:=s.Snapshot(ctx,"caps")
	if err!=nil || !r.Truncated || len(r.Edges)!=edgeLimit || len(r.Recommendations)!=findingLimit || len(r.ExposedPorts)!=findingLimit {t.Fatalf("caps edges=%d rules=%d exposures=%d truncated=%v err=%v",len(r.Edges),len(r.Recommendations),len(r.ExposedPorts),r.Truncated,err)}
	// Overrun only the path limit using a private hub.
	s = NewMemory()
	batch=nil
	for i:=1;i<=17;i++ {
		batch=append(batch, flow(fmt.Sprintf("10.0.0.%d",i),"10.0.1.1",443,true),
			flow("10.0.1.1",fmt.Sprintf("10.0.2.%d",i),443,true))
	}
	if err:=s.Apply(ctx,"caps","flows",0,1,batch); err!=nil {t.Fatal(err)}
	r,err=s.Snapshot(ctx,"caps")
	if err!=nil || !r.Truncated || len(r.LateralPaths)!=findingLimit {t.Fatalf("path cap %d %v %v",len(r.LateralPaths),r.Truncated,err)}
}

func TestSaturationDirectionAndPrecision(t *testing.T){
	ctx:=context.Background()
	s:=NewMemory()
	a:=flow("::ffff:10.0.0.1","10.0.0.2",80,true)
	a.Bytes=math.MaxUint64
	b:=a
	b.Src="10.0.0.1"
	b.SrcPort=20
	b.Accepted=false
	b.End=b.End.Add(-time.Hour)
	if err:=s.Apply(ctx,"t","x",0,0,[]model.Connection{a,b}); err!=nil {t.Fatal(err)}
	r,err:=s.Snapshot(ctx,"t")
	if err!=nil || len(r.Edges)!=1 {t.Fatalf("%#v %v",r,err)}
	e:=r.Edges[0]
	if e.Src!="10.0.0.1" || e.Bytes!=math.MaxUint64 || e.Accepted!=1 || e.Rejected!=1 || !e.LastSeen.Equal(a.End) {t.Fatalf("%#v",e)}
}

func TestConnectionEnv(t *testing.T){
	got,err:=connectionEnv("postgresql://bob:s%27ecret@[::1]:5432/graph%2Ddb?sslmode=verify-full&connect_timeout=2")
	for _,v:=range []string{"PGUSER=bob","PGPASSWORD=s'ecret","PGHOST=::1","PGPORT=5432","PGDATABASE=graph-db","PGSSLMODE=verify-full","PGCONNECT_TIMEOUT=2"} {
		if err!=nil || !slices.Contains(got,v) { t.Fatalf("missing %s or %v",strings.Split(v,"=")[0],err) }
	}
	if _,err:=connectionEnv("postgresql://x/y?typo=yes"); err==nil {t.Fatal("unrecognized URL option accepted")}
}
