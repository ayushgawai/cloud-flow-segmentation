package graph

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os/exec"
	"strconv"
	"strings"
	"time"

	"cloud-flow-segmentation/internal/model"
)

type Postgres struct {
	bin string
	env []string
	slots chan struct{}
}

// Open initializes the two persistent tables using the psql client.
func Open(ctx context.Context, dsn string) (*Postgres,error) {
	env, err := connectionEnv(dsn)
	if err != nil { return nil, err }
	bin, err := exec.LookPath("psql")
	if err != nil { return nil, errors.New("PostgreSQL graph requires psql on PATH") }
	p := &Postgres{bin:bin, env:env, slots:make(chan struct{},8)}
	_, err = p.run(ctx,schema)
	if err != nil { return nil, err }
	return p,nil
}

// Each psql process releases its connection when its operation finishes.
func (p *Postgres) Close() {}

// Expand the URL into libpq environment keys. Never put credentials in argv.
func connectionEnv(dsn string) ([]string,error) {
	u, err := url.Parse(dsn)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") || u.Fragment != "" || u.Opaque != "" {
		return nil, errors.New("expected a PostgreSQL connection URL")
	}
	settings := map[string]string{}
	if h := u.Hostname(); h != "" { settings["PGHOST"] = h }
	if port := u.Port(); port != "" { settings["PGPORT"] = port }
	if u.User != nil {
		settings["PGUSER"] = u.User.Username()
		if pass,ok := u.User.Password(); ok { settings["PGPASSWORD"] = pass }
	}
	if db := strings.TrimPrefix(u.Path,"/"); db != "" { settings["PGDATABASE"] = db }
	params, err := url.ParseQuery(u.RawQuery)
	if err != nil { return nil, errors.New("invalid PostgreSQL URL query") }
	for k,vs := range params {
		switch k {
		case "host","port","dbname","user","password","sslmode","sslrootcert","sslcert","sslkey","connect_timeout","application_name":
		default: return nil, errors.New("unsupported PostgreSQL URL option")
		}
		if len(vs) != 1 { return nil,errors.New("duplicate PostgreSQL URL option") }
		name := "PG"+strings.ToUpper(k)
		switch k {
		case "dbname": name = "PGDATABASE"
		case "connect_timeout": name = "PGCONNECT_TIMEOUT"
		case "application_name": name = "PGAPPNAME"
		}
		settings[name] = vs[0]
	}
	env := make([]string,0,len(settings))
	for k,v := range settings {
		if strings.ContainsRune(v, 0) { return nil,errors.New("invalid PostgreSQL URL value") }
		env = append(env,k+"="+v)
	}
	return env,nil
}

const schema = `
BEGIN;
SELECT pg_advisory_xact_lock(680141275989243771);
CREATE TABLE IF NOT EXISTS public.cfs_receipts (
 tenant text COLLATE "C" NOT NULL, topic text COLLATE "C" NOT NULL, kafka_partition integer NOT NULL, kafka_offset bigint NOT NULL,
 PRIMARY KEY (tenant,topic,kafka_partition,kafka_offset)
);
CREATE TABLE IF NOT EXISTS public.cfs_edges (
 tenant text COLLATE "C" NOT NULL, src text COLLATE "C" NOT NULL, dst text COLLATE "C" NOT NULL, protocol smallint NOT NULL, dst_port integer NOT NULL,
 accepted numeric(20,0) NOT NULL, rejected numeric(20,0) NOT NULL, bytes numeric(20,0) NOT NULL, last_seen timestamptz NOT NULL,
 PRIMARY KEY (tenant,src,dst,protocol,dst_port)
);
COMMIT;
`

func (p *Postgres) run(ctx context.Context, query string) ([]byte,error) {
	ctx,cancel := context.WithTimeout(ctx,30*time.Second)
	defer cancel()
	select { case p.slots <- struct{}{}: case <-ctx.Done(): return nil,ctx.Err() }
	defer func(){ <-p.slots }()
	cmd := exec.CommandContext(ctx,p.bin,"-X","-w","-qAt","-v","ON_ERROR_STOP=1")
	cmd.Env = append(cmd.Environ(),p.env...)
	cmd.Env = append(cmd.Env,"PGCLIENTENCODING=UTF8","PGTZ=UTC")
	cmd.Stdin = strings.NewReader(query)
	var stdout,stderr bytes.Buffer
	cmd.Stdout,cmd.Stderr = &stdout,&stderr
	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil { return nil,ctx.Err() }
		line,_,_ := strings.Cut(stderr.String(),"\n")
		if len(line)>512 { line = line[:512] }
		return nil,fmt.Errorf("psql: %w: %s",err,line)
	}
	return stdout.Bytes(),nil
}

// The only text interpolated into SQL expression literals is hexadecimal.
func sqlText(s []byte) string {
	return "convert_from(decode('"+hex.EncodeToString(s)+"','hex'),'UTF8')"
}

func (p *Postgres) Apply(ctx context.Context, tenant, topic string, partition int, offset int64, flows []model.Connection) error {
	grouped, err := batches(ctx,recordKey{tenant,topic,partition,offset},flows)
	if err != nil { return err }
	batch, err := json.Marshal(ordered(grouped))
	if err != nil { return err }
	query := fmt.Sprintf(`
WITH receipt AS (
 INSERT INTO public.cfs_receipts VALUES (%s,%s,%d,%d)
 ON CONFLICT DO NOTHING RETURNING tenant
)
INSERT INTO public.cfs_edges AS g (tenant,src,dst,protocol,dst_port,accepted,rejected,bytes,last_seen)
SELECT receipt.tenant,e.src,e.dst,e.protocol,e.dst_port,e.accepted,e.rejected,e.bytes,e.last_seen
FROM receipt CROSS JOIN jsonb_to_recordset(%s::jsonb) AS e(
 src text,dst text,protocol smallint,dst_port integer,accepted numeric,rejected numeric,bytes numeric,last_seen timestamptz
)
ORDER BY e.src COLLATE "C",e.dst COLLATE "C",e.protocol,e.dst_port
ON CONFLICT (tenant,src,dst,protocol,dst_port) DO UPDATE SET
 accepted=LEAST(18446744073709551615,g.accepted+excluded.accepted),
 rejected=LEAST(18446744073709551615,g.rejected+excluded.rejected),
 bytes=LEAST(18446744073709551615,g.bytes+excluded.bytes),
 last_seen=GREATEST(g.last_seen,excluded.last_seen);
`,sqlText([]byte(tenant)),sqlText([]byte(topic)),partition,offset,sqlText(batch))
	_, err = p.run(ctx,query)
	return err
}

func (p *Postgres) Snapshot(ctx context.Context, tenant string) (Report,error) {
	if !validName(tenant) { return Report{},errors.New("invalid tenant") }
	query := `SELECT row_to_json(e) FROM (
 SELECT src,dst,protocol,dst_port,accepted,rejected,bytes,last_seen
 FROM public.cfs_edges WHERE tenant = `+sqlText([]byte(tenant))+`
 ORDER BY src,dst,protocol,dst_port LIMIT `+strconv.Itoa(edgeLimit+1)+`) e;`
	output,err := p.run(ctx,query)
	if err != nil { return Report{},err }
	edges := []Edge{}
	for _,line := range bytes.Split(bytes.TrimSpace(output),[]byte{'\n'}) {
		if len(line)==0 { continue }
		var e Edge
		if err := json.Unmarshal(line,&e); err != nil { return Report{},fmt.Errorf("decode graph edge: %w",err) }
		edges = append(edges,e)
	}
	return report(tenant,edges),nil
}

// Ping checks that a new connection can execute a query.
func (p *Postgres) Ping(ctx context.Context) error {
	_, err := p.run(ctx,"SELECT 1;")
	return err
}
