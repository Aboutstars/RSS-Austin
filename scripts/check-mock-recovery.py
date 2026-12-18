#!/usr/bin/env python3
"""Disposable Linux native smoke: queue while workers are down, resume, replay and definitive channel failure.
Requires java, native Kafka 4.x distribution (KRaft), redis-server/redis-cli 7.x, and a locally built Boot jar.
Runs only in a fresh temporary directory using loopback sockets, random Redis secrets and synthetic .invalid recipients.
No user data, Compose deployment, real channel profile or existing broker is used.
"""
import argparse, json, os, secrets, socket, subprocess, sys, tempfile, time
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, ProxyHandler, build_opener

def ports(n):
    withs = []
    try:
        for _ in range(n):
            s = socket.socket(); s.bind(("127.0.0.1",0)); withs.append(s)
        return [s.getsockname()[1] for s in withs]
    finally:
        for s in withs: s.close()

class PrivateStack:
    def __init__(self, d, args):
        self.d=Path(d);self.jar=args.jar.resolve() if args.jar else None;self.cp=args.classpath
        self.kafka=args.kafka_home.resolve()/"bin";self.redis=args.redis_bin.resolve()
        self.kp,self.ctrl,self.biz,self.trace,self.http=ports(5)
        self.env={k:os.environ[k] for k in ("PATH","HOME","LANG","JAVA_HOME","LD_LIBRARY_PATH") if k in os.environ}
        self.env.update(KAFKA_HEAP_OPTS="-Xms96m -Xmx320m",RSS_DELIVERY_REDIS_PASSWORD=secrets.token_hex(20),RSS_TRACE_REDIS_PASSWORD=secrets.token_hex(20))
        self.children=[];self.app=None;self.phase_num=0;self.opener=build_opener(ProxyHandler({}))
    def run(self,args,env=None,timeout=40):
        return subprocess.run(list(map(str,args)),cwd=self.d,env=env or self.env,check=True,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,timeout=timeout).stdout.strip()
    def start(self,argv,name):
        with (self.d/(name+".log")).open("w") as out:
            p=subprocess.Popen(list(map(str,argv)),cwd=self.d,env=self.env,stdout=out,stderr=subprocess.STDOUT)
        self.children.append(p);return p
    def stop(self,p):
        if p and p.poll() is None:
            p.terminate()
            try:p.wait(timeout=20)
            except subprocess.TimeoutExpired:p.kill();p.wait(timeout=6)
    def close(self):
        for p in reversed(self.children):self.stop(p)
    def startup(self):
        conf=self.d/"kraft.properties"
        conf.write_text(f"""process.roles=controller,broker
node.id=1
controller.quorum.voters=1@127.0.0.1:{self.ctrl}
listeners=PLAINTEXT://127.0.0.1:{self.kp},CONTROLLER://127.0.0.1:{self.ctrl}
advertised.listeners=PLAINTEXT://127.0.0.1:{self.kp}
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
controller.listener.names=CONTROLLER
inter.broker.listener.name=PLAINTEXT
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
log.dirs={self.d}/kafka
""")
        cid=self.run([self.kafka/"kafka-storage.sh","random-uuid"]).splitlines()[-1]
        self.run([self.kafka/"kafka-storage.sh","format","-t",cid,"-c",conf])
        broker=self.start([self.kafka/"kafka-server-start.sh",conf],"kafka")
        for port,secret in ((self.biz,"RSS_DELIVERY_REDIS_PASSWORD"),(self.trace,"RSS_TRACE_REDIS_PASSWORD")):
            rc=self.d/(str(port)+".conf");rc.write_text('bind 127.0.0.1\nprotected-mode yes\nsave ""\nappendonly no\nport '+str(port)+'\nrequirepass '+self.env[secret]+'\n')
            self.start([self.redis/"redis-server",rc],"redis-"+str(port))
        # Wait for the broker we started, not another process on an old deployment.
        deadline=time.monotonic()+30
        while time.monotonic()<deadline:
            if broker.poll() is not None:raise RuntimeError("Private broker exited")
            if "Kafka Server started" in (self.d/"kafka.log").read_text(errors="replace"):break
            time.sleep(.3)
        else: raise RuntimeError("Private broker did not become ready")
        for t in ("rss.email.realtime","rss.email.summary","rss.push.trace.v1"):
            self.run([self.kafka/"kafka-topics.sh","--bootstrap-server",f"127.0.0.1:{self.kp}","--create","--topic",t,"--partitions","1","--replication-factor","1"])
        self.ids=[]
        for port,secret in ((self.biz,"RSS_DELIVERY_REDIS_PASSWORD"),(self.trace,"RSS_TRACE_REDIS_PASSWORD")):
            info=self.run([self.redis/"redis-cli","--raw","-p",port,"INFO","server"],env={**self.env,"REDISCLI_AUTH":self.env[secret]})
            self.ids.append(next(x.split(":",1)[1] for x in info.splitlines() if x.startswith("run_id:")))
    def request(self,path,data=None):
        req=Request(f"http://127.0.0.1:{self.http}"+path,data=None if data is None else json.dumps(data).encode(),
                    headers={"Content-Type":"application/json"})
        with self.opener.open(req,timeout=6) as r:return r.status,json.load(r)
    def runapp(self,workers,mode):
        self.stop(self.app);self.phase_num+=1
        cmd=["java","-XX:-UsePerfData","-Xmx256m"]+(["-jar",self.jar] if self.jar else ["-cp",self.cp,"com.rssaustin.push.RssPushApplication"])
        self.app=self.start(cmd+["--spring.profiles.active=local-kafka,local-trace,local-demo","--server.address=127.0.0.1",f"--server.port={self.http}",
            "--spring.datasource.url=jdbc:h2:mem:recovery;MODE=MySQL;DATABASE_TO_LOWER=TRUE","--xxl.job.enabled=false",
            f"--rss.kafka.bootstrap-servers=127.0.0.1:{self.kp}",f"--rss.push.trace.bootstrap-servers=127.0.0.1:{self.kp}",
            "--rss.push.delivery.enabled=true","--rss.push.delivery.daily=50","--rss.push.delivery.host=127.0.0.1",f"--rss.push.delivery.port={self.biz}",f"--rss.push.delivery.run-id={self.ids[0]}",
            "--rss.push.trace.redis.host=127.0.0.1",f"--rss.push.trace.redis.port={self.trace}",f"--rss.push.trace.redis.run-id={self.ids[1]}",
            "--rss.push.mail.mock.enabled=true","--rss.push.mail.mock.mode="+mode,"--rss.push.trace.query-enabled=true","--rss.push.trace.publish-enabled=true",
            "--rss.push.trace.projector-enabled="+str(workers).lower(),"--rss.push.mock-runtime.enabled="+str(workers).lower()],"app-"+str(self.phase_num))
        until=time.monotonic()+50
        while time.monotonic()<until:
            if self.app.poll() is not None:raise RuntimeError("Isolated Spring process exited before startup")
            try:
                self.request("/api/manage/accounts")
                if workers:self.request("/api/manage/mock-runtime")
                break
            except (URLError,HTTPError,TimeoutError):time.sleep(.3)
        else:raise RuntimeError("Isolated Spring process did not become ready")
    def send(self,mode,index):
        mid=f"recovery-{mode}-{index}"
        status,response=self.request("/send",dict(messageId=mid,templateId=7601,channel="EMAIL",messageType=mode,
            receiver=f"recipient-{mode.lower()}-{index}@example.invalid",subject=f"test {mode} {index}",body="recovery fixture"))
        assert status==202 and response["messageId"]==mid and response["status"]=="ACCEPTED"
        return mid
    def observed(self,mid):
        _,value=self.request("/local/trace/query",{"messageId":mid})
        return [n["status"] for a in value.get("attempts",[]) for n in a.get("nodes",[])]
    def wait(self,predicate):
        until=time.monotonic()+40
        while time.monotonic()<until:
            if predicate():return
            time.sleep(.15)
        raise RuntimeError("Timed out waiting for recorded terminal evidence")
    def realtime_offset(self):
        group="rss.push.email.realtime-mock-v1"
        cmd=[self.kafka/"kafka-consumer-groups.sh","--bootstrap-server",f"127.0.0.1:{self.kp}","--describe","--group",group]
        for line in self.run(cmd).splitlines():
            cols=line.split()
            if len(cols)>=6 and cols[:3]==[group,"rss.email.realtime","0"]:
                return tuple(map(int,cols[3:6]))
        raise RuntimeError("No broker offset for isolated realtime group")
    def run_smoke(self,count):
        self.startup();self.runapp(False,"SUCCESS")
        ids=[self.send(kind,i) for i in range(count) for kind in ("REALTIME","SUMMARY")]
        assert not any("MOCK_ACCEPTED" in self.observed(mid) for mid in ids)
        start=time.monotonic();self.runapp(True,"SUCCESS")
        self.wait(lambda:all(self.observed(mid).count("MOCK_ACCEPTED")==1 for mid in ids))
        # This wall-clock metric deliberately includes the Spring reboot and trace projection.
        restart_to_observed=round(time.monotonic()-start,3)
        self.wait(lambda:all(l["committedRecords"]==count for l in self.request("/api/manage/mock-runtime")[1]["lanes"]))
        _,state=self.request("/api/manage/mock-runtime")
        assert state["traceWorkerAlive"] and all(l["committedRecords"]==count for l in state["lanes"])
        self.send("REALTIME",0)
        self.wait(lambda:"COMPLETED_REPLAY" in self.observed(ids[0]))
        assert self.observed(ids[0]).count("MOCK_ACCEPTED")==1
        self.wait(lambda:any(l["topic"]=="rss.email.realtime" and l["committedRecords"]==count+1 for l in self.request("/api/manage/mock-runtime")[1]["lanes"]))
        before=self.realtime_offset()
        assert before==(count+1,count+1,0),before
        self.runapp(True,"FAILURE")
        failed=self.send("REALTIME",count+1)
        self.wait(lambda:"FAILED" in self.observed(failed))
        self.wait(lambda:any(l["state"]=="STOPPED_ON_ERROR" for l in self.request("/api/manage/mock-runtime")[1]["lanes"]))
        lanes={l["topic"]:l for l in self.request("/api/manage/mock-runtime")[1]["lanes"]}
        assert lanes["rss.email.realtime"]["committedRecords"]==0 and lanes["rss.email.summary"]["state"]=="POLLING"
        assert "MOCK_ACCEPTED" not in self.observed(failed)
        after=self.realtime_offset()
        assert after==(before[0],before[1]+1,1),(before,after)
        return dict(queuedBeforeWorkers=len(ids),realtimeCommitted=count,summaryCommitted=count,
            restartToLastObservedSeconds=restart_to_observed,replayedIdNewMockCalls=0,
            failedLane=lanes["rss.email.realtime"]["state"],failedRecordCommitted=False,brokerLagAfterFailure=after[2],otherLane=lanes["rss.email.summary"]["state"])
def main():
    if not __debug__: raise SystemExit("Run without -O to enable all integration assertions")
    parser=argparse.ArgumentParser(description=__doc__)
    location=parser.add_mutually_exclusive_group(required=True)
    location.add_argument("--jar",type=Path,help="Boot JAR built from this repository")
    location.add_argument("--classpath",help=argparse.SUPPRESS)
    parser.add_argument("--kafka-home",type=Path,required=True);parser.add_argument("--redis-bin",type=Path,required=True)
    parser.add_argument("--per-lane",type=int,default=8,choices=range(1,13),metavar="1..12")
    args=parser.parse_args()
    if args.jar and not args.jar.is_file():parser.error("Build austin-web first")
    with tempfile.TemporaryDirectory(prefix="rss-private-recovery-") as d:
        stack=PrivateStack(d,args)
        try:print(json.dumps(stack.run_smoke(args.per_lane),indent=2))
        finally:stack.close()
if __name__=="__main__":main()
